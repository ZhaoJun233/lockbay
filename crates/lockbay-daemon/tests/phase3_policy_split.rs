mod common;

use common::{
    Daemon, HttpRes, TestResult, init_repo, python_bin, raw_http, sqlite_exec, trusted_scripts_env,
};
use serde_json::{Value, json};
use std::{
    error::Error,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::tempdir;
use tokio::time::{sleep, timeout};

const ROOT_SCRIPT: &str = r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
tok = os.environ["LOCKBAY_PROC_TOKEN"]
dump.joinpath(pid + ".json").write_text(json.dumps({"pid": pid, "token": tok}), encoding="utf-8")
for raw in sys.stdin:
    line = raw.strip()
    if line == "TRIGGER_CTX":
        sys.stdout.write(json.dumps({"type":"status","context_pct":92,"note":"near limit"}) + "\n")
        sys.stdout.flush()
"#;

const TURN_SCRIPT: &str = r#"import json, os, pathlib, sys
log = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
tok = os.environ["LOCKBAY_PROC_TOKEN"]
with log.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({"pid": pid, "token": tok}) + "\n")
for raw in sys.stdin:
    line = raw.strip()
    if line == "turn-0":
        sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
        sys.stdout.flush()
        sys.exit(0)
"#;

fn posix(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn write_script(dir: &Path, name: &str, body: &str) -> Result<PathBuf, Box<dyn Error>> {
    let path = dir.join(name);
    fs::write(&path, body)?;
    Ok(path)
}

struct Root {
    goal_id: String,
    pid: String,
    token: String,
}

async fn read_json_file(path: &Path) -> Result<Value, Box<dyn Error>> {
    for _ in 0..400 {
        if let Ok(raw) = fs::read_to_string(path)
            && let Ok(value) = serde_json::from_str::<Value>(&raw)
        {
            return Ok(value);
        }
        sleep(Duration::from_millis(20)).await;
    }
    Err(format!("timed out waiting for {}", path.display()).into())
}

async fn wait_proc_state(
    daemon: &Daemon,
    goal_id: &str,
    pid: &str,
    expected: &str,
) -> Result<Value, Box<dyn Error>> {
    let mut last = String::new();
    for _ in 0..400 {
        let res = daemon
            .req(
                "GET",
                &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
                None,
                &[],
            )
            .await?;
        if res.status == 200
            && let Some(found) = res
                .json()?
                .as_array()
                .and_then(|list| list.iter().find(|p| p["process_id"] == pid))
                .cloned()
        {
            last = found["state"].as_str().unwrap_or("?").to_owned();
            if last == expected {
                return Ok(found);
            }
        }
        sleep(Duration::from_millis(25)).await;
    }
    Err(format!("process {pid} did not reach {expected}, last={last}").into())
}

async fn create_root(
    daemon: &Daemon,
    dump: &Path,
    script: &Path,
    extra: Value,
) -> Result<Root, Box<dyn Error>> {
    let py = python_bin()?;
    let cmd = format!("{py} -u \"{}\" \"{}\"", posix(script), posix(dump));
    let mut body = json!({
        "title": "Policy Phase 3",
        "prompt": "initial prompt",
        "preset_id": "claude",
        "custom_cmd": cmd,
        "permission_mode": "auto",
        "isolation_mode": "shared_read_write"
    });
    if let (Some(dst), Some(src)) = (body.as_object_mut(), extra.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(body),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201, "{}", created.text);
    let goal = created.json()?;
    let goal_id = goal["goal_id"]
        .as_str()
        .ok_or("missing goal_id")?
        .to_owned();
    let pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing root_process_id")?
        .to_owned();
    let dumped = read_json_file(&dump.join(format!("{pid}.json"))).await?;
    let token = dumped["token"]
        .as_str()
        .ok_or("missing root token")?
        .to_owned();
    let _ = wait_proc_state(daemon, &goal_id, &pid, "RUNNING").await?;
    Ok(Root {
        goal_id,
        pid,
        token,
    })
}

struct Fixture {
    _tmp: tempfile::TempDir,
    daemon: Daemon,
    root: Root,
    repo: PathBuf,
    dump: PathBuf,
    script: PathBuf,
}

async fn start_fixture(extra_envs: &[(&str, &str)]) -> Result<Fixture, Box<dyn Error>> {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    let dump = tmp.path().join("dumps");
    fs::create_dir_all(&dump)?;
    init_repo(&repo)?;
    let script = write_script(tmp.path(), "root.py", ROOT_SCRIPT)?;
    let trusted = trusted_scripts_env(&[&script]);
    let mut envs: Vec<(&str, &str)> = vec![("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())];
    envs.extend_from_slice(extra_envs);
    let daemon = Daemon::start_with_env(&repo, &data, &envs).await?;
    let root = create_root(&daemon, &dump, &script, json!({})).await?;
    Ok(Fixture {
        _tmp: tmp,
        daemon,
        root,
        repo,
        dump,
        script,
    })
}

fn kernel_body(ws: &str, pid: &str, command: &str, cwd: &Path) -> String {
    json!({
        "workspace_id": ws,
        "process_id": pid,
        "command": command,
        "cwd": posix(cwd),
    })
    .to_string()
}

async fn post_kernel(origin: &str, token: &str, body: &str) -> Result<HttpRes, Box<dyn Error>> {
    let auth = format!("Bearer {token}");
    raw_http(
        "POST",
        &format!("{origin}/api/policy/check"),
        Some(body),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", auth.as_str()),
        ],
    )
    .await
}

fn spawn_kernel(
    origin: String,
    token: String,
    body: String,
) -> tokio::task::JoinHandle<Result<(u16, String), String>> {
    tokio::spawn(async move {
        let res = post_kernel(&origin, &token, &body)
            .await
            .map_err(|err| err.to_string())?;
        Ok((res.status, res.text))
    })
}

async fn approvals(daemon: &Daemon) -> Result<Vec<Value>, Box<dyn Error>> {
    let res = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/approvals", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    if res.status != 200 {
        return Err(format!("approvals status {}: {}", res.status, res.text).into());
    }
    Ok(res
        .json()?
        .as_array()
        .cloned()
        .ok_or("approvals not array")?)
}

async fn wait_pending(daemon: &Daemon, command: &str) -> Result<Value, Box<dyn Error>> {
    for _ in 0..400 {
        for item in approvals(daemon).await? {
            if item["command"] == command {
                return Ok(item);
            }
        }
        sleep(Duration::from_millis(25)).await;
    }
    Err(format!("timed out waiting for pending approval: {command}").into())
}

async fn decide(
    daemon: &Daemon,
    request_id: &str,
    approved: bool,
) -> Result<HttpRes, Box<dyn Error>> {
    daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/approvals/{request_id}", daemon.ws_id),
            Some(json!({ "approved": approved })),
            &[],
        )
        .await
}

async fn wait_no_approvals(daemon: &Daemon) -> Result<(), Box<dyn Error>> {
    for _ in 0..400 {
        if approvals(daemon).await?.is_empty() {
            return Ok(());
        }
        sleep(Duration::from_millis(25)).await;
    }
    Err("timed out waiting for approvals to drain".into())
}

fn status_decision(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or(Value::Null)
}

#[tokio::test]
async fn kernel_rpc_rejects_duplicate_headers_and_padded_tokens() -> TestResult {
    let Fixture {
        _tmp, daemon, root, ..
    } = start_fixture(&[]).await?;
    let url = format!(
        "{}/api/kernel/processes/{}/skills/lockbay.kernel",
        daemon.origin, root.pid
    );
    let auth = format!("Bearer {}", root.token);
    let desktop = format!("Bearer {}", daemon.token);
    let client = ("x-lockbay-client", "agent-kernel");
    let bearer = ("authorization", auth.as_str());
    let valid = raw_http("GET", &url, None, &[client, bearer]).await?;
    assert_eq!(valid.status, 200, "{}", valid.text);
    for (extra, expected) in [
        (("X-Lockbay-Client", "desktop-ui"), 400),
        (("Authorization", desktop.as_str()), 401),
    ] {
        let res = raw_http("GET", &url, None, &[client, bearer, extra]).await?;
        assert_eq!(res.status, expected, "{}", res.text);
    }
    for padding in [" ", "\t"] {
        let padded = format!("Bearer {padding}{}{padding}", root.token);
        let res = raw_http("GET", &url, None, &[client, ("authorization", &padded)]).await?;
        assert_eq!(res.status, 401, "{}", res.text);
    }
    daemon.stop().await?;
    Ok(())
}

async fn assert_cancelled(
    task: tokio::task::JoinHandle<Result<(u16, String), String>>,
) -> TestResult {
    let (status, text) = timeout(Duration::from_millis(1500), task)
        .await
        .map_err(|_| "pending policy check was not woken")???;
    assert_eq!(status, 200, "{text}");
    let decision: Value = serde_json::from_str(&text)?;
    assert_eq!(decision["decision"], "blocked", "{text}");
    assert_eq!(decision["allowed"], false, "{text}");
    Ok(())
}

#[tokio::test]
async fn close_workspace_cancels_pending_approval_and_reopen_does_not_restore_it() -> TestResult {
    let Fixture {
        _tmp,
        daemon,
        root,
        repo,
        ..
    } = start_fixture(&[]).await?;
    let ws = &daemon.ws_id;
    let command = "git push origin main";
    let body = kernel_body(ws, &root.pid, command, &repo);
    let task = spawn_kernel(daemon.origin.clone(), root.token, body);
    let pending = wait_pending(&daemon, command).await?;
    let rid = pending["request_id"].as_str().ok_or("missing request_id")?;
    let closed = daemon
        .req("DELETE", &format!("/api/workspaces/{ws}"), None, &[])
        .await?;
    assert_eq!(closed.status, 200, "{}", closed.text);
    assert_cancelled(task).await?;
    let rejected = decide(&daemon, rid, true).await?;
    assert_eq!(rejected.status, 404, "{}", rejected.text);
    let list = daemon
        .req("GET", &format!("/api/workspaces/{ws}/approvals"), None, &[])
        .await?;
    assert_eq!(list.status, 404, "{}", list.text);
    assert_eq!(rejected.json()?, list.json()?);
    let opened = daemon
        .req(
            "POST",
            "/api/workspaces",
            Some(json!({"repo_root": posix(&repo)})),
            &[],
        )
        .await?;
    assert_eq!(opened.status, 200, "{}", opened.text);
    assert_eq!(opened.json()?["active_workspace_id"], ws.as_str());
    assert!(approvals(&daemon).await?.is_empty());
    assert_eq!(decide(&daemon, rid, true).await?.status, 404);
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn shutdown_active_cancels_pending_approval_before_reporting_success() -> TestResult {
    let Fixture {
        _tmp,
        daemon,
        root,
        repo,
        ..
    } = start_fixture(&[]).await?;
    let command = "git push origin main";
    let body = kernel_body(&daemon.ws_id, &root.pid, command, &repo);
    let task = spawn_kernel(daemon.origin.clone(), root.token, body);
    wait_pending(&daemon, command).await?;
    let shutdown = daemon
        .req(
            "POST",
            "/api/agent-os/shutdown-active",
            None,
            &[("x-lockbay-parent-pid", &std::process::id().to_string())],
        )
        .await?;
    assert_eq!(shutdown.status, 200, "{}", shutdown.text);
    let report = shutdown.json()?;
    assert_eq!(report["can_exit"], true, "{report}");
    assert_eq!(report["all_stopped"], true, "{report}");
    assert_eq!(report["remaining"], 0, "{report}");
    assert!(approvals(&daemon).await?.is_empty());
    assert_cancelled(task).await?;
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn domains_headers_json_and_cross_workspace_bindings() -> TestResult {
    let Fixture {
        _tmp,
        daemon,
        root,
        repo,
        ..
    } = start_fixture(&[]).await?;
    let ws = daemon.ws_id.clone();
    let body = kernel_body(&ws, &root.pid, "git status", &repo);
    let url = format!("{}/api/policy/check", daemon.origin);
    let desktop_auth = format!("Bearer {}", daemon.token);
    let proc_auth = format!("Bearer {}", root.token);

    let malformed = format!("Bearer  {}", root.token);
    let res = raw_http(
        "POST",
        &url,
        Some(&body),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &malformed),
        ],
    )
    .await?;
    assert_eq!(res.status, 401);
    // 两域令牌交叉拒绝与旧别名/重复头拒绝。
    let cross = raw_http(
        "POST",
        &url,
        Some(&json!({"agent_id":"a1","cwd":&repo,"command":"git status"}).to_string()),
        &[
            ("x-lockbay-client", "cli-hook"),
            ("authorization", proc_auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(cross.status, 401, "{}", cross.text);
    for hdrs in [
        vec![
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", desktop_auth.as_str()),
        ],
        vec![
            ("x-lockbay-client", "desktop-ui"),
            ("authorization", proc_auth.as_str()),
        ],
        vec![
            ("x-lockbay-client", "agent-kernel"),
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", proc_auth.as_str()),
        ],
        vec![("authorization", proc_auth.as_str())],
    ] {
        let res = raw_http("POST", &url, Some(&body), &hdrs).await?;
        assert!(matches!(res.status, 400 | 403), "{}", res.text);
    }

    // 重复 JSON 键（同值或覆盖高危后值）、未知字段一律 400。
    let ws_s = serde_json::to_string(&ws)?;
    let pid_s = serde_json::to_string(&root.pid)?;
    let cwd_s = serde_json::to_string(&posix(&repo))?;
    for raw in [
        format!(
            r#"{{"workspace_id":{ws_s},"process_id":{pid_s},"command":"ls","co\u006dmand":"ls","cwd":{cwd_s}}}"#
        ),
        format!(
            r#"{{"workspace_id":{ws_s},"workspace_id":{ws_s},"process_id":{pid_s},"command":"git status","cwd":{cwd_s}}}"#
        ),
        format!(
            r#"{{"workspace_id":{ws_s},"process_id":{pid_s},"command":"git status","command":"git push origin main","cwd":{cwd_s}}}"#
        ),
        format!(
            r#"{{"workspace_id":{ws_s},"process_id":{pid_s},"command":"git status","cwd":{cwd_s},"extra":true}}"#
        ),
    ] {
        let res = post_kernel(&daemon.origin, &root.token, &raw).await?;
        assert_eq!(res.status, 400, "{}", res.text);
    }

    // 跨进程 / 跨工作区 / 伪造令牌拒绝。
    let cross_process = kernel_body(&ws, "proc-other", "git status", &repo);
    assert_eq!(
        post_kernel(&daemon.origin, &root.token, &cross_process)
            .await?
            .status,
        403
    );
    let other_ws_body = kernel_body("ws-unopened", &root.pid, "git status", &repo);
    assert_eq!(
        post_kernel(&daemon.origin, &root.token, &other_ws_body)
            .await?
            .status,
        403
    );
    let forged = kernel_body(&ws, &root.pid, "git status", &repo);
    assert_eq!(
        post_kernel(&daemon.origin, "lbp_forged", &forged)
            .await?
            .status,
        401
    );
    let ok = post_kernel(&daemon.origin, &root.token, &body).await?;
    assert_eq!(ok.status, 200, "{}", ok.text);
    assert_eq!(ok.json()?["decision"], "allow");

    // 越界 cwd 与符号链接/junction 逃逸一律硬阻断（200 blocked）。
    let outside_cwd = _tmp.path().to_path_buf();
    let outside_body = kernel_body(&ws, &root.pid, "git status", &outside_cwd);
    let outside_res = post_kernel(&daemon.origin, &root.token, &outside_body).await?;
    assert_eq!(outside_res.status, 200, "{}", outside_res.text);
    assert_eq!(outside_res.json()?["allowed"], false);
    let outside_dir = _tmp.path().join("outside");
    fs::create_dir_all(&outside_dir)?;
    common::link_dir(&repo.join("escape"), &outside_dir)?;
    let escape_body = kernel_body(&ws, &root.pid, "git status", &repo.join("escape"));
    let escape_res = post_kernel(&daemon.origin, &root.token, &escape_body).await?;
    assert_eq!(escape_res.status, 200, "{}", escape_res.text);
    assert_eq!(escape_res.json()?["decision"], "blocked");
    assert_eq!(escape_res.json()?["allowed"], false);

    // 打开第二工作区并 focus；旧工作区令牌仍只能按自身 claims.workspace_id 解析，绝不回退 active_workspace。
    let repo2 = _tmp.path().join("repo2");
    init_repo(&repo2)?;
    let opened = daemon
        .req(
            "POST",
            "/api/workspaces",
            Some(json!({ "repo_root": repo2.to_string_lossy() })),
            &[],
        )
        .await?;
    assert_eq!(opened.status, 200, "{}", opened.text);
    let ws2 = opened.json()?["workspaces"]
        .as_array()
        .ok_or("missing workspaces")?
        .iter()
        .filter_map(|w| w["workspace_id"].as_str())
        .find(|id| *id != ws)
        .ok_or("missing second workspace")?
        .to_owned();
    let focused = daemon
        .req("POST", &format!("/api/workspaces/{ws2}/focus"), None, &[])
        .await?;
    assert_eq!(focused.status, 200, "{}", focused.text);
    let other = kernel_body(&ws2, &root.pid, "git status", &repo2);
    assert_eq!(
        post_kernel(&daemon.origin, &root.token, &other)
            .await?
            .status,
        403
    );
    let own = kernel_body(&ws, &root.pid, "git status", &repo);
    let own_res = post_kernel(&daemon.origin, &root.token, &own).await?;
    assert_eq!(own_res.status, 200, "{}", own_res.text);
    assert_eq!(own_res.json()?["decision"], "allow");

    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn handoff_and_turn_restart_reject_stale_tokens_and_superseded_exec() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    init_repo(&repo)?;
    let script = write_script(tmp.path(), "turn.py", TURN_SCRIPT)?;
    let trusted = trusted_scripts_env(&[&script]);
    let python = python_bin()?;

    // 1) context_pct 超阈值触发自动 handoff：旧 root 报废换代（generation 2 新进程）。
    let dump = tmp.path().join("dumps");
    fs::create_dir_all(&dump)?;
    let handoff_script = write_script(tmp.path(), "handoff.py", ROOT_SCRIPT)?;
    let handoff_trusted = trusted_scripts_env(&[&handoff_script]);
    let handoff_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix(&handoff_script),
        posix(&dump)
    );
    let handoff_daemon = Daemon::start_with_env(
        &repo,
        &tmp.path().join("handoff_data"),
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", handoff_trusted.as_str())],
    )
    .await?;
    let created = handoff_daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", handoff_daemon.ws_id),
            Some(json!({
                "title": "Handoff",
                "prompt": "initial",
                "preset_id": "claude",
                "custom_cmd": handoff_cmd,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write",
                "context_threshold_pct": 80
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201, "{}", created.text);
    let goal = created.json()?;
    let gid = goal["goal_id"].as_str().ok_or("gid")?.to_owned();
    let pid1 = goal["root_process_id"].as_str().ok_or("pid1")?.to_owned();
    let dumped = read_json_file(&dump.join(format!("{pid1}.json"))).await?;
    let tok1 = dumped["token"].as_str().ok_or("tok1")?.to_owned();
    let _ = wait_proc_state(&handoff_daemon, &gid, &pid1, "RUNNING").await?;

    let trigger = handoff_daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/goals/{gid}/message",
                handoff_daemon.ws_id
            ),
            Some(json!({ "content": "TRIGGER_CTX" })),
            &[],
        )
        .await?;
    assert_eq!(trigger.status, 200, "{}", trigger.text);
    let pid2 = wait_new_root(&handoff_daemon, &gid, &pid1).await?;
    let dumped2 = read_json_file(&dump.join(format!("{pid2}.json"))).await?;
    let tok2 = dumped2["token"].as_str().ok_or("tok2")?.to_owned();
    let old_gen = post_kernel(
        &handoff_daemon.origin,
        &tok1,
        &kernel_body(&handoff_daemon.ws_id, &pid1, "git status", &repo),
    )
    .await?;
    assert!(
        matches!(old_gen.status, 401 | 403 | 409),
        "{} {}",
        old_gen.status,
        old_gen.text
    );
    let new_gen = post_kernel(
        &handoff_daemon.origin,
        &tok2,
        &kernel_body(&handoff_daemon.ws_id, &pid2, "git status", &repo),
    )
    .await?;
    assert_eq!(new_gen.status, 200, "{}", new_gen.text);
    assert_eq!(new_gen.json()?["decision"], "allow");
    let cancelled = handoff_daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/goals/{gid}/cancel",
                handoff_daemon.ws_id
            ),
            None,
            &[],
        )
        .await?;
    assert_eq!(cancelled.status, 200, "{}", cancelled.text);
    let _ = wait_proc_state(&handoff_daemon, &gid, &pid2, "REAPED").await?;
    let reaped = post_kernel(
        &handoff_daemon.origin,
        &tok2,
        &kernel_body(&handoff_daemon.ws_id, &pid2, "git status", &repo),
    )
    .await?;
    assert!(
        matches!(reaped.status, 401 | 403 | 409),
        "{} {}",
        reaped.status,
        reaped.text
    );
    handoff_daemon.stop().await?;

    // 2) IdleForTurn 多轮重启：同进程 exec_seq 递增，旧 exec 令牌失效；伪造更新 exec_seq 行后继令牌被拒。
    let log2 = tmp.path().join("turns2.jsonl");
    let cmd2 = format!("{python} -u \"{}\" \"{}\"", posix(&script), posix(&log2));
    let tmp2 = tempdir()?;
    let repo2 = tmp2.path().join("repo");
    let data2 = tmp2.path().join("data");
    init_repo(&repo2)?;
    let d2 = Daemon::start_with_env(
        &repo2,
        &data2,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let created2 = d2
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", d2.ws_id),
            Some(json!({
                "title": "Turns",
                "prompt": "turn-0",
                "preset_id": "claude",
                "custom_cmd": cmd2,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write",
                "max_turns": 24
            })),
            &[],
        )
        .await?;
    assert_eq!(created2.status, 201, "{}", created2.text);
    let goal2 = created2.json()?;
    let gid2 = goal2["goal_id"].as_str().ok_or("gid2")?.to_owned();
    let root_pid = goal2["root_process_id"]
        .as_str()
        .ok_or("root_pid")?
        .to_owned();
    let launches = read_log(&log2, 1).await?;
    let exec1_tok = launches[0]["token"].as_str().ok_or("exec1 tok")?.to_owned();
    let _ = wait_proc_state(&d2, &gid2, &root_pid, "WAITING_INPUT").await?;
    assert_eq!(
        post_kernel(
            &d2.origin,
            &exec1_tok,
            &kernel_body(&d2.ws_id, &root_pid, "git status", &repo2)
        )
        .await?
        .status,
        401
    );
    let started = d2
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{gid2}/message", d2.ws_id),
            Some(json!({ "content": "HOLD" })),
            &[],
        )
        .await?;
    assert_eq!(started.status, 200, "{}", started.text);
    let launches = read_log(&log2, 2).await?;
    let exec2_tok = launches[1]["token"].as_str().ok_or("exec2 tok")?.to_owned();
    let _ = wait_proc_state(&d2, &gid2, &root_pid, "RUNNING").await?;
    let old_exec = post_kernel(
        &d2.origin,
        &exec1_tok,
        &kernel_body(&d2.ws_id, &root_pid, "git status", &repo2),
    )
    .await?;
    assert!(
        matches!(old_exec.status, 401 | 403 | 409),
        "{} {}",
        old_exec.status,
        old_exec.text
    );
    let current = post_kernel(
        &d2.origin,
        &exec2_tok,
        &kernel_body(&d2.ws_id, &root_pid, "git status", &repo2),
    )
    .await?;
    assert_eq!(current.status, 200, "{}", current.text);
    assert_eq!(current.json()?["decision"], "allow");

    // 模拟 `processes.active_exec_seq` 已被更新执行推进（同事务插入的新 launching 行）：
    // 即使旧 exec 记录表面仍 active，也必须因被更新 exec_seq 取代而 403。
    let db2 = common::workspace_db(&repo2);
    sqlite_exec(
        &db2,
        &format!(
            "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,state,created_at,updated_at) \
             VALUES ('{root_pid}',1,3,'test-superseded','launching','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z');"
        ),
    )?;
    let superseded = post_kernel(
        &d2.origin,
        &exec2_tok,
        &kernel_body(&d2.ws_id, &root_pid, "git status", &repo2),
    )
    .await?;
    assert_eq!(superseded.status, 403, "{}", superseded.text);
    sqlite_exec(
        &db2,
        "DELETE FROM process_execs WHERE instance_id='test-superseded';",
    )?;
    sqlite_exec(
        &db2,
        &format!("UPDATE processes SET active_exec_seq=3 WHERE process_id='{root_pid}';"),
    )?;
    let stale = post_kernel(
        &d2.origin,
        &exec2_tok,
        &kernel_body(&d2.ws_id, &root_pid, "git status", &repo2),
    )
    .await?;
    assert_eq!(stale.status, 403, "{}", stale.text);
    sqlite_exec(
        &db2,
        &format!("UPDATE processes SET active_exec_seq=2 WHERE process_id='{root_pid}';"),
    )?;
    let restored = post_kernel(
        &d2.origin,
        &exec2_tok,
        &kernel_body(&d2.ws_id, &root_pid, "git status", &repo2),
    )
    .await?;
    assert_eq!(restored.status, 200, "{}", restored.text);
    d2.stop().await?;
    Ok(())
}

async fn wait_new_root(
    daemon: &Daemon,
    goal_id: &str,
    old_pid: &str,
) -> Result<String, Box<dyn Error>> {
    for _ in 0..400 {
        let res = daemon
            .req(
                "GET",
                &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
                None,
                &[],
            )
            .await?;
        if res.status == 200
            && let Some(found) = res
                .json()?
                .as_array()
                .and_then(|list| {
                    list.iter().find(|p| {
                        p["kind"] == "root" && p["process_id"] != old_pid && p["generation"] == 2
                    })
                })
                .and_then(|p| p["process_id"].as_str())
                .map(str::to_owned)
        {
            return Ok(found);
        }
        sleep(Duration::from_millis(25)).await;
    }
    Err("timed out waiting for generation 2 root".into())
}

async fn read_log(path: &Path, count: usize) -> Result<Vec<Value>, Box<dyn Error>> {
    for _ in 0..400 {
        let lines: Vec<Value> = fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .collect();
        if lines.len() >= count {
            return Ok(lines);
        }
        sleep(Duration::from_millis(20)).await;
    }
    Err(format!("timed out waiting for {count} log lines").into())
}

#[tokio::test]
async fn approval_waits_unlocked_and_rechecks_on_approve_deny_cancel() -> TestResult {
    let Fixture {
        _tmp,
        daemon,
        root,
        repo,
        ..
    } = start_fixture(&[]).await?;
    let ws = daemon.ws_id.clone();

    // 正常批准：挂起期间并行读 DB（/goals）与 DB 写操作绝不被锁阻塞。
    let body = kernel_body(&ws, &root.pid, "git push origin main", &repo);
    let pending_task = spawn_kernel(daemon.origin.clone(), root.token.clone(), body.clone());
    let pending = wait_pending(&daemon, "git push origin main").await?;
    let rid = pending["request_id"].as_str().ok_or("rid")?.to_owned();
    assert!(rid.starts_with("kernel-"));
    assert_eq!(pending["agent_id"], root.pid);
    assert_eq!(pending["action_type"], "git_push");
    assert_eq!(pending["approved"], Value::Null);

    let goals_res = timeout(
        Duration::from_secs(5),
        daemon.req("GET", &format!("/api/workspaces/{ws}/goals"), None, &[]),
    )
    .await??;
    assert_eq!(goals_res.status, 200, "{}", goals_res.text);
    let patch_res = timeout(
        Duration::from_secs(5),
        daemon.req(
            "PATCH",
            &format!("/api/workspaces/{ws}/goals/{}/permission", root.goal_id),
            Some(json!({ "permission_mode": "auto" })),
            &[],
        ),
    )
    .await??;
    assert_eq!(patch_res.status, 200, "{}", patch_res.text);
    let write_res = timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking({
            let db = common::workspace_db(&repo);
            let gid = root.goal_id.clone();
            move || {
                sqlite_exec(
                    &db,
                    &format!("UPDATE goals SET updated_at=updated_at WHERE goal_id='{gid}';"),
                )
                .map_err(|err| err.to_string())
            }
        }),
    )
    .await
    .map_err(|_| "DB write blocked during approval wait")??;
    assert!(write_res.is_ok(), "{write_res:?}");

    let approved = decide(&daemon, &rid, true).await?;
    assert_eq!(approved.status, 200, "{}", approved.text);
    assert_eq!(approved.json()?["approved"], true);
    let (status, text) = pending_task.await.map_err(|err| err.to_string())??;
    assert_eq!(status, 200, "{text}");
    let decision = status_decision(&text);
    assert_eq!(decision["decision"], "allow", "{text}");
    assert_eq!(decision["allowed"], true, "{text}");

    let cwd = repo.join("pending-cwd");
    std::fs::create_dir(&cwd)?;
    let moved = spawn_kernel(
        daemon.origin.clone(),
        root.token.clone(),
        kernel_body(&ws, &root.pid, "git push origin main", &cwd),
    );
    let pending = wait_pending(&daemon, "git push origin main").await?;
    std::fs::remove_dir(&cwd)?;
    let approved = decide(&daemon, pending["request_id"].as_str().ok_or("rid")?, true).await?;
    assert_eq!(approved.status, 200);
    let (status, text) = moved.await??;
    assert_eq!(status, 200);
    assert_eq!(status_decision(&text)["decision"], "blocked");

    // 拒绝：返回 blocked。
    let deny_task = spawn_kernel(
        daemon.origin.clone(),
        root.token.clone(),
        kernel_body(&ws, &root.pid, "git push origin main", &repo),
    );
    let pending = wait_pending(&daemon, "git push origin main").await?;
    let rid = pending["request_id"].as_str().ok_or("rid")?.to_owned();
    let denied = decide(&daemon, &rid, false).await?;
    assert_eq!(denied.status, 200, "{}", denied.text);
    assert_eq!(denied.json()?["approved"], false);
    let (status, text) = deny_task.await.map_err(|err| err.to_string())??;
    assert_eq!(status, 200, "{text}");
    let decision = status_decision(&text);
    assert_eq!(decision["decision"], "blocked", "{text}");
    assert_eq!(decision["allowed"], false, "{text}");
    wait_no_approvals(&daemon).await?;

    // 等待审批期间取消/终止进程，随后批准仍必须拒绝。
    let cancel_task = spawn_kernel(
        daemon.origin.clone(),
        root.token.clone(),
        kernel_body(&ws, &root.pid, "git push origin main", &repo),
    );
    let pending = wait_pending(&daemon, "git push origin main").await?;
    let rid = pending["request_id"].as_str().ok_or("rid")?.to_owned();
    let cancelled = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws}/goals/{}/cancel", root.goal_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(cancelled.status, 200, "{}", cancelled.text);
    let _ = wait_proc_state(&daemon, &root.goal_id, &root.pid, "REAPED").await?;
    let approved = decide(&daemon, &rid, true).await?;
    assert_eq!(approved.status, 200, "{}", approved.text);
    let (status, text) = cancel_task.await.map_err(|err| err.to_string())??;
    assert!(matches!(status, 403 | 409), "status={status} text={text}");
    wait_no_approvals(&daemon).await?;
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn approval_rechecks_handoff_and_budget_exhaustion_after_approval() -> TestResult {
    let Fixture {
        _tmp,
        daemon,
        root,
        repo,
        ..
    } = start_fixture(&[]).await?;
    let ws = daemon.ws_id.clone();

    // a) 等待审批期间 handoff 换代（context 阈值触发），随后批准旧代次请求必须拒绝。
    let task = spawn_kernel(
        daemon.origin.clone(),
        root.token.clone(),
        kernel_body(&ws, &root.pid, "git push origin main", &repo),
    );
    let pending = wait_pending(&daemon, "git push origin main").await?;
    let rid = pending["request_id"].as_str().ok_or("rid")?.to_owned();
    let message = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws}/goals/{}/message", root.goal_id),
            Some(json!({ "content": "TRIGGER_CTX" })),
            &[],
        )
        .await?;
    assert_eq!(message.status, 200, "{}", message.text);
    let new_pid = wait_new_root(&daemon, &root.goal_id, &root.pid).await?;
    assert_ne!(new_pid, root.pid);
    let approved = decide(&daemon, &rid, true).await?;
    assert_eq!(approved.status, 200, "{}", approved.text);
    let (status, text) = task.await.map_err(|err| err.to_string())??;
    assert!(matches!(status, 403 | 409), "status={status} text={text}");
    wait_no_approvals(&daemon).await?;

    daemon.stop().await?;

    // b) 独立守护进程：等待审批期间预算耗尽（新落库已结算用量越过限额），随后批准必须拒绝。
    let tmp2 = tempdir()?;
    let repo2 = tmp2.path().join("repo");
    let data2 = tmp2.path().join("data");
    let dump2 = tmp2.path().join("dumps");
    fs::create_dir_all(&dump2)?;
    init_repo(&repo2)?;
    let script2 = write_script(tmp2.path(), "root.py", ROOT_SCRIPT)?;
    let trusted2 = trusted_scripts_env(&[&script2]);
    let daemon2 = Daemon::start_with_env(
        &repo2,
        &data2,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted2.as_str())],
    )
    .await?;
    let budget_root = create_root(
        &daemon2,
        &dump2,
        &script2,
        json!({ "usage_limits": { "tokens": 5 } }),
    )
    .await?;
    let ws2 = daemon2.ws_id.clone();
    let task = spawn_kernel(
        daemon2.origin.clone(),
        budget_root.token.clone(),
        kernel_body(&ws2, &budget_root.pid, "git push origin main", &repo2),
    );
    let pending = wait_pending(&daemon2, "git push origin main").await?;
    let rid = pending["request_id"].as_str().ok_or("rid")?.to_owned();
    let db = common::workspace_db(&repo2);
    let gid = budget_root.goal_id.clone();
    let pid = budget_root.pid.clone();
    // 未结算缺报行令限额维度进入 pending：预算准入 fail-closed，后台对账不会提前终止进程，
    // 因此批准唤醒后的复核必须直接以预算阻断拒绝。
    sqlite_exec(
        &db,
        &format!(
            "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,minor,tokens_precision,cost_precision,settled) \
             VALUES ('test-pending-{pid}','{gid}','{pid}',NULL,NULL,NULL,'missing','missing',0);"
        ),
    )?;
    let approved = decide(&daemon2, &rid, true).await?;
    assert_eq!(approved.status, 200, "{}", approved.text);
    let (status, text) = task.await.map_err(|err| err.to_string())??;
    assert_eq!(status, 200, "{text}");
    let decision = status_decision(&text);
    assert_eq!(decision["decision"], "blocked", "{text}");
    assert_eq!(decision["allowed"], false, "{text}");
    assert!(
        decision["reason"]
            .as_str()
            .is_some_and(|reason| reason.to_ascii_lowercase().contains("budget")),
        "{text}"
    );
    daemon2.stop().await?;
    let _ = tmp2;
    Ok(())
}

#[tokio::test]
async fn approval_timeout_no_channel_and_disconnect_all_reject() -> TestResult {
    // 1) 超时拒绝且不清理 pending。
    let Fixture {
        _tmp: _tmp_timeout,
        daemon: timeout_daemon,
        root: timeout_root,
        repo: timeout_repo,
        ..
    } = start_fixture(&[("LOCKBAY_POLICY_APPROVAL_TIMEOUT_MS", "450")]).await?;
    let body = kernel_body(
        &timeout_daemon.ws_id,
        &timeout_root.pid,
        "git push origin main",
        &timeout_repo,
    );
    let timed_out = spawn_kernel(
        timeout_daemon.origin.clone(),
        timeout_root.token.clone(),
        body,
    );
    let (status, text) = timed_out.await.map_err(|err| err.to_string())??;
    assert_eq!(status, 200, "{text}");
    let decision = status_decision(&text);
    assert_eq!(decision["decision"], "blocked", "{text}");
    assert_eq!(decision["allowed"], false, "{text}");
    assert!(
        decision["reason"]
            .as_str()
            .is_some_and(|reason| reason.to_ascii_lowercase().contains("timed out")),
        "{text}"
    );
    wait_no_approvals(&timeout_daemon).await?;
    timeout_daemon.stop().await?;

    // 2) 无审批通路兜底拒绝，绝不挂起或放行。
    let Fixture {
        _tmp: _tmp_no_channel,
        daemon: no_channel_daemon,
        root: no_channel_root,
        repo: no_channel_repo,
        ..
    } = start_fixture(&[("LOCKBAY_POLICY_APPROVAL_CHANNEL", "disabled")]).await?;
    let res = post_kernel(
        &no_channel_daemon.origin,
        &no_channel_root.token,
        &kernel_body(
            &no_channel_daemon.ws_id,
            &no_channel_root.pid,
            "git push origin main",
            &no_channel_repo,
        ),
    )
    .await?;
    assert_eq!(res.status, 200, "{}", res.text);
    let decision = res.json()?;
    assert_eq!(decision["decision"], "blocked", "{}", res.text);
    assert_eq!(decision["allowed"], false);
    assert!(
        decision["reason"]
            .as_str()
            .is_some_and(|reason| reason.to_ascii_lowercase().contains("approval channel")),
        "{}",
        res.text
    );
    assert!(approvals(&no_channel_daemon).await?.is_empty());
    no_channel_daemon.stop().await?;

    // 3) HTTP 客户端断连取消：挂起审批必须立即清理且后续决定 404。
    let Fixture {
        _tmp: _tmp_disconnect,
        daemon,
        root,
        repo,
        ..
    } = start_fixture(&[]).await?;
    let body = kernel_body(&daemon.ws_id, &root.pid, "git push origin main", &repo);
    let stream = open_raw_policy(&daemon.origin, &root.token, &body).await?;
    let pending = wait_pending(&daemon, "git push origin main").await?;
    let rid = pending["request_id"].as_str().ok_or("rid")?.to_owned();
    drop(stream);
    wait_no_approvals(&daemon).await?;
    let gone = decide(&daemon, &rid, true).await?;
    assert_eq!(gone.status, 404, "{}", gone.text);
    daemon.stop().await?;

    let _ = (_tmp_timeout, _tmp_no_channel, _tmp_disconnect);
    Ok(())
}

async fn open_raw_policy(
    origin: &str,
    token: &str,
    body: &str,
) -> Result<tokio::net::TcpStream, Box<dyn Error>> {
    use tokio::io::AsyncWriteExt;
    let host_port = origin.strip_prefix("http://").ok_or("bad origin")?;
    let mut stream = tokio::net::TcpStream::connect(host_port).await?;
    let request = format!(
        "POST /api/policy/check HTTP/1.1\r\nHost: {host_port}\r\nX-Lockbay-Client: agent-kernel\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await?;
    stream.flush().await?;
    Ok(stream)
}

#[tokio::test]
async fn readonly_probe_and_reviewer_hard_blocks_without_approval() -> TestResult {
    let Fixture {
        _tmp,
        daemon,
        root,
        repo,
        dump,
        script,
    } = start_fixture(&[]).await?;
    let ws = daemon.ws_id.clone();
    let py = python_bin()?;
    let child_cmd = format!("{py} -u \"{}\" \"{}\"", posix(&script), posix(&dump));
    let auth = format!("Bearer {}", root.token);

    let probe_resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{}/probe", daemon.origin, root.pid),
        Some(&json!({ "prompt": "inspect", "custom_cmd": child_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(probe_resp.status, 201, "{}", probe_resp.text);
    let probe_pid = probe_resp.json()?["process_id"]
        .as_str()
        .ok_or("missing probe pid")?
        .to_owned();
    let probe_token = read_json_file(&dump.join(format!("{probe_pid}.json"))).await?["token"]
        .as_str()
        .ok_or("missing probe token")?
        .to_owned();

    let review_resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{}/review", daemon.origin, root.pid),
        Some(&json!({ "custom_cmd": child_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(review_resp.status, 201, "{}", review_resp.text);
    let rev_pid = review_resp.json()?["process_id"]
        .as_str()
        .ok_or("missing reviewer pid")?
        .to_owned();
    let rev_token = read_json_file(&dump.join(format!("{rev_pid}.json"))).await?["token"]
        .as_str()
        .ok_or("missing reviewer token")?
        .to_owned();

    // 明确只读命令放行。
    for (pid, token, command) in [
        (&probe_pid, &probe_token, "git status"),
        (&rev_pid, &rev_token, "ls -la"),
    ] {
        let res = post_kernel(
            &daemon.origin,
            token,
            &kernel_body(&ws, pid, command, &repo),
        )
        .await?;
        assert_eq!(res.status, 200, "{} {}", res.text, command);
        assert_eq!(res.json()?["decision"], "allow", "{command}: {}", res.text);
    }
    // 写操作、提权、重定向、不明命令硬阻断且绝不进入审批。
    for (pid, token, command) in [
        (&probe_pid, &probe_token, "rm README.md"),
        (&probe_pid, &probe_token, "git commit -m change"),
        (&probe_pid, &probe_token, "python script.py"),
        (&probe_pid, &probe_token, "echo hi > pwn.txt"),
        (&probe_pid, &probe_token, "sudo ls"),
        (&rev_pid, &rev_token, "git push origin main"),
        (&rev_pid, &rev_token, "git diff --ext-diff"),
        (&probe_pid, &probe_token, "rg --pre=sh pattern"),
    ] {
        let res = post_kernel(
            &daemon.origin,
            token,
            &kernel_body(&ws, pid, command, &repo),
        )
        .await?;
        assert_eq!(res.status, 200, "{} {}", res.text, command);
        let decision = res.json()?;
        assert_eq!(decision["decision"], "blocked", "{command}: {}", res.text);
        assert_eq!(decision["allowed"], false, "{command}: {}", res.text);
    }
    assert!(
        approvals(&daemon).await?.is_empty(),
        "read-only role blocks must never create approval requests"
    );
    daemon.stop().await?;
    Ok(())
}
