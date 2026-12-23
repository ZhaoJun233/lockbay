mod common;

use common::{Daemon, TestResult, init_repo, raw_http};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{error::Error, fs, path::Path, process::Stdio, time::Duration};
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::{sleep, timeout},
};

fn find_python() -> Result<String, Box<dyn Error>> {
    for bin in ["python", "python3"] {
        if std::process::Command::new(bin)
            .arg("--version")
            .output()
            .is_ok_and(|out| out.status.success())
        {
            return Ok(bin.into());
        }
    }
    Err("python executable not found".into())
}

fn posix_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn parent_pid() -> String {
    std::process::id().to_string()
}

fn header<'a>(res: &'a common::HttpRes, name: &str) -> Option<&'a str> {
    res.headers.get(name).and_then(|v| v.to_str().ok())
}

fn proof(secret: &str, nonce: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    hasher.update(b":");
    hasher.update(nonce.as_bytes());
    format!("{:x}", hasher.finalize())
}

fn keys_of(body: &Value) -> Vec<&str> {
    body.as_object()
        .map(|obj| obj.keys().map(String::as_str).collect())
        .unwrap_or_default()
}

async fn wait_for_file(path: &Path) -> TestResult {
    timeout(Duration::from_secs(20), async {
        loop {
            if fs::metadata(path).is_ok_and(|m| m.len() > 0) {
                return Ok::<(), Box<dyn Error>>(());
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    Ok(())
}

async fn assert_file_stopped(path: &Path) -> TestResult {
    wait_for_file(path).await?;
    sleep(Duration::from_millis(250)).await;
    let first = fs::read(path)?;
    sleep(Duration::from_millis(350)).await;
    let second = fs::read(path)?;
    if first != second {
        return Err(format!("process still writing heartbeat {}", path.display()).into());
    }
    Ok(())
}

async fn shutdown_active(daemon: &Daemon) -> Result<common::HttpRes, Box<dyn Error>> {
    let pid = parent_pid();
    daemon
        .req(
            "POST",
            "/api/agent-os/shutdown-active",
            None,
            &[("x-lockbay-parent-pid", pid.as_str())],
        )
        .await
}

#[tokio::test]
async fn shutdown_active_enforces_desktop_guards_and_no_store() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &data).await?;
    let url = format!("{}/api/agent-os/shutdown-active", d.origin);
    let pid = parent_pid();
    let other_pid = (std::process::id() + 1).to_string();

    let no_auth = raw_http(
        "POST",
        &url,
        None,
        &[
            ("x-lockbay-client", "desktop-ui"),
            ("x-lockbay-parent-pid", &pid),
        ],
    )
    .await?;
    assert_eq!(no_auth.status, 401, "{}", no_auth.text);
    assert_eq!(header(&no_auth, "cache-control"), Some("no-store"));
    assert_eq!(no_auth.json()?["code"], "UNAUTHORIZED");

    let wrong_client = d
        .req(
            "POST",
            "/api/agent-os/shutdown-active",
            None,
            &[
                ("x-lockbay-client", "agent-kernel"),
                ("x-lockbay-parent-pid", &pid),
            ],
        )
        .await?;
    assert_eq!(wrong_client.status, 403, "{}", wrong_client.text);
    assert_eq!(header(&wrong_client, "cache-control"), Some("no-store"));
    assert_eq!(wrong_client.json()?["code"], "FORBIDDEN");

    let wrong_pid = d
        .req(
            "POST",
            "/api/agent-os/shutdown-active",
            None,
            &[("x-lockbay-parent-pid", other_pid.as_str())],
        )
        .await?;
    assert_eq!(wrong_pid.status, 409, "{}", wrong_pid.text);
    assert_eq!(header(&wrong_pid, "cache-control"), Some("no-store"));
    assert_eq!(wrong_pid.json()?["code"], "CONFLICT");

    let invalid_pid = d
        .req(
            "POST",
            "/api/agent-os/shutdown-active",
            None,
            &[("x-lockbay-parent-pid", "not-a-pid")],
        )
        .await?;
    assert_eq!(invalid_pid.status, 400, "{}", invalid_pid.text);
    assert_eq!(header(&invalid_pid, "cache-control"), Some("no-store"));

    let ok = shutdown_active(&d).await?;
    assert_eq!(ok.status, 200, "{}", ok.text);
    assert_eq!(header(&ok, "cache-control"), Some("no-store"));
    let body = ok.json()?;
    assert_eq!(
        keys_of(&body),
        vec![
            "all_stopped",
            "can_exit",
            "failed",
            "remaining",
            "stopped_goals",
            "stopped_slots",
            "workspaces"
        ]
    );
    assert_eq!(body["can_exit"], true);
    assert_eq!(body["all_stopped"], true);
    assert_eq!(body["stopped_goals"], 0);
    assert_eq!(body["stopped_slots"], 0);
    assert_eq!(body["remaining"], 0);
    assert_eq!(body["failed"], json!([]));
    let workspaces = body["workspaces"]
        .as_array()
        .ok_or("workspaces not array")?;
    assert_eq!(workspaces.len(), 1);
    assert_eq!(
        keys_of(&workspaces[0]),
        vec![
            "failed",
            "remaining",
            "stopped_goals",
            "stopped_slots",
            "workspace_id"
        ]
    );
    assert_eq!(workspaces[0]["workspace_id"], d.ws_id.as_str());
    assert_eq!(workspaces[0]["stopped_goals"], 0);
    assert_eq!(workspaces[0]["stopped_slots"], 0);
    assert_eq!(workspaces[0]["failed"], json!([]));
    assert_eq!(workspaces[0]["remaining"], 0);
    d.stop().await?;
    Ok(())
}

#[tokio::test]
async fn shutdown_active_cancels_goals_blocks_mutations_and_is_idempotent() -> TestResult {
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let hb = tmp.path().join("goal_hb.txt");
    let script = tmp.path().join("hold.py");
    fs::write(
        &script,
        "import sys, time\nhb = sys.argv[1]\nwhile True:\n    with open(hb, 'a', encoding='utf-8') as fh:\n        fh.write(str(time.time()))\n    time.sleep(0.05)\n",
    )?;
    let custom = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&script),
        posix_path(&hb)
    );
    let d = Daemon::start(&repo, &data).await?;
    let goals_url = format!("/api/workspaces/{}/goals", d.ws_id);
    let created = d
        .req(
            "POST",
            &goals_url,
            Some(json!({
                "title": "Active Goal",
                "prompt": "stay",
                "preset_id": "claude",
                "custom_cmd": custom,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write",
                "max_turns": 8
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201, "{}", created.text);
    let goal = created.json()?;
    let gid = goal["goal_id"]
        .as_str()
        .ok_or("missing goal_id")?
        .to_owned();
    wait_for_file(&hb).await?;

    let res = shutdown_active(&d).await?;
    assert_eq!(res.status, 200, "{}", res.text);
    assert_eq!(header(&res, "cache-control"), Some("no-store"));
    let body = res.json()?;
    assert_eq!(body["can_exit"], true, "{body}");
    assert_eq!(body["all_stopped"], true, "{body}");
    assert_eq!(body["stopped_goals"], 1, "{body}");
    assert_eq!(body["stopped_slots"], 0, "{body}");
    assert_eq!(body["remaining"], 0, "{body}");
    assert_eq!(body["failed"], json!([]), "{body}");
    let ws = &body["workspaces"][0];
    assert_eq!(ws["workspace_id"].as_str(), Some(d.ws_id.as_str()));
    assert_eq!(ws["stopped_goals"], 1);
    assert_eq!(ws["remaining"], 0);
    assert_eq!(ws["failed"], json!([]));

    let listed = d.req("GET", &goals_url, None, &[]).await?;
    let goals = listed.json()?;
    let found = goals
        .as_array()
        .and_then(|arr| arr.iter().find(|g| g["goal_id"] == gid.as_str()))
        .ok_or("goal missing after shutdown")?;
    assert_eq!(found["state"], "CANCELLED", "{found}");
    assert_file_stopped(&hb).await?;

    // 停机封锁态幂等可重试：再次调用返回零停止且仍可退出。
    let again = shutdown_active(&d).await?;
    assert_eq!(again.status, 200, "{}", again.text);
    let again_body = again.json()?;
    assert_eq!(again_body["can_exit"], true);
    assert_eq!(again_body["all_stopped"], true);
    assert_eq!(again_body["stopped_goals"], 0);
    assert_eq!(again_body["stopped_slots"], 0);
    assert_eq!(again_body["remaining"], 0);

    // 封锁新建 Goal / 恢复 / 交接（消息投递）与派生入口。
    let blocked_create = d
        .req(
            "POST",
            &goals_url,
            Some(json!({
                "title": "After Shutdown",
                "prompt": "no",
                "preset_id": "custom",
                "isolation_mode": "shared_read_write",
                "custom_cmd": "python -u -c \"import time;time.sleep(60)\""
            })),
            &[],
        )
        .await?;
    assert_eq!(blocked_create.status, 409, "{}", blocked_create.text);
    assert!(
        blocked_create.text.contains("shutting down"),
        "{}",
        blocked_create.text
    );

    let blocked_resume = d
        .req(
            "POST",
            &format!("{goals_url}/{gid}/resume"),
            Some(json!({})),
            &[],
        )
        .await?;
    assert_eq!(blocked_resume.status, 409, "{}", blocked_resume.text);
    assert!(
        blocked_resume.text.contains("shutting down"),
        "{}",
        blocked_resume.text
    );

    let blocked_message = d
        .req(
            "POST",
            &format!("{goals_url}/{gid}/message"),
            Some(json!({"content": "hi"})),
            &[],
        )
        .await?;
    assert_eq!(blocked_message.status, 409, "{}", blocked_message.text);
    assert!(
        blocked_message.text.contains("shutting down"),
        "{}",
        blocked_message.text
    );

    // 停机封锁态下拒绝新的手动槽与调度槽启动（409）。
    let base = format!("/api/workspaces/{}", d.ws_id);
    let blocked_slot = d
        .req(
            "POST",
            &format!("{base}/agents/agent-1/start"),
            Some(json!({
                "preset_id": "custom",
                "custom_cmd": "python -u -c \"import time;time.sleep(60)\"",
                "use_worktree": false
            })),
            &[],
        )
        .await?;
    assert_eq!(blocked_slot.status, 409, "{}", blocked_slot.text);
    assert!(
        blocked_slot.text.contains("shutting down"),
        "{}",
        blocked_slot.text
    );
    let blocked_schedule = d
        .req("POST", &format!("{base}/orchestrator/start"), None, &[])
        .await?;
    assert_eq!(blocked_schedule.status, 409, "{}", blocked_schedule.text);
    assert!(
        blocked_schedule.text.contains("shutting down"),
        "{}",
        blocked_schedule.text
    );

    d.stop().await?;
    Ok(())
}

#[tokio::test]
async fn shutdown_active_stops_manual_slots_without_orphans() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    fs::write(
        repo.join("hold_manual.py"),
        "import pathlib, time\np = pathlib.Path('hb_manual.txt')\nwhile True:\n    p.write_text(str(time.time()), encoding='utf-8')\n    time.sleep(0.05)\n",
    )?;
    let d = Daemon::start(&repo, &data).await?;
    let base = format!("/api/workspaces/{}", d.ws_id);
    let start = d
        .req(
            "POST",
            &format!("{base}/agents/agent-1/start"),
            Some(json!({
                "preset_id": "custom",
                "custom_cmd": "python -u hold_manual.py",
                "use_worktree": false
            })),
            &[],
        )
        .await?;
    assert_eq!(start.status, 200, "{}", start.text);
    let hb = repo.join("hb_manual.txt");
    wait_for_file(&hb).await?;

    let res = shutdown_active(&d).await?;
    assert_eq!(res.status, 200, "{}", res.text);
    let body = res.json()?;
    assert_eq!(body["can_exit"], true, "{body}");
    assert_eq!(body["all_stopped"], true, "{body}");
    assert_eq!(body["stopped_goals"], 0, "{body}");
    assert_eq!(body["stopped_slots"], 1, "{body}");
    assert_eq!(body["remaining"], 0, "{body}");
    assert_eq!(body["failed"], json!([]), "{body}");
    assert_eq!(body["workspaces"][0]["stopped_slots"], 1);
    assert_file_stopped(&hb).await?;

    let agents = d.req("GET", &format!("{base}/agents"), None, &[]).await?;
    let slots = agents.json()?;
    assert_eq!(slots["orchestrator_running"], false);
    let agent = slots["agents"]
        .as_array()
        .and_then(|arr| arr.iter().find(|a| a["agent_id"] == "agent-1"))
        .ok_or("agent-1 missing")?;
    assert_eq!(agent["pid"], Value::Null, "{agent}");
    assert_ne!(agent["status"], "RUNNING", "{agent}");

    let again = shutdown_active(&d).await?;
    let again_body = again.json()?;
    assert_eq!(again_body["stopped_slots"], 0);
    assert_eq!(again_body["can_exit"], true);
    d.stop().await?;
    Ok(())
}

struct Spawned {
    child: Child,
    origin: String,
}

async fn spawn_daemon(
    repo: &Path,
    data: &Path,
    with_parent: bool,
) -> Result<Spawned, Box<dyn Error>> {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_lockbayd"));
    cmd.args([
        "--port",
        "0",
        "--workspace",
        &repo.to_string_lossy(),
        "--data-dir",
        &data.to_string_lossy(),
        "--allow-dev-origin",
    ]);
    if with_parent {
        cmd.args(["--ephemeral-parent-pid", &parent_pid()]);
    }
    cmd.stderr(Stdio::piped()).stdout(Stdio::null());
    let mut child = cmd.spawn()?;
    let stderr = child.stderr.take().ok_or("missing lockbayd stderr")?;
    let mut reader = BufReader::new(stderr);
    let mut line = String::new();
    timeout(Duration::from_secs(30), reader.read_line(&mut line)).await??;
    let origin = line
        .trim()
        .strip_prefix("lockbayd listening on ")
        .ok_or_else(|| format!("unexpected startup line: {line}"))?
        .to_owned();
    // 保留 stderr 读取器避免管道缓冲阻塞：持续排空到后台任务。
    tokio::spawn(async move {
        let mut rest = String::new();
        while reader.read_line(&mut rest).await.is_ok_and(|n| n > 0) {
            rest.clear();
        }
    });
    Ok(Spawned { child, origin })
}

struct OwnershipFile {
    instance_id: String,
    challenge: String,
    shutdown_secret: String,
    pid: u32,
    parent_pid: Option<u32>,
}

fn read_ownership(data: &Path) -> Result<OwnershipFile, Box<dyn Error>> {
    let text = fs::read_to_string(data.join("daemon.ownership"))?;
    let p: Vec<&str> = text.split_whitespace().collect();
    if p.len() != 6 || p[0] != "lockbay-ownership-v2" {
        return Err(format!("unexpected ownership record: {text}").into());
    }
    Ok(OwnershipFile {
        instance_id: p[1].to_owned(),
        challenge: p[2].to_owned(),
        shutdown_secret: p[3].to_owned(),
        pid: p[4].parse()?,
        parent_pid: if p[5] == "none" {
            None
        } else {
            Some(p[5].parse()?)
        },
    })
}

#[tokio::test]
async fn managed_ownership_handshake_and_graceful_shutdown() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let mut spawned = spawn_daemon(&repo, &data, true).await?;
    let expected_pid = spawned.child.id().ok_or("missing daemon pid")?;
    let own = read_ownership(&data)?;
    assert_eq!(own.pid, expected_pid);
    assert_eq!(own.parent_pid, Some(std::process::id()));
    assert_eq!(own.instance_id.len(), 32);
    assert_eq!(own.challenge.len(), 64);
    assert_eq!(own.shutdown_secret.len(), 64);
    assert_ne!(own.challenge, own.shutdown_secret);
    assert!(own.instance_id.chars().all(|c| c.is_ascii_hexdigit()));
    assert!(own.challenge.chars().all(|c| c.is_ascii_hexdigit()));
    assert!(own.shutdown_secret.chars().all(|c| c.is_ascii_hexdigit()));
    let record = fs::read_to_string(data.join("daemon.ownership"))?;
    assert_eq!(
        record,
        format!(
            "lockbay-ownership-v2 {} {} {} {expected_pid} {}",
            own.instance_id,
            own.challenge,
            own.shutdown_secret,
            std::process::id()
        )
    );
    assert!(!data.join("daemon-ownership.json").exists());

    // 无 query 挑战为 5 段公开单行，绝不含 shutdown_secret。
    let wire = raw_http(
        "GET",
        &format!("{}/api/internal/ownership-challenge", spawned.origin),
        None,
        &[],
    )
    .await?;
    assert_eq!(wire.status, 200, "{}", wire.text);
    assert_eq!(header(&wire, "cache-control"), Some("no-store"));
    assert!(
        header(&wire, "content-type").is_some_and(|v| v.starts_with("text/plain")),
        "unexpected content-type"
    );
    let expected_challenge = format!(
        "lockbay-challenge-v2 {} {} {expected_pid} {}",
        own.instance_id,
        own.challenge,
        std::process::id()
    );
    assert_eq!(wire.text, expected_challenge);
    assert!(
        !wire.text.contains(&own.shutdown_secret),
        "challenge response leaked shutdown_secret: {}",
        wire.text
    );
    let expected_len = expected_challenge.len().to_string();
    assert_eq!(header(&wire, "content-length"), Some(expected_len.as_str()));
    assert!(header(&wire, "transfer-encoding").is_none());

    // 携带 nonce 的 JSON 仅含 challenge 与 HMAC，绝不回传 shutdown_secret。
    let nonce = "challenge-nonce-0123456789";
    let url = format!(
        "{}/api/internal/ownership-challenge?nonce={nonce}",
        spawned.origin
    );
    let challenge = raw_http("GET", &url, None, &[]).await?;
    assert_eq!(challenge.status, 200, "{}", challenge.text);
    assert_eq!(header(&challenge, "cache-control"), Some("no-store"));
    assert!(!challenge.text.contains(&own.shutdown_secret));
    let body = challenge.json()?;
    assert_eq!(body["pid"], json!(expected_pid));
    assert_eq!(body["ephemeral_parent_pid"], json!(std::process::id()));
    assert_eq!(body["instance_id"].as_str(), Some(own.instance_id.as_str()));
    assert_eq!(body["challenge"].as_str(), Some(own.challenge.as_str()));
    assert_eq!(body["nonce"], nonce);
    let expected_proof = proof(&own.challenge, nonce);
    assert_eq!(body["proof"].as_str(), Some(expected_proof.as_str()));
    assert!(body.get("secret").is_none());
    assert!(body.get("shutdown_secret").is_none());
    assert_eq!(
        keys_of(&body),
        vec![
            "challenge",
            "ephemeral_parent_pid",
            "instance_id",
            "nonce",
            "pid",
            "proof"
        ]
    );

    let short = raw_http(
        "GET",
        &format!(
            "{}/api/internal/ownership-challenge?nonce=short",
            spawned.origin
        ),
        None,
        &[],
    )
    .await?;
    assert_eq!(short.status, 400, "{}", short.text);
    assert_eq!(header(&short, "cache-control"), Some("no-store"));

    let cross_origin = raw_http("GET", &url, None, &[("origin", "https://evil.example")]).await?;
    assert_eq!(cross_origin.status, 403, "{}", cross_origin.text);
    assert_eq!(header(&cross_origin, "cache-control"), Some("no-store"));

    let shutdown_url = format!("{}/api/internal/managed-shutdown", spawned.origin);
    let wrong_parent = raw_http(
        "POST",
        &shutdown_url,
        Some(
            &json!({
                "parent_pid": std::process::id() + 1,
                "instance_id": own.instance_id,
                "shutdown_secret": own.shutdown_secret
            })
            .to_string(),
        ),
        &[],
    )
    .await?;
    assert_eq!(wrong_parent.status, 403, "{}", wrong_parent.text);
    assert_eq!(header(&wrong_parent, "cache-control"), Some("no-store"));

    let wrong_secret = raw_http(
        "POST",
        &shutdown_url,
        Some(
            &json!({
                "parent_pid": std::process::id(),
                "instance_id": own.instance_id,
                "shutdown_secret": "00".repeat(32)
            })
            .to_string(),
        ),
        &[],
    )
    .await?;
    assert_eq!(wrong_secret.status, 403, "{}", wrong_secret.text);

    let wrong_instance = raw_http(
        "POST",
        &shutdown_url,
        Some(
            &json!({
                "parent_pid": std::process::id(),
                "instance_id": "0".repeat(32),
                "shutdown_secret": own.shutdown_secret
            })
            .to_string(),
        ),
        &[],
    )
    .await?;
    assert_eq!(wrong_instance.status, 409, "{}", wrong_instance.text);

    let wire_bad = raw_http(
        "POST",
        &shutdown_url,
        Some(&format!(
            "lockbay-shutdown-v2 {} {} deadbeef",
            std::process::id(),
            own.instance_id
        )),
        &[("content-type", "text/plain")],
    )
    .await?;
    assert_eq!(wire_bad.status, 403, "{}", wire_bad.text);
    assert_eq!(header(&wire_bad, "cache-control"), Some("no-store"));

    let wire_v1 = raw_http(
        "POST",
        &shutdown_url,
        Some(&format!(
            "lockbay-shutdown-v1 {} {} {}",
            std::process::id(),
            own.instance_id,
            own.shutdown_secret
        )),
        &[("content-type", "text/plain")],
    )
    .await?;
    assert_eq!(wire_v1.status, 403, "{}", wire_v1.text);

    let health = raw_http("GET", &format!("{}/api/health", spawned.origin), None, &[]).await?;
    assert_eq!(health.status, 200, "daemon stopped on rejected request");

    let accepted = raw_http(
        "POST",
        &shutdown_url,
        Some(
            &json!({
                "parent_pid": std::process::id(),
                "instance_id": own.instance_id,
                "shutdown_secret": own.shutdown_secret
            })
            .to_string(),
        ),
        &[],
    )
    .await?;
    assert_eq!(accepted.status, 200, "{}", accepted.text);
    assert_eq!(header(&accepted, "cache-control"), Some("no-store"));
    let accepted_body = accepted.json()?;
    assert_eq!(accepted_body["accepted"], true);
    assert_eq!(accepted_body["pid"], json!(expected_pid));
    assert_eq!(
        accepted_body["instance_id"].as_str(),
        Some(own.instance_id.as_str())
    );

    let status = timeout(Duration::from_secs(20), spawned.child.wait()).await??;
    assert!(status.success(), "managed shutdown exit status: {status}");
    assert!(!data.join("daemon.ownership").exists());
    assert!(!data.join("daemon-ownership.json").exists());

    // Tauri 薄壳使用的 text/plain v2 受管关闭协议同样验证成功并优雅退出。
    let data3 = tmp.path().join("data3");
    let mut shell_managed = spawn_daemon(&repo, &data3, true).await?;
    let expected_pid3 = shell_managed.child.id().ok_or("missing daemon pid3")?;
    let own3 = read_ownership(&data3)?;
    let text_ok = raw_http(
        "POST",
        &format!("{}/api/internal/managed-shutdown", shell_managed.origin),
        Some(&format!(
            "lockbay-shutdown-v2 {} {} {}",
            std::process::id(),
            own3.instance_id,
            own3.shutdown_secret
        )),
        &[("content-type", "text/plain")],
    )
    .await?;
    assert_eq!(text_ok.status, 200, "{}", text_ok.text);
    assert_eq!(header(&text_ok, "cache-control"), Some("no-store"));
    let text_body = text_ok.json()?;
    assert_eq!(text_body["accepted"], true);
    assert_eq!(text_body["pid"], json!(expected_pid3));
    assert_eq!(
        text_body["instance_id"].as_str(),
        Some(own3.instance_id.as_str())
    );
    let status3 = timeout(Duration::from_secs(20), shell_managed.child.wait()).await??;
    assert!(
        status3.success(),
        "text/plain managed shutdown status: {status3}"
    );
    assert!(!data3.join("daemon.ownership").exists());

    // 非受管 daemon（无 --ephemeral-parent-pid）绝不开放受管停机入口。
    let data2 = tmp.path().join("data2");
    let mut unmanaged = spawn_daemon(&repo, &data2, false).await?;
    let own2 = read_ownership(&data2)?;
    assert_eq!(own2.parent_pid, None);
    let rejected = raw_http(
        "POST",
        &format!("{}/api/internal/managed-shutdown", unmanaged.origin),
        Some(
            &json!({
                "parent_pid": std::process::id(),
                "instance_id": own2.instance_id,
                "shutdown_secret": own2.shutdown_secret
            })
            .to_string(),
        ),
        &[],
    )
    .await?;
    assert_eq!(rejected.status, 403, "{}", rejected.text);
    assert_eq!(header(&rejected, "cache-control"), Some("no-store"));
    let rejected_wire = raw_http(
        "POST",
        &format!("{}/api/internal/managed-shutdown", unmanaged.origin),
        Some(&format!(
            "lockbay-shutdown-v2 {} {} {}",
            std::process::id(),
            own2.instance_id,
            own2.shutdown_secret
        )),
        &[("content-type", "text/plain")],
    )
    .await?;
    assert_eq!(rejected_wire.status, 403, "{}", rejected_wire.text);
    let _ = unmanaged.child.start_kill();
    let _ = unmanaged.child.wait().await;
    Ok(())
}

#[tokio::test]
async fn challenge_endpoint_never_exposes_shutdown_secret() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let mut spawned = spawn_daemon(&repo, &data, true).await?;
    let own = read_ownership(&data)?;
    let challenge_url = format!("{}/api/internal/ownership-challenge", spawned.origin);
    let wire = raw_http("GET", &challenge_url, None, &[]).await?;
    assert_eq!(wire.status, 200, "{}", wire.text);
    assert!(
        wire.text.starts_with("lockbay-challenge-v2 "),
        "{}",
        wire.text
    );
    assert!(
        !wire.text.contains(&own.shutdown_secret),
        "challenge response leaked shutdown_secret: {}",
        wire.text
    );
    let nonce_url = format!("{challenge_url}?nonce=secret-leak-check-0123456789");
    let json_text = raw_http("GET", &nonce_url, None, &[]).await?.text;
    assert!(
        !json_text.contains(&own.shutdown_secret),
        "json challenge leaked shutdown_secret: {json_text}"
    );
    // 用无鉴权 GET 拿到的公开 challenge 冒充 shutdown_secret 调用停机必须 403。
    let shutdown_url = format!("{}/api/internal/managed-shutdown", spawned.origin);
    let fake_json = raw_http(
        "POST",
        &shutdown_url,
        Some(
            &json!({
                "parent_pid": std::process::id(),
                "instance_id": own.instance_id,
                "shutdown_secret": own.challenge
            })
            .to_string(),
        ),
        &[],
    )
    .await?;
    assert_eq!(fake_json.status, 403, "{}", fake_json.text);
    assert_eq!(header(&fake_json, "cache-control"), Some("no-store"));
    let fake_text = raw_http(
        "POST",
        &shutdown_url,
        Some(&format!(
            "lockbay-shutdown-v2 {} {} {}",
            std::process::id(),
            own.instance_id,
            own.challenge
        )),
        &[("content-type", "text/plain")],
    )
    .await?;
    assert_eq!(fake_text.status, 403, "{}", fake_text.text);
    let health = raw_http("GET", &format!("{}/api/health", spawned.origin), None, &[]).await?;
    assert_eq!(health.status, 200, "daemon stopped on rejected request");
    let _ = spawned.child.start_kill();
    let _ = spawned.child.wait().await;
    Ok(())
}

#[tokio::test]
async fn shutdown_active_managed_mode_requires_matching_parent_pid_header() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let mut spawned = spawn_daemon(&repo, &data, true).await?;
    let token = fs::read_to_string(data.join("daemon.token"))?
        .trim()
        .to_owned();
    let auth = format!("Bearer {token}");
    let url = format!("{}/api/agent-os/shutdown-active", spawned.origin);
    let other_pid = (std::process::id() + 1).to_string();
    let pid = parent_pid();

    let missing = raw_http(
        "POST",
        &url,
        None,
        &[
            ("x-lockbay-client", "desktop-ui"),
            ("authorization", auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(missing.status, 400, "{}", missing.text);
    assert_eq!(header(&missing, "cache-control"), Some("no-store"));
    assert_eq!(missing.json()?["code"], "VALIDATION_ERROR");

    let empty = raw_http(
        "POST",
        &url,
        None,
        &[
            ("x-lockbay-client", "desktop-ui"),
            ("authorization", auth.as_str()),
            ("x-lockbay-parent-pid", ""),
        ],
    )
    .await?;
    assert_eq!(empty.status, 400, "{}", empty.text);
    assert_eq!(header(&empty, "cache-control"), Some("no-store"));

    let nonnumeric = raw_http(
        "POST",
        &url,
        None,
        &[
            ("x-lockbay-client", "desktop-ui"),
            ("authorization", auth.as_str()),
            ("x-lockbay-parent-pid", "not-a-pid"),
        ],
    )
    .await?;
    assert_eq!(nonnumeric.status, 400, "{}", nonnumeric.text);
    assert_eq!(header(&nonnumeric, "cache-control"), Some("no-store"));

    let mismatch = raw_http(
        "POST",
        &url,
        None,
        &[
            ("x-lockbay-client", "desktop-ui"),
            ("authorization", auth.as_str()),
            ("x-lockbay-parent-pid", other_pid.as_str()),
        ],
    )
    .await?;
    assert_eq!(mismatch.status, 409, "{}", mismatch.text);
    assert_eq!(header(&mismatch, "cache-control"), Some("no-store"));
    assert_eq!(mismatch.json()?["code"], "CONFLICT");

    let health = raw_http("GET", &format!("{}/api/health", spawned.origin), None, &[]).await?;
    assert_eq!(
        health.status, 200,
        "daemon must stay up after rejected shutdown"
    );

    let ok = raw_http(
        "POST",
        &url,
        None,
        &[
            ("x-lockbay-client", "desktop-ui"),
            ("authorization", auth.as_str()),
            ("x-lockbay-parent-pid", pid.as_str()),
        ],
    )
    .await?;
    assert_eq!(ok.status, 200, "{}", ok.text);
    let body = ok.json()?;
    assert_eq!(body["can_exit"], true, "{body}");
    assert_eq!(body["all_stopped"], true, "{body}");
    let _ = spawned.child.start_kill();
    let _ = spawned.child.wait().await;
    Ok(())
}

#[tokio::test]
async fn shutdown_active_reports_unreadable_ledger_as_failure() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &data).await?;
    // 工作区尚未创建账本时写入损坏 SQLite 文件，强制打开账本失败。
    let db_harness = repo.join(".harness/blackboard.db");
    let db_lockbay = repo.join(".lockbay/blackboard.db");
    let db = if db_lockbay.exists() && !db_harness.exists() {
        db_lockbay
    } else {
        db_harness
    };
    if let Some(parent) = db.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&db, b"not a sqlite database")?;

    let res = shutdown_active(&d).await?;
    assert_eq!(res.status, 200, "{}", res.text);
    assert_eq!(header(&res, "cache-control"), Some("no-store"));
    let body = res.json()?;
    assert_eq!(body["can_exit"], false, "{body}");
    assert_eq!(body["all_stopped"], false, "{body}");
    let failed = body["failed"].as_array().ok_or("failed not array")?;
    assert!(!failed.is_empty(), "{body}");
    assert!(body["remaining"].as_u64().unwrap_or(0) >= 1, "{body}");
    let workspaces = body["workspaces"]
        .as_array()
        .ok_or("workspaces not array")?;
    assert_eq!(workspaces.len(), 1, "{body}");
    let ws = &workspaces[0];
    assert_eq!(ws["workspace_id"].as_str(), Some(d.ws_id.as_str()));
    let ws_failed = ws["failed"]
        .as_array()
        .ok_or("workspace failed not array")?;
    assert!(!ws_failed.is_empty(), "{ws}");
    assert!(ws["remaining"].as_u64().unwrap_or(0) >= 1, "{ws}");
    let entry = &failed[0];
    assert_eq!(keys_of(entry), vec!["reason", "target_id", "workspace_id"]);
    assert_eq!(entry["workspace_id"].as_str(), Some(d.ws_id.as_str()));
    assert!(entry["reason"].as_str().is_some_and(|s| !s.is_empty()));
    d.stop().await?;
    Ok(())
}
