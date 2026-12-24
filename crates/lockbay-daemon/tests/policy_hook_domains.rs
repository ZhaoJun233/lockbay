mod common;

use common::{Daemon, HttpRes, TestResult, init_repo, python_bin, raw_http, trusted_scripts_env};
use serde_json::{Value, json};
use std::{
    error::Error,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::tempdir;
use tokio::time::sleep;

const ROOT_SCRIPT: &str = r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
}), encoding="utf-8")
for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    sys.stdout.write(json.dumps({"type":"assistant","message":{"content":[{"type":"text","text":f"echo:{line}"}]}}) + "\n")
    sys.stdout.flush()
"#;

struct RootAgent {
    process_id: String,
    token: String,
}

fn posix_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

async fn read_json_file(path: &Path) -> Result<Value, Box<dyn Error>> {
    for _ in 0..200 {
        if let Ok(raw) = fs::read_to_string(path)
            && let Ok(value) = serde_json::from_str::<Value>(&raw)
        {
            return Ok(value);
        }
        sleep(Duration::from_millis(25)).await;
    }
    Err(format!("timed out waiting for {}", path.display()).into())
}

async fn create_root_agent(
    daemon: &Daemon,
    dump_dir: &Path,
    script: &Path,
) -> Result<RootAgent, Box<dyn Error>> {
    let py = python_bin()?;
    let cmd = format!(
        "{py} -u \"{}\" \"{}\"",
        posix_path(script),
        posix_path(dump_dir)
    );
    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Policy Domain Goal",
                "prompt": "policy domain test",
                "preset_id": "claude",
                "custom_cmd": cmd,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    if created.status != 201 {
        return Err(format!("create goal failed: {} {}", created.status, created.text).into());
    }
    let goal = created.json()?;
    let goal_id = goal["goal_id"]
        .as_str()
        .ok_or("missing goal_id")?
        .to_owned();
    let process_id = goal["root_process_id"]
        .as_str()
        .ok_or("missing root_process_id")?
        .to_owned();
    let dumped = read_json_file(&dump_dir.join(format!("{process_id}.json"))).await?;
    let token = dumped["token"]
        .as_str()
        .ok_or("missing root token")?
        .to_owned();
    // 等待 Root 进入 RUNNING，确保进程身份已落库为 live。
    for _ in 0..200 {
        let res = daemon
            .req(
                "GET",
                &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
                None,
                &[],
            )
            .await?;
        if res.status == 200
            && let Some(proc_view) = res
                .json()?
                .as_array()
                .and_then(|list| list.iter().find(|p| p["process_id"] == process_id.as_str()))
            && proc_view["state"] == "RUNNING"
        {
            return Ok(RootAgent { process_id, token });
        }
        sleep(Duration::from_millis(25)).await;
    }
    Err(format!("root {process_id} did not reach RUNNING").into())
}

struct Fixture {
    _tmp: tempfile::TempDir,
    daemon: Daemon,
    root: RootAgent,
    repo: PathBuf,
}

async fn start_with_root() -> Result<Fixture, Box<dyn Error>> {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    let dump_dir = tmp.path().join("dumps");
    fs::create_dir_all(&dump_dir)?;
    init_repo(&repo)?;
    let script = dump_dir.join("policy_root.py");
    fs::write(&script, ROOT_SCRIPT)?;
    let trusted = trusted_scripts_env(&[&script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let root = create_root_agent(&daemon, &dump_dir, &script).await?;
    Ok(Fixture {
        _tmp: tmp,
        daemon,
        root,
        repo,
    })
}

fn kernel_body(ws: &str, pid: &str, command: &str, cwd: &Path) -> String {
    json!({
        "workspace_id": ws,
        "process_id": pid,
        "command": command,
        "cwd": posix_path(cwd),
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

async fn post_hook(origin: &str, token: &str, body: &str) -> Result<HttpRes, Box<dyn Error>> {
    let auth = format!("Bearer {token}");
    raw_http(
        "POST",
        &format!("{origin}/api/policy/check"),
        Some(body),
        &[
            ("x-lockbay-client", "cli-hook"),
            ("authorization", auth.as_str()),
        ],
    )
    .await
}

/// 直接走原始 TCP，允许发送无法用合法字符串构造的非 ASCII/非 UTF-8 头字节。
async fn raw_policy_status(
    origin: &str,
    extra_headers: &[u8],
    body: &str,
) -> Result<u16, Box<dyn Error>> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let host_port = origin.strip_prefix("http://").ok_or("bad origin")?;
    let mut stream = tokio::net::TcpStream::connect(host_port).await?;
    let mut request = Vec::new();
    request.extend_from_slice(b"POST /api/policy/check HTTP/1.1\r\n");
    request.extend_from_slice(format!("Host: {host_port}\r\n").as_bytes());
    request.extend_from_slice(b"Content-Type: application/json\r\n");
    request.extend_from_slice(extra_headers);
    request.extend_from_slice(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes());
    request.extend_from_slice(body.as_bytes());
    stream.write_all(&request).await?;
    stream.flush().await?;
    let mut line = String::new();
    let mut reader = BufReader::new(stream);
    reader.read_line(&mut line).await?;
    let code = line
        .split_whitespace()
        .nth(1)
        .ok_or("missing status code")?
        .parse::<u16>()?;
    Ok(code)
}

#[tokio::test]
async fn policy_hook_rejects_cross_domain_tokens_and_bad_headers() -> TestResult {
    let Fixture {
        _tmp,
        daemon: d,
        root,
        repo,
    } = start_with_root().await?;
    let url = format!("{}/api/policy/check", d.origin);
    let hook_body = json!({
        "agent_id": "agent-1",
        "cwd": posix_path(&repo),
        "command": "git status"
    })
    .to_string();
    let kernel_body = kernel_body(&d.ws_id, &root.process_id, "git status", &repo);
    let desktop_auth = format!("Bearer {}", d.token);
    let proc_auth = format!("Bearer {}", root.token);

    // cli-hook 身份域拒收内核进程令牌；agent-kernel 身份域拒收桌面 daemon.token。
    let cross = post_hook(&d.origin, &root.token, &hook_body).await?;
    assert_eq!(cross.status, 401, "{}", cross.text);
    for body in [&kernel_body, &hook_body] {
        let res = raw_http(
            "POST",
            &url,
            Some(body),
            &[
                ("x-lockbay-client", "agent-kernel"),
                ("authorization", desktop_auth.as_str()),
            ],
        )
        .await?;
        assert_eq!(res.status, 403, "{}", res.text);
    }
    // desktop-ui 别名、未知值、缺失、旧头与重复 X-Lockbay-Client 一律拒绝。
    let alias = raw_http(
        "POST",
        &url,
        Some(&kernel_body),
        &[
            ("x-lockbay-client", "desktop-ui"),
            ("authorization", proc_auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(alias.status, 403, "{}", alias.text);
    let unknown = raw_http(
        "POST",
        &url,
        Some(&hook_body),
        &[
            ("x-lockbay-client", "web-ui"),
            ("authorization", desktop_auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(unknown.status, 403, "{}", unknown.text);
    let missing_client = raw_http(
        "POST",
        &url,
        Some(&hook_body),
        &[("authorization", desktop_auth.as_str())],
    )
    .await?;
    assert_eq!(missing_client.status, 400, "{}", missing_client.text);
    let legacy_client = raw_http(
        "POST",
        &url,
        Some(&hook_body),
        &[
            ("x-harness-client", "cli-hook"),
            ("authorization", desktop_auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(legacy_client.status, 400, "{}", legacy_client.text);
    let duplicate_client = raw_http(
        "POST",
        &url,
        Some(&hook_body),
        &[
            ("x-lockbay-client", "cli-hook"),
            ("x-lockbay-client", "cli-hook"),
            ("authorization", desktop_auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(duplicate_client.status, 400, "{}", duplicate_client.text);
    // Authorization 缺失、重复或格式非法一律拒绝。
    let missing_auth = raw_http(
        "POST",
        &url,
        Some(&hook_body),
        &[("x-lockbay-client", "cli-hook")],
    )
    .await?;
    assert_eq!(missing_auth.status, 401, "{}", missing_auth.text);
    let duplicate_auth = raw_http(
        "POST",
        &url,
        Some(&hook_body),
        &[
            ("x-lockbay-client", "cli-hook"),
            ("authorization", desktop_auth.as_str()),
            ("authorization", desktop_auth.as_str()),
        ],
    )
    .await?;
    assert_eq!(duplicate_auth.status, 401, "{}", duplicate_auth.text);
    let bad_scheme = raw_http(
        "POST",
        &url,
        Some(&hook_body),
        &[
            ("x-lockbay-client", "cli-hook"),
            ("authorization", d.token.as_str()),
        ],
    )
    .await?;
    assert_eq!(bad_scheme.status, 401, "{}", bad_scheme.text);
    // 非 ASCII / 非 UTF-8 头值（HTTP obs-text）一律拒绝。
    let invalid_client = raw_policy_status(
        &d.origin,
        b"X-Lockbay-Client: cl\xffi-hook\r\nAuthorization: Bearer stale\r\n",
        &hook_body,
    )
    .await?;
    assert!(
        matches!(invalid_client, 400 | 401 | 403),
        "status={invalid_client}"
    );
    let mut invalid_auth_headers = format!(
        "X-Lockbay-Client: cli-hook\r\nAuthorization: Bearer {}",
        d.token
    )
    .into_bytes();
    invalid_auth_headers.push(0xff);
    invalid_auth_headers.extend_from_slice(b"\r\n");
    let invalid_auth = raw_policy_status(&d.origin, &invalid_auth_headers, &hook_body).await?;
    assert!(matches!(invalid_auth, 400 | 401), "status={invalid_auth}");

    // 旧 cli-hook 桌面令牌 + 旧 DTO 契约保持 200。
    let ok = post_hook(&d.origin, &d.token, &hook_body).await?;
    assert_eq!(ok.status, 200, "{}", ok.text);
    assert_eq!(ok.json()?["allowed"], true);
    d.stop().await
}

#[tokio::test]
async fn kernel_policy_strict_json_and_identity_binding() -> TestResult {
    let Fixture {
        _tmp,
        daemon: d,
        root,
        repo,
    } = start_with_root().await?;
    let ws = d.ws_id.clone();
    let pid = root.process_id.clone();

    // 正常放行与硬阻断裁决。
    let allow = post_kernel(
        &d.origin,
        &root.token,
        &kernel_body(&ws, &pid, "git status", &repo),
    )
    .await?;
    assert_eq!(allow.status, 200, "{}", allow.text);
    let allow_json = allow.json()?;
    assert_eq!(allow_json["decision"], "allow");
    assert_eq!(allow_json["allowed"], true);
    let blocked = post_kernel(
        &d.origin,
        &root.token,
        &kernel_body(&ws, &pid, "shutdown --help", &repo),
    )
    .await?;
    assert_eq!(blocked.status, 200, "{}", blocked.text);
    let blocked_json = blocked.json()?;
    assert_eq!(blocked_json["decision"], "blocked");
    assert_eq!(blocked_json["allowed"], false);

    // 重复 JSON 键（即使值相同）一律 400，绝不静默覆盖后值。
    let ws_s = serde_json::to_string(&ws)?;
    let pid_s = serde_json::to_string(&pid)?;
    let cwd_s = serde_json::to_string(&posix_path(&repo))?;
    let duplicate_key = format!(
        r#"{{"workspace_id":{ws_s},"workspace_id":{ws_s},"process_id":{pid_s},"command":"git status","cwd":{cwd_s}}}"#
    );
    let duplicate_command = format!(
        r#"{{"workspace_id":{ws_s},"process_id":{pid_s},"command":"git status","command":"shutdown --help","cwd":{cwd_s}}}"#
    );
    // 未知字段、缺失字段、非对象、非法 JSON 与重复键。
    let unknown_field = json!({
        "workspace_id": ws,
        "process_id": pid,
        "command": "git status",
        "cwd": posix_path(&repo),
        "extra": true,
    })
    .to_string();
    let missing_field = json!({
        "workspace_id": ws,
        "process_id": pid,
        "command": "git status",
    })
    .to_string();
    for bad in [
        duplicate_key.as_str(),
        duplicate_command.as_str(),
        unknown_field.as_str(),
        missing_field.as_str(),
        "[]",
        "{",
        "",
        r#"{"workspace_id":"a","workspace_id":"b"}"#,
    ] {
        let res = post_kernel(&d.origin, &root.token, bad).await?;
        assert_eq!(res.status, 400, "body={bad} resp={}", res.text);
    }
    // 空值/空白值、null 与超长值一律 400。
    let null_cmd = json!({
        "workspace_id": ws,
        "process_id": pid,
        "command": null,
        "cwd": posix_path(&repo),
    })
    .to_string();
    let blank_cmd = kernel_body(&ws, &pid, "   ", &repo);
    let empty_cwd = json!({
        "workspace_id": ws,
        "process_id": pid,
        "command": "git status",
        "cwd": "",
    })
    .to_string();
    let blank_ws = json!({
        "workspace_id": " ",
        "process_id": pid,
        "command": "git status",
        "cwd": posix_path(&repo),
    })
    .to_string();
    let long_cmd = kernel_body(&ws, &pid, &"a".repeat(64 * 1024 + 1), &repo);
    let mut long_cwd_path = repo.clone();
    long_cwd_path.push("a".repeat(4097));
    let long_cwd = kernel_body(&ws, &pid, "git status", &long_cwd_path);
    let long_ws = "a".repeat(200);
    let long_id = kernel_body(&long_ws, &pid, "git status", &repo);
    for bad in [
        null_cmd.as_str(),
        blank_cmd.as_str(),
        empty_cwd.as_str(),
        blank_ws.as_str(),
        long_cmd.as_str(),
        long_cwd.as_str(),
        long_id.as_str(),
        r#"{"workspace_id":"bad/id","process_id":"proc-1","command":"git status","cwd":"."}"#,
    ] {
        let res = post_kernel(&d.origin, &root.token, bad).await?;
        assert_eq!(res.status, 400, "resp={}", res.text);
    }
    // 跨进程：body.process_id 与令牌 claims.process_id 不一致一律 403。
    let cross_process = kernel_body(&ws, "proc-other", "git status", &repo);
    let res = post_kernel(&d.origin, &root.token, &cross_process).await?;
    assert_eq!(res.status, 403, "{}", res.text);
    // 跨工作区/未打开工作区：body.workspace_id 与令牌 claims 不一致，绝不回退 active_workspace。
    let cross_workspace = kernel_body("ws-unopened", &pid, "git status", &repo);
    let res = post_kernel(&d.origin, &root.token, &cross_workspace).await?;
    assert_eq!(res.status, 403, "{}", res.text);
    let other = kernel_body("ws-other", &pid, "git status", &repo);
    assert_eq!(
        post_kernel(&d.origin, &root.token, &other).await?.status,
        403
    );
    // 无效/伪造进程令牌返回 401。
    let forged = post_kernel(
        &d.origin,
        "lbp_forged_token",
        &kernel_body(&ws, &pid, "git status", &repo),
    )
    .await?;
    assert_eq!(forged.status, 401, "{}", forged.text);
    d.stop().await
}
