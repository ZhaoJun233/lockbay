mod common;

use common::{Daemon, TestResult, init_repo, raw_http, ws_connect};
use serde_json::{Value, json};
use std::{fs, path::Path, process::Stdio, time::Duration};
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};
use tokio_tungstenite::tungstenite::Error as WsError;

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or(Path::new("."))
}

fn ws_status(err: WsError) -> Option<u16> {
    match err {
        WsError::Http(resp) => Some(resp.status().as_u16()),
        _ => None,
    }
}

#[tokio::test]
async fn retired_switch_is_unknown_even_in_dev_mode() -> TestResult {
    let tmp = tempdir()?;
    let data = tmp.path().join("data");
    for dev in [false, true] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_lockbayd"));
        cmd.kill_on_drop(true)
            .args(["--port", "0", "--data-dir"])
            .arg(&data);
        if dev {
            cmd.arg("--allow-dev-origin");
        }
        let result = timeout(
            Duration::from_secs(10),
            cmd.arg("--compat-no-auth").output(),
        )
        .await??;
        assert_eq!(result.status.code(), Some(2));
        assert!(
            String::from_utf8_lossy(&result.stderr)
                .contains("unexpected argument '--compat-no-auth'")
        );
        assert!(!data.exists());
    }
    Ok(())
}

#[tokio::test]
async fn bearer_auth_ws_ticket_single_use_origin_and_cli() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &data).await?;
    let token = d.token.clone();
    assert_eq!(token.len(), 64);

    // Health 返回 lockbay 指纹；伪造 Host 返回 403；CORS 放行开发源并拒绝 null。
    let health = raw_http("GET", &format!("{}/api/health", d.origin), None, &[]).await?;
    assert_eq!(health.status, 200);
    assert_eq!(health.json()?["app"], "lockbay");
    let spoof = raw_http(
        "GET",
        &format!("{}/api/health", d.origin),
        None,
        &[("host", "example.invalid")],
    )
    .await?;
    assert_eq!(spoof.status, 403);
    let cors_ok = raw_http(
        "GET",
        &format!("{}/api/health", d.origin),
        None,
        &[("origin", "http://localhost:5173")],
    )
    .await?;
    assert_eq!(
        cors_ok
            .headers
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("http://localhost:5173")
    );
    let cors_null = raw_http(
        "GET",
        &format!("{}/api/health", d.origin),
        None,
        &[("origin", "null")],
    )
    .await?;
    assert!(
        !cors_null
            .headers
            .contains_key("access-control-allow-origin")
    );

    // 缺 Token 或错 Token 访问受保护端点均返回 401 UNAUTHORIZED。
    let no_tok = raw_http(
        "GET",
        &format!("{}/api/workspaces", d.origin),
        None,
        &[("x-lockbay-client", "desktop-ui")],
    )
    .await?;
    assert_eq!(no_tok.status, 401);
    assert_eq!(no_tok.json()?["code"], "UNAUTHORIZED");
    let bad_tok = raw_http(
        "GET",
        &format!("{}/api/workspaces", d.origin),
        None,
        &[
            ("authorization", "Bearer wrong"),
            ("x-lockbay-client", "desktop-ui"),
        ],
    )
    .await?;
    assert_eq!(bad_tok.status, 401);
    assert_eq!(
        raw_http(
            "POST",
            &format!("{}/api/auth/ws-ticket", d.origin),
            None,
            &[]
        )
        .await?
        .status,
        401
    );

    // 桌面控制面仍兼容旧 Client Header；/api/policy/check 仅接受严格 X-Lockbay-Client 身份域。
    assert_eq!(
        d.req("GET", "/api/workspaces", None, &[]).await?.status,
        200
    );
    assert_eq!(
        d.req(
            "GET",
            "/api/workspaces",
            None,
            &[("x-harness-client", "desktop-ui")]
        )
        .await?
        .status,
        200
    );
    let hook = d
        .req(
            "POST",
            "/api/policy/check",
            Some(json!({"agent_id": "agent-1", "cwd": repo, "command": "git status"})),
            &[("x-lockbay-client", "cli-hook")],
        )
        .await?;
    assert_eq!(hook.status, 200);
    assert_eq!(hook.json()?["allowed"], true);
    let legacy = d
        .req(
            "POST",
            "/api/policy/check",
            Some(json!({"agent_id": "agent-1", "cwd": repo, "command": "git status"})),
            &[("x-harness-client", "cli-hook")],
        )
        .await?;
    assert_eq!(legacy.status, 400);
    let desktop_alias = d
        .req(
            "POST",
            "/api/policy/check",
            Some(json!({"agent_id": "agent-1", "cwd": repo, "command": "git status"})),
            &[("x-lockbay-client", "desktop-ui")],
        )
        .await?;
    assert_eq!(desktop_alias.status, 403);
    let denied = d
        .req(
            "POST",
            "/api/policy/check",
            Some(json!({"agent_id": "agent-1", "cwd": repo, "command": "git status"})),
            &[
                ("x-lockbay-client", "cli-hook"),
                ("authorization", "Bearer invalid"),
            ],
        )
        .await?;
    assert_eq!(denied.status, 401);

    // WS 拒绝 null Origin（403）、缺票据与直接传长效 daemon.token（401）。
    let null_ws = ws_connect(&d.ws_url("/ws/events"), "null").await;
    assert_eq!(ws_status(null_ws.err().ok_or("expected err")?), Some(403));
    for bad in [
        "/ws/events".to_owned(),
        format!("/ws/events?ticket={token}"),
        format!("/ws/terminal/{}/agent-1", d.ws_id),
        format!("/ws/terminal/{}/agent-1?ticket={token}", d.ws_id),
    ] {
        let res = ws_connect(&d.ws_url(&bad), "http://localhost:5173").await;
        assert_eq!(
            ws_status(res.err().ok_or("expected 401")?),
            Some(401),
            "{bad}"
        );
    }

    // 单次票据首次连接成功，二次重放立即被 401 拒绝（events 与 terminal 均校验）。
    let t1 = d.ws_ticket().await?;
    assert_ne!(t1, token);
    let _ev = ws_connect(
        &d.ws_url(&format!("/ws/events?ticket={t1}")),
        "http://localhost:5173",
    )
    .await?;
    let replay = ws_connect(
        &d.ws_url(&format!("/ws/events?ticket={t1}")),
        "http://localhost:5173",
    )
    .await;
    assert_eq!(
        ws_status(replay.err().ok_or("expected replay 401")?),
        Some(401)
    );

    let t2 = d.ws_ticket().await?;
    let removed_path = format!(
        "/ws/workspaces/{}/agents/agent-1/terminal?ticket={t2}",
        d.ws_id
    );
    let removed = ws_connect(&d.ws_url(&removed_path), "http://localhost:5173").await;
    assert_eq!(
        ws_status(removed.err().ok_or("expected retired route")?),
        Some(404)
    );
    let term_path = format!("/ws/terminal/{}/agent-1?ticket={t2}", d.ws_id);
    let _term = ws_connect(&d.ws_url(&term_path), "http://localhost:5173").await?;
    let term_replay = ws_connect(
        &d.ws_url(&format!("/ws/terminal/{}/agent-1?ticket={t2}", d.ws_id)),
        "http://localhost:5173",
    )
    .await;
    assert_eq!(
        ws_status(term_replay.err().ok_or("expected term replay 401")?),
        Some(401)
    );

    // lockbay CLI 自动从 --data-dir 读取 daemon.token 访问 health 与 workspaces。
    for sub in ["health", "workspaces"] {
        let out = Command::new("cargo")
            .args([
                "run",
                "--quiet",
                "--locked",
                "--bin",
                "lockbay",
                "--",
                "--api-url",
                &d.origin,
                "--data-dir",
                &data.to_string_lossy(),
                sub,
            ])
            .current_dir(repo_root())
            .output()
            .await?;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let payload: Value = serde_json::from_slice(&out.stdout)?;
        assert_eq!(payload["active_workspace_id"], d.ws_id);
    }
    d.stop().await
}

#[tokio::test]
async fn daemon_lock_env_overrides_and_schema_parity() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;

    for extra in [
        vec!["--host", "0.0.0.0"],
        vec!["--host", "0.0.0.0", "--allow-dev-origin"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_lockbayd"))
            .args([
                "--port",
                "0",
                "--data-dir",
                &data.to_string_lossy(),
                "--workspace",
                &repo.to_string_lossy(),
            ])
            .args(extra)
            .output()
            .await?;
        assert_eq!(out.status.code(), Some(2));
        assert!(!data.exists());
    }

    // LOCKBAY_* 环境变量注入数据目录/工作区，且 daemon.lock 阻止重复实例覆盖令牌。
    let mut first = Command::new(env!("CARGO_BIN_EXE_lockbayd"))
        .args(["--ephemeral-parent-pid", &std::process::id().to_string()])
        .env("LOCKBAY_DATA_DIR", &data)
        .env("LOCKBAY_WORKSPACE", &repo)
        .env("LOCKBAY_PORT", "0")
        .stderr(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()?;
    let mut line = String::new();
    let stderr = first.stderr.take().ok_or("missing stderr")?;
    timeout(
        Duration::from_secs(30),
        BufReader::new(stderr).read_line(&mut line),
    )
    .await??;
    assert!(
        line.contains("lockbayd listening on http://127.0.0.1:"),
        "{line}"
    );
    let original_token = fs::read_to_string(data.join("daemon.token"))?
        .trim()
        .to_owned();

    let dup = Command::new(env!("CARGO_BIN_EXE_lockbayd"))
        .args(["--ephemeral-parent-pid", &std::process::id().to_string()])
        .env("LOCKBAY_DATA_DIR", &data)
        .env("LOCKBAY_WORKSPACE", &repo)
        .env("LOCKBAY_PORT", "0")
        .output()
        .await?;
    assert!(!dup.status.success());
    assert!(String::from_utf8_lossy(&dup.stderr).contains("daemon.lock"));
    assert_eq!(
        fs::read_to_string(data.join("daemon.token"))?.trim(),
        original_token
    );
    let _ = first.kill().await;

    // 校验 lockbayd --print-schema 导出的 DTO 字段与前端 Zod Schema 完全一致。
    let daemon = std::path::Path::new(env!("CARGO_BIN_EXE_lockbayd"));
    let profile = daemon.parent().ok_or("missing binary directory")?;
    let mut check = Command::new("node");
    check.arg("scripts/check_lockbay_schema.mjs");
    if profile.ends_with("debug") {
        check.env(
            "CARGO_TARGET_DIR",
            profile.parent().ok_or("missing target")?,
        );
    } else {
        check.arg(daemon);
    }
    let schema = check.current_dir(repo_root()).output().await?;
    assert!(
        schema.status.success(),
        "{}{}",
        String::from_utf8_lossy(&schema.stdout),
        String::from_utf8_lossy(&schema.stderr)
    );
    Ok(())
}

#[tokio::test]
async fn restart_rotates_stale_token_before_listening() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    fs::create_dir_all(&data)?;

    // 预置上一轮残留的旧 daemon.token，模拟重启场景。
    let old_token = "a".repeat(64);
    fs::write(data.join("daemon.token"), &old_token)?;

    // 启动新 lockbayd：一旦端口监听就绪，磁盘上的令牌必须已完成轮换为新令牌。
    let d = Daemon::start(&repo, &data).await?;
    let new_token = d.token.clone();
    assert_ne!(new_token, old_token);
    assert_eq!(new_token.len(), 64);
    assert!(new_token.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(
        fs::read_to_string(data.join("daemon.token"))?.trim(),
        new_token
    );

    // 旧令牌请求必须返回 401 UNAUTHORIZED。
    let stale_res = raw_http(
        "GET",
        &format!("{}/api/workspaces", d.origin),
        None,
        &[
            ("authorization", &format!("Bearer {old_token}")),
            ("x-lockbay-client", "desktop-ui"),
        ],
    )
    .await?;
    assert_eq!(stale_res.status, 401);
    assert_eq!(stale_res.json()?["code"], "UNAUTHORIZED");

    // 新令牌请求必须返回 200。
    let fresh_res = d.req("GET", "/api/workspaces", None, &[]).await?;
    assert_eq!(fresh_res.status, 200);

    d.stop().await
}

#[tokio::test]
async fn observability_logs_print_schema_purity_and_fail_fast_env() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;

    // 1. --print-schema 跳过日志初始化：stdout 为纯 JSON，stderr 为空，不创建 logs/。
    let schema = timeout(
        Duration::from_secs(10),
        Command::new(env!("CARGO_BIN_EXE_lockbayd"))
            .args(["--print-schema", "--data-dir"])
            .arg(&data)
            .env("LOCKBAY_LOG_LEVEL", "invalid-ignored-by-print-schema")
            .output(),
    )
    .await??;
    assert!(schema.status.success());
    assert!(schema.stderr.is_empty());
    let parsed: Value = serde_json::from_slice(&schema.stdout)?;
    assert!(parsed.get("health").is_some());
    assert!(!data.join("logs").exists());

    // 2. 非法日志环境变量在启动期 fail-fast 退出。
    for (key, val) in [
        ("RUST_LOG", "lockbay_daemon=notalevel"),
        ("LOCKBAY_LOG_LEVEL", "bogus"),
        ("LOCKBAY_LOG_FORMAT", "yaml"),
        ("LOCKBAY_LOG_RETENTION", "0"),
    ] {
        let out = timeout(
            Duration::from_secs(10),
            Command::new(env!("CARGO_BIN_EXE_lockbayd"))
                .args(["--port", "0", "--workspace"])
                .arg(&repo)
                .arg("--data-dir")
                .arg(&data)
                .env_remove("RUST_LOG")
                .env_remove("LOCKBAY_LOG_LEVEL")
                .env_remove("LOCKBAY_LOG_FORMAT")
                .env_remove("LOCKBAY_LOG_RETENTION")
                .env(key, val)
                .output(),
        )
        .await??;
        assert!(!out.status.success(), "{key}={val} should fail fast");
        assert!(out.stdout.is_empty());
    }

    // 3. 正常启动保留精确 stderr 首行，并在 <data_dir>/logs 下生成按日轮转日志与 crash.log，且不含令牌。
    let d = Daemon::start(&repo, &data).await?;
    let token = d.token.clone();
    let ws = d.req("GET", "/api/workspaces", None, &[]).await?;
    assert_eq!(ws.status, 200);
    d.stop().await?;

    let logs_dir = data.join("logs");
    assert!(logs_dir.is_dir());
    assert!(logs_dir.join("crash.log").is_file());
    let mut found_log = None;
    for entry in fs::read_dir(&logs_dir)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if name.starts_with("lockbayd.") && name.ends_with(".log") {
            found_log = Some(path);
        }
    }
    let log_path = found_log.ok_or("missing lockbayd daily log file")?;
    let content = fs::read_to_string(&log_path)?;
    assert!(content.contains("lockbayd logging initialized"));
    assert!(!content.contains(&token));
    Ok(())
}
