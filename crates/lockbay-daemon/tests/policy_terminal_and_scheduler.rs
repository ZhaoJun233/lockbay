mod common;

use common::{Daemon, TestResult, init_repo, recv_event, ws_connect};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tempfile::tempdir;
use tokio::{io::AsyncWriteExt, net::TcpStream, time::timeout};
use tokio_tungstenite::tungstenite::Message;

async fn wait_pending(d: &Daemon, base: &str) -> Result<Value, Box<dyn std::error::Error>> {
    timeout(Duration::from_secs(10), async {
        loop {
            let res = d
                .req("GET", &format!("{base}/approvals"), None, &[])
                .await?;
            let list = res.json()?;
            if let Some(first) = list.as_array().and_then(|a| a.first()) {
                return Ok(first.clone());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?
}

async fn wait_drained(d: &Daemon, base: &str) -> TestResult {
    timeout(Duration::from_secs(10), async {
        loop {
            let res = d
                .req("GET", &format!("{base}/approvals"), None, &[])
                .await?;
            if res.json()?.as_array().is_some_and(Vec::is_empty) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?
}

#[tokio::test]
async fn policy_hook_decision_and_disconnect_revocation() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &tmp.path().join("data")).await?;
    let base = format!("/api/workspaces/{}", d.ws_id);
    let token = &d.token;

    // Hook 头不可访问桌面控制接口，未知工作区/槽位返回 403，SAFE/BLOCKED 即时判定。
    assert_eq!(
        d.req(
            "POST",
            &format!("{base}/agents/agent-1/kill"),
            None,
            &[("x-lockbay-client", "cli-hook")]
        )
        .await?
        .status,
        403
    );
    // 退掉 desktop-ui 别名后，旧桌面头访问 hook 一律 403。
    assert_eq!(
        d.req(
            "POST",
            "/api/policy/check",
            Some(json!({"agent_id": "agent-1", "cwd": repo, "command": "git status"})),
            &[("x-lockbay-client", "desktop-ui")]
        )
        .await?
        .status,
        403
    );
    let safe = d
        .req(
            "POST",
            "/api/policy/check",
            Some(json!({"agent_id": "agent-1", "cwd": repo, "command": "git status"})),
            &[("x-lockbay-client", "cli-hook")],
        )
        .await?;
    assert_eq!(safe.status, 200);
    assert_eq!(safe.json()?["risk_level"], "SAFE");
    let blocked = d
        .req(
            "POST",
            "/api/policy/check",
            Some(json!({"agent_id": "agent-1", "cwd": repo, "command": "shutdown --help"})),
            &[("x-lockbay-client", "cli-hook")],
        )
        .await?;
    assert_eq!(blocked.status, 200);
    assert_eq!(blocked.json()?["risk_level"], "BLOCKED");

    // 客户端在长轮询审批期间断连后，挂起审批自动撤销并返回 404。
    let host_port = d.origin.strip_prefix("http://").ok_or("bad origin")?;
    let payload = json!({
        "workspace_id": d.ws_id,
        "agent_id": "agent-1",
        "cwd": repo,
        "command": "git -c color.ui=false status"
    })
    .to_string();
    let req_bytes = format!(
        "POST /api/policy/check HTTP/1.1\r\nHost: {host_port}\r\nAuthorization: Bearer {token}\r\nX-Lockbay-Client: cli-hook\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
        payload.len()
    );
    let mut stream = TcpStream::connect(host_port).await?;
    stream.write_all(req_bytes.as_bytes()).await?;
    stream.flush().await?;
    let pending = wait_pending(&d, &base).await?;
    let req_id = pending["request_id"]
        .as_str()
        .ok_or("missing request_id")?
        .to_owned();
    drop(stream);
    wait_drained(&d, &base).await?;
    assert_eq!(
        d.req(
            "POST",
            &format!("{base}/approvals/{req_id}"),
            Some(json!({"approved": true})),
            &[]
        )
        .await?
        .status,
        404
    );
    d.stop().await
}

#[tokio::test]
async fn manual_approval_terminal_pty_and_orchestrator_guards() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &tmp.path().join("data")).await?;
    let base = format!("/api/workspaces/{}", d.ws_id);
    let ev_ticket = d.ws_ticket().await?;
    let mut events = ws_connect(
        &d.ws_url(&format!("/ws/events?ticket={ev_ticket}")),
        "http://localhost:5173",
    )
    .await?;

    // 手动 Agent 高风险命令挂起等待审批，批准后广播 approval_resolved。
    let start = d
        .req(
            "POST",
            &format!("{base}/agents/agent-1/start"),
            Some(json!({
                "preset_id": "custom",
                "custom_cmd": "git -c color.ui=false status --short",
                "use_worktree": false
            })),
            &[],
        )
        .await?;
    assert_eq!(start.status, 200);
    assert_eq!(start.json()?["status"], "WAITING_APPROVAL");
    let asked = recv_event(&mut events, "approval_required").await?;
    let rid = asked["payload"]["request_id"]
        .as_str()
        .ok_or("missing rid")?
        .to_owned();
    assert_eq!(
        d.req(
            "POST",
            &format!("{base}/approvals/{rid}"),
            Some(json!({"approved": false})),
            &[]
        )
        .await?
        .status,
        200
    );
    let resolved = recv_event(&mut events, "approval_resolved").await?;
    assert_eq!(resolved["payload"]["approved"], false);
    assert_eq!(
        d.req(
            "POST",
            &format!("{base}/agents/agent-1/start"),
            Some(json!({"verify_cmd": "shutdown --help"})),
            &[]
        )
        .await?
        .status,
        403
    );

    // 启动 shell PTY，等待进程就绪后验证终端 WS 输入/回显、运行态禁删工作区与 kill 回收。
    let shell = d
        .req(
            "POST",
            &format!("{base}/agents/agent-1/start"),
            Some(json!({"use_worktree": false})),
            &[],
        )
        .await?;
    assert_eq!(shell.status, 200);
    timeout(Duration::from_secs(10), async {
        loop {
            let agents = d
                .req("GET", &format!("{base}/agents"), None, &[])
                .await?
                .json()?;
            let ready = agents["agents"].as_array().is_some_and(|list| {
                list.iter().any(|s| {
                    s["agent_id"] == "agent-1" && s["status"] == "RUNNING" && !s["pid"].is_null()
                })
            });
            if ready {
                return Ok::<(), Box<dyn std::error::Error>>(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await??;
    assert_eq!(d.req("DELETE", &base, None, &[]).await?.status, 409);
    let term_ticket = d.ws_ticket().await?;
    let mut term = ws_connect(
        &d.ws_url(&format!(
            "/ws/terminal/{}/agent-1?ticket={term_ticket}",
            d.ws_id
        )),
        "http://localhost:5173",
    )
    .await?;
    term.send(Message::Text(
        json!({"type": "resize", "cols": 90, "rows": 28})
            .to_string()
            .into(),
    ))
    .await?;
    term.send(Message::Text(
        json!({"type": "input", "data": "echo LOCKBAY_PTY_OK\r"})
            .to_string()
            .into(),
    ))
    .await?;
    let saw_echo = timeout(Duration::from_secs(20), async {
        let mut buf = String::new();
        while let Some(item) = term.next().await {
            if let Message::Text(chunk) = item? {
                buf.push_str(chunk.as_str());
                if buf.contains("LOCKBAY_PTY_OK") {
                    return Ok::<bool, Box<dyn std::error::Error>>(true);
                }
            }
        }
        Ok(false)
    })
    .await??;
    assert!(saw_echo);
    assert_eq!(
        d.req("POST", &format!("{base}/agents/agent-1/kill"), None, &[])
            .await?
            .json()?["killed"],
        true
    );

    // 编排器参数校验（400）、并发启动互斥（200/409）、活跃期阻断工作区关闭与手动启动（409）。
    assert_eq!(
        d.req(
            "POST",
            &format!("{base}/orchestrator/start"),
            Some(json!({"preset_id": "shell"})),
            &[]
        )
        .await?
        .status,
        400
    );
    let start_url = format!("{base}/orchestrator/start");
    let (s1, s2) = tokio::join!(
        d.req("POST", &start_url, None, &[]),
        d.req("POST", &start_url, None, &[]),
    );
    let mut codes = [s1?.status, s2?.status];
    codes.sort_unstable();
    assert_eq!(codes, [200, 409]);
    assert_eq!(d.req("DELETE", &base, None, &[]).await?.status, 409);
    assert_eq!(
        d.req(
            "POST",
            &format!("{base}/agents/agent-3/start"),
            Some(json!({"use_worktree": false})),
            &[]
        )
        .await?
        .status,
        409
    );
    let stopped = d
        .req("POST", &format!("{base}/orchestrator/stop"), None, &[])
        .await?;
    assert_eq!(stopped.status, 200);
    assert_eq!(stopped.json()?["active_agent_ids"], json!([]));
    d.stop().await
}
