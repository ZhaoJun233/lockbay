mod common;

use common::{
    Daemon, TestResult, connect_control, control_snapshot, init_repo, python_bin, sqlite_exec,
    sqlite_rows, trusted_scripts_env, workspace_db, ws_connect,
};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::tempdir;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

const ORIGIN: &str = "http://127.0.0.1:5173";
const AGENT_OS_KINDS: [&str; 5] = [
    "goal_updated",
    "process_updated",
    "process_reaped",
    "process_ask_required",
    "review_completed",
];

fn posix_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn write_script(dir: &Path, name: &str, body: &str) -> Result<PathBuf, Box<dyn Error>> {
    let path = dir.join(name);
    fs::write(&path, body)?;
    Ok(path)
}

fn idle_script_body() -> &'static str {
    "import sys\nfor _ in sys.stdin:\n    pass\n"
}

fn esc(value: &str) -> String {
    value.replace('\'', "''")
}

fn ws_status(err: WsError) -> Option<u16> {
    match err {
        WsError::Http(resp) => Some(resp.status().as_u16()),
        _ => None,
    }
}

async fn recv_json(ws: &mut common::WsStream) -> Result<Option<Value>, Box<dyn Error>> {
    loop {
        let frame = match timeout(Duration::from_secs(10), ws.next()).await {
            Err(_) => return Err("control frame timeout".into()),
            Ok(None) => return Ok(None),
            Ok(Some(item)) => item?,
        };
        match frame {
            Message::Text(text) => return Ok(Some(serde_json::from_str(text.as_str())?)),
            Message::Close(_) => return Ok(None),
            Message::Binary(_) => return Err("unexpected binary control frame".into()),
            _ => continue,
        }
    }
}

async fn recv_control_event(
    ws: &mut common::WsStream,
    kind: &str,
) -> Result<Value, Box<dyn Error>> {
    loop {
        let Some(val) = recv_json(ws).await? else {
            return Err(format!("control stream closed before `{kind}`").into());
        };
        if val["type"].as_str() == Some("resync_required") {
            return Err(format!("unexpected resync_required: {val}").into());
        }
        if val["type"].as_str() == Some("event") && val["kind"].as_str() == Some(kind) {
            return Ok(val);
        }
    }
}

async fn recv_any_event(ws: &mut common::WsStream) -> Result<Value, Box<dyn Error>> {
    loop {
        let Some(val) = recv_json(ws).await? else {
            return Err("control stream closed before event".into());
        };
        if val["type"].as_str() == Some("resync_required") {
            return Err(format!("unexpected resync_required: {val}").into());
        }
        if val["type"].as_str() == Some("event") {
            return Ok(val);
        }
    }
}

async fn assert_no_frame(ws: &mut common::WsStream, wait: Duration) -> TestResult {
    if let Ok(item) = timeout(wait, ws.next()).await {
        return Err(format!("unexpected frame: {item:?}").into());
    }
    Ok(())
}

async fn assert_resync(
    ws: &mut common::WsStream,
    reason: &str,
    ws_id: &str,
    epoch: &str,
    pruned: i64,
    high: i64,
) -> TestResult {
    let frame = recv_json(ws).await?.ok_or("closed before resync")?;
    assert_eq!(frame["type"], "resync_required", "{frame}");
    assert_eq!(frame["reason"], reason, "{frame}");
    assert_eq!(frame["workspace_id"], ws_id, "{frame}");
    assert_eq!(frame["epoch"], epoch, "{frame}");
    assert_eq!(frame["pruned_through"], pruned.to_string(), "{frame}");
    assert_eq!(frame["high_seq"], high.to_string(), "{frame}");
    // resync 后暂停增量并关闭连接：绝不允许再出现 event 帧。
    timeout(Duration::from_secs(3), async {
        while let Some(item) = ws.next().await {
            match item? {
                Message::Text(text) => {
                    let val: Value = serde_json::from_str(text.as_str())?;
                    assert_ne!(
                        val["type"].as_str(),
                        Some("event"),
                        "event after resync: {val}"
                    );
                }
                Message::Close(_) => return Ok::<(), Box<dyn Error>>(()),
                _ => {}
            }
        }
        Ok(())
    })
    .await??;
    Ok(())
}

async fn create_goal(
    daemon: &Daemon,
    ws_id: &str,
    title: &str,
    custom_cmd: &str,
) -> Result<Value, Box<dyn Error>> {
    let res = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals"),
            Some(json!({
                "title": title,
                "prompt": "start",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    if res.status != 201 {
        return Err(format!("create goal failed: {} {}", res.status, res.text).into());
    }
    res.json()
}

async fn set_permission(
    daemon: &Daemon,
    ws_id: &str,
    goal_id: &str,
    mode: &str,
) -> Result<Value, Box<dyn Error>> {
    let res = daemon
        .req(
            "PATCH",
            &format!("/api/workspaces/{ws_id}/goals/{goal_id}/permission"),
            Some(json!({ "permission_mode": mode })),
            &[],
        )
        .await?;
    if res.status != 200 {
        return Err(format!("permission update failed: {} {}", res.status, res.text).into());
    }
    res.json()
}

#[derive(Debug, Clone)]
struct HeadState {
    epoch: String,
    high_seq: i64,
    pruned_through: i64,
}

fn read_head(repo: &Path, ws_id: &str) -> Result<HeadState, Box<dyn Error>> {
    let sql = format!(
        "SELECT epoch, high_seq, pruned_through FROM workspace_event_heads WHERE workspace_id='{}'",
        esc(ws_id)
    );
    let mut last = String::new();
    for _ in 0..20 {
        match sqlite_rows(&workspace_db(repo), &sql) {
            Ok(rows) => {
                let row = rows.first().ok_or("missing workspace event head")?;
                return Ok(HeadState {
                    epoch: row["epoch"].as_str().ok_or("epoch")?.to_owned(),
                    high_seq: row["high_seq"].as_i64().ok_or("high_seq")?,
                    pruned_through: row["pruned_through"].as_i64().ok_or("pruned")?,
                });
            }
            Err(err) => {
                last = err.to_string();
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
    Err(format!("head query failed: {last}").into())
}

fn exec_sql_repo(repo: &Path, script: &str) -> TestResult {
    let mut last = String::new();
    for _ in 0..20 {
        match sqlite_exec(&workspace_db(repo), script) {
            Ok(()) => return Ok(()),
            Err(err) => {
                last = err.to_string();
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
    Err(format!("sqlite exec failed: {last}").into())
}

fn map_by_id(items: &[Value], key: &str) -> Result<BTreeMap<String, Value>, Box<dyn Error>> {
    let mut out = BTreeMap::new();
    for item in items {
        let id = item[key].as_str().ok_or("missing entity id")?;
        if out.insert(id.to_owned(), item.clone()).is_some() {
            return Err(format!("duplicate {key}: {id}").into());
        }
    }
    Ok(out)
}

/// 快照内部一致性：以 `watermark` 为界重放不可变事件流，逐实体验证快照完全等于该点状态。
fn assert_snapshot_consistent(
    repo: &Path,
    ws_id: &str,
    snap: &Value,
) -> Result<(), Box<dyn Error>> {
    assert_eq!(snap["workspace_id"], ws_id);
    let epoch = snap["epoch"].as_str().ok_or("missing epoch")?;
    assert!(
        !epoch.is_empty(),
        "epoch must be non-empty once events exist"
    );
    let watermark: i64 = snap["watermark"].as_str().ok_or("watermark")?.parse()?;
    let pruned: i64 = snap["pruned_through"].as_str().ok_or("pruned")?.parse()?;
    assert!(watermark >= 0 && pruned >= 0 && pruned <= watermark);
    let sql = format!(
        "SELECT seq, kind, payload_json FROM workspace_events WHERE workspace_id='{}' AND seq <= {watermark} ORDER BY seq ASC",
        esc(ws_id)
    );
    let rows = sqlite_rows(&workspace_db(repo), &sql)?;
    assert_eq!(
        rows.len() as i64,
        watermark,
        "events 1..={watermark} must be contiguous"
    );
    let (mut goals, mut processes, mut asks, mut verdicts) = (
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
    );
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["seq"].as_i64(), Some(index as i64 + 1));
        let payload: Value = serde_json::from_str(row["payload_json"].as_str().ok_or("payload")?)?;
        match row["kind"].as_str().ok_or("kind")? {
            "goal_updated" => {
                goals.insert(
                    payload["goal_id"].as_str().ok_or("goal_id")?.to_owned(),
                    payload,
                );
            }
            "process_updated" | "process_reaped" => {
                processes.insert(
                    payload["process_id"]
                        .as_str()
                        .ok_or("process_id")?
                        .to_owned(),
                    payload,
                );
            }
            "process_ask_required" => {
                asks.insert(
                    payload["ask_id"].as_str().ok_or("ask_id")?.to_owned(),
                    payload,
                );
            }
            "review_completed" => {
                verdicts.insert(
                    payload["verdict_id"]
                        .as_str()
                        .ok_or("verdict_id")?
                        .to_owned(),
                    payload,
                );
            }
            other => return Err(format!("unexpected event kind {other}").into()),
        }
    }
    let snap_processes = map_by_id(
        snap["processes"].as_array().ok_or("processes")?,
        "process_id",
    )?;
    assert_eq!(
        snap_processes, processes,
        "processes drift against event stream"
    );
    let open_asks: BTreeMap<String, Value> = asks
        .into_iter()
        .filter(|(_, view)| view["status"] == "OPEN")
        .collect();
    let snap_asks = map_by_id(snap["open_asks"].as_array().ok_or("open_asks")?, "ask_id")?;
    assert_eq!(snap_asks, open_asks, "open_asks drift against event stream");
    let snap_verdicts = map_by_id(snap["verdicts"].as_array().ok_or("verdicts")?, "verdict_id")?;
    assert_eq!(
        snap_verdicts, verdicts,
        "verdicts drift against event stream"
    );
    let snap_goals = map_by_id(snap["goals"].as_array().ok_or("goals")?, "goal_id")?;
    assert_eq!(snap_goals.len(), goals.len(), "goal count drift");
    for (goal_id, expected) in &goals {
        let actual = snap_goals.get(goal_id).ok_or("missing goal in snapshot")?;
        let goal_terminal = matches!(
            actual["state"].as_str(),
            Some("COMPLETED" | "FAILED" | "CANCELLED")
        );
        let derived_root = if goal_terminal {
            None
        } else {
            snap_processes.values().find_map(|process| {
                let live = matches!(
                    process["state"].as_str(),
                    Some("STARTING" | "RUNNING" | "PAUSED" | "WAITING_APPROVAL" | "WAITING_INPUT")
                );
                let matches = live
                    && process["kind"] == "root"
                    && process["goal_id"].as_str() == Some(goal_id.as_str())
                    && process["generation"] == actual["generation"];
                if matches {
                    process["process_id"].as_str().map(str::to_owned)
                } else {
                    None
                }
            })
        };
        assert_eq!(
            actual["root_process_id"].as_str().map(str::to_owned),
            derived_root,
            "root_process_id is not the live current-generation root for {goal_id}"
        );
        assert_eq!(
            actual, expected,
            "goal {goal_id} drift against event stream"
        );
    }
    Ok(())
}

async fn assert_no_legacy_agent_frames(ws: &mut common::WsStream) -> TestResult {
    let drained = timeout(Duration::from_millis(600), async {
        while let Some(item) = ws.next().await {
            if let Message::Text(text) = item? {
                let val: Value = serde_json::from_str(text.as_str())?;
                let kind = val["type"].as_str().unwrap_or_default();
                assert!(
                    !AGENT_OS_KINDS.contains(&kind),
                    "legacy channel leaked {kind}"
                );
            }
        }
        Ok::<(), Box<dyn Error>>(())
    })
    .await;
    match drained {
        Err(_) => Ok(()),
        Ok(result) => result,
    }
}

fn ws_frames_to_events(frames: &[Value], ws_id: &str, epoch: &str) -> TestResult {
    for (expected, frame) in (1_i64..).zip(frames.iter()) {
        assert_eq!(frame["type"], "event", "{frame}");
        assert_eq!(frame["workspace_id"], ws_id, "{frame}");
        assert_eq!(frame["epoch"], epoch, "{frame}");
        let seq: i64 = frame["seq"].as_str().ok_or("seq")?.parse()?;
        assert_eq!(seq, expected, "non-contiguous control seq");
    }
    Ok(())
}

#[tokio::test]
async fn dual_workspace_isolation_and_no_legacy_agent_events() -> TestResult {
    let tmp = tempdir()?;
    let repo1 = tmp.path().join("repo1");
    let repo2 = tmp.path().join("repo2");
    let data = tmp.path().join("data");
    init_repo(&repo1)?;
    init_repo(&repo2)?;
    let script = write_script(tmp.path(), "idle.py", idle_script_body())?;
    let cmd = format!("{} -u \"{}\"", python_bin()?, posix_path(&script));
    let trusted = trusted_scripts_env(&[&script]);
    let daemon = Daemon::start_with_env(
        &repo1,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let ws1 = daemon.ws_id.clone();
    let open = daemon
        .req(
            "POST",
            "/api/workspaces",
            Some(json!({ "repo_root": repo2.to_string_lossy() })),
            &[],
        )
        .await?;
    assert_eq!(open.status, 200, "{}", open.text);
    let snap = open.json()?;
    let ws2 = snap["workspaces"]
        .as_array()
        .ok_or("workspaces")?
        .iter()
        .filter_map(|item| item["workspace_id"].as_str())
        .find(|id| *id != ws1)
        .ok_or("missing second workspace id")?
        .to_owned();

    let legacy_ticket = daemon.ws_ticket().await?;
    let mut legacy = ws_connect(
        &daemon.ws_url(&format!("/ws/events?ticket={legacy_ticket}")),
        ORIGIN,
    )
    .await?;

    let goal1 = create_goal(&daemon, &ws1, "WS1", &cmd).await?;
    let goal2 = create_goal(&daemon, &ws2, "WS2", &cmd).await?;
    let gid1 = goal1["goal_id"].as_str().ok_or("gid1")?.to_owned();
    let gid2 = goal2["goal_id"].as_str().ok_or("gid2")?.to_owned();
    let snap1 = control_snapshot(&daemon, &ws1).await?;
    let snap2 = control_snapshot(&daemon, &ws2).await?;
    let epoch1 = snap1["epoch"].as_str().ok_or("epoch1")?.to_owned();
    let epoch2 = snap2["epoch"].as_str().ok_or("epoch2")?.to_owned();
    let h1: i64 = snap1["watermark"].as_str().ok_or("w1")?.parse()?;
    let h2: i64 = snap2["watermark"].as_str().ok_or("w2")?.parse()?;
    assert!(h1 >= 1 && h2 >= 1);

    let mut ctl1 = connect_control(&daemon, &ws1, &epoch1, "0").await?;
    let mut ctl2 = connect_control(&daemon, &ws2, &epoch2, "0").await?;
    let mut frames1 = Vec::new();
    for _ in 0..h1 {
        frames1.push(recv_any_event(&mut ctl1).await?);
    }
    let mut frames2 = Vec::new();
    for _ in 0..h2 {
        frames2.push(recv_any_event(&mut ctl2).await?);
    }
    ws_frames_to_events(&frames1, &ws1, &epoch1)?;
    ws_frames_to_events(&frames2, &ws2, &epoch2)?;

    set_permission(&daemon, &ws1, &gid1, "auto").await?;
    let next1 = recv_control_event(&mut ctl1, "goal_updated").await?;
    assert_eq!(next1["seq"], (h1 + 1).to_string());
    assert_eq!(next1["payload"]["goal_id"], gid1);
    assert_no_frame(&mut ctl2, Duration::from_millis(400)).await?;

    set_permission(&daemon, &ws2, &gid2, "auto").await?;
    let next2 = recv_control_event(&mut ctl2, "goal_updated").await?;
    assert_eq!(next2["seq"], (h2 + 1).to_string());
    assert_eq!(next2["payload"]["goal_id"], gid2);
    assert_no_frame(&mut ctl1, Duration::from_millis(400)).await?;

    assert_no_legacy_agent_frames(&mut legacy).await?;
    daemon.stop().await
}

#[tokio::test]
async fn snapshot_consistency_and_cursor_resume_under_concurrent_writes() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(tmp.path(), "idle.py", idle_script_body())?;
    let cmd = format!("{} -u \"{}\"", python_bin()?, posix_path(&script));
    let trusted = trusted_scripts_env(&[&script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let ws_id = daemon.ws_id.clone();
    let goal = create_goal(&daemon, &ws_id, "Concurrent", &cmd).await?;
    let gid = goal["goal_id"].as_str().ok_or("gid")?.to_owned();

    let writer = async {
        for _ in 0..30 {
            set_permission(&daemon, &ws_id, &gid, "auto").await?;
            tokio::task::yield_now().await;
        }
        Ok::<(), Box<dyn Error>>(())
    };
    let reader = async {
        for _ in 0..12 {
            let snap = control_snapshot(&daemon, &ws_id).await?;
            assert_snapshot_consistent(&repo, &ws_id, &snap)?;
            tokio::task::yield_now().await;
        }
        Ok::<usize, Box<dyn Error>>(12)
    };
    let (writer_result, reader_result) = tokio::join!(writer, reader);
    writer_result?;
    assert_eq!(reader_result?, 12);

    let snap = control_snapshot(&daemon, &ws_id).await?;
    assert_snapshot_consistent(&repo, &ws_id, &snap)?;
    let epoch = snap["epoch"].as_str().ok_or("epoch")?.to_owned();
    let watermark: i64 = snap["watermark"].as_str().ok_or("watermark")?.parse()?;
    let mut ws = connect_control(&daemon, &ws_id, &epoch, &watermark.to_string()).await?;
    for _ in 0..4 {
        set_permission(&daemon, &ws_id, &gid, "auto").await?;
    }
    let head = read_head(&repo, &ws_id)?;
    assert!(head.high_seq > watermark);
    let mut seqs = Vec::new();
    while *seqs.last().unwrap_or(&watermark) < head.high_seq {
        let frame = recv_any_event(&mut ws).await?;
        assert_eq!(frame["workspace_id"], ws_id);
        assert_eq!(frame["epoch"], epoch);
        let seq: i64 = frame["seq"].as_str().ok_or("seq")?.parse()?;
        seqs.push(seq);
    }
    let expected: Vec<i64> = (watermark + 1..=head.high_seq).collect();
    assert_eq!(
        seqs, expected,
        "resumed stream must be contiguous without dup/gap"
    );
    daemon.stop().await
}

#[tokio::test]
async fn watchdog_delivers_event_written_directly_to_db() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(tmp.path(), "idle.py", idle_script_body())?;
    let cmd = format!("{} -u \"{}\"", python_bin()?, posix_path(&script));
    let trusted = trusted_scripts_env(&[&script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[
            ("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str()),
            ("LOCKBAY_EVENT_WATCHDOG_MS", "50"),
        ],
    )
    .await?;
    let ws_id = daemon.ws_id.clone();
    let _goal = create_goal(&daemon, &ws_id, "Watchdog", &cmd).await?;
    let snap = control_snapshot(&daemon, &ws_id).await?;
    let epoch = snap["epoch"].as_str().ok_or("epoch")?.to_owned();
    let high: i64 = snap["watermark"].as_str().ok_or("watermark")?.parse()?;
    let mut ws = connect_control(&daemon, &ws_id, &epoch, &high.to_string()).await?;
    let head = read_head(&repo, &ws_id)?;
    assert_eq!((head.epoch.as_str(), head.high_seq), (epoch.as_str(), high));

    let next_seq = high + 1;
    let payload = format!(
        r#"{{"workspace_id":"{ws_id}","goal_id":"goal-watchdog","marker":"watchdog-direct"}}"#
    );
    let script = format!(
        "INSERT INTO workspace_events(workspace_id,seq,kind,payload_version,payload_json,created_at_ms) VALUES('{ws}',{seq},'goal_updated',1,'{payload}',0); UPDATE workspace_event_heads SET high_seq={seq} WHERE workspace_id='{ws}';",
        ws = esc(&ws_id),
        seq = next_seq,
        payload = esc(&payload)
    );
    exec_sql_repo(&repo, &script)?;
    let frame = timeout(
        Duration::from_secs(5),
        recv_control_event(&mut ws, "goal_updated"),
    )
    .await??;
    assert_eq!(frame["seq"], next_seq.to_string());
    assert_eq!(frame["epoch"], epoch);
    assert_eq!(frame["payload"]["marker"], "watchdog-direct");
    daemon.stop().await
}

async fn expect_ws_error(daemon: &Daemon, path: &str, status: u16) -> TestResult {
    let err = ws_connect(&daemon.ws_url(path), ORIGIN)
        .await
        .err()
        .ok_or("expected handshake failure")?;
    assert_eq!(ws_status(err), Some(status), "{path}");
    Ok(())
}

#[tokio::test]
async fn prune_boundaries_and_resync_reason_matrix() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(tmp.path(), "idle.py", idle_script_body())?;
    let cmd = format!("{} -u \"{}\"", python_bin()?, posix_path(&script));
    let trusted = trusted_scripts_env(&[&script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let ws_id = daemon.ws_id.clone();
    let _goal = create_goal(&daemon, &ws_id, "Boundaries", &cmd).await?;
    let snap = control_snapshot(&daemon, &ws_id).await?;
    let epoch = snap["epoch"].as_str().ok_or("epoch")?.to_owned();
    let high: i64 = snap["watermark"].as_str().ok_or("watermark")?.parse()?;
    assert!(high >= 3, "expected goal + root events, got {high}");

    // missing_cursor：缺失/空参统一通过 read_workspace_events_page 返回显式 resync。
    for query in [
        format!("/ws/events/{ws_id}?ticket={{}}"),
        format!("/ws/events/{ws_id}?ticket={{}}&epoch={epoch}"),
        format!("/ws/events/{ws_id}?ticket={{}}&epoch={epoch}&after_seq="),
    ] {
        let ticket = daemon.ws_ticket().await?;
        let path = query.replacen("{}", &ticket, 1);
        let mut ws = ws_connect(&daemon.ws_url(&path), ORIGIN).await?;
        assert_resync(&mut ws, "missing_cursor", &ws_id, &epoch, 0, high).await?;
    }
    // 非法 after_seq：握手阶段显式 400 拒绝。
    for bad in ["abc", "-1", "999999999999999999999999999"] {
        let ticket = daemon.ws_ticket().await?;
        let path = format!("/ws/events/{ws_id}?ticket={ticket}&epoch={epoch}&after_seq={bad}");
        expect_ws_error(&daemon, &path, 400).await?;
    }

    // N = P 合法：剪到 P=1 后从 2 开始回放。
    let p = 1_i64;
    exec_sql_repo(
        &repo,
        &format!(
            "UPDATE workspace_event_heads SET pruned_through={p} WHERE workspace_id='{ws}'; DELETE FROM workspace_events WHERE workspace_id='{ws}' AND seq <= {p};",
            ws = esc(&ws_id)
        ),
    )?;
    let mut ws = connect_control(&daemon, &ws_id, &epoch, &p.to_string()).await?;
    for expected_seq in (p + 1)..=high {
        let frame = recv_any_event(&mut ws).await?;
        assert_eq!(frame["seq"], expected_seq.to_string());
        assert_eq!(frame["epoch"], epoch);
    }
    drop(ws);

    // N = P - 1 -> pruned。
    let ticket = daemon.ws_ticket().await?;
    let path = format!("/ws/events/{ws_id}?ticket={ticket}&epoch={epoch}&after_seq=0");
    let mut ws = ws_connect(&daemon.ws_url(&path), ORIGIN).await?;
    assert_resync(&mut ws, "pruned", &ws_id, &epoch, p, high).await?;

    // N = H 合法空页；N > H -> ahead_of_head。
    let mut ws = connect_control(&daemon, &ws_id, &epoch, &high.to_string()).await?;
    assert_no_frame(&mut ws, Duration::from_millis(400)).await?;
    drop(ws);
    let ticket = daemon.ws_ticket().await?;
    let path = format!(
        "/ws/events/{ws_id}?ticket={ticket}&epoch={epoch}&after_seq={}",
        high + 1
    );
    let mut ws = ws_connect(&daemon.ws_url(&path), ORIGIN).await?;
    assert_resync(&mut ws, "ahead_of_head", &ws_id, &epoch, p, high).await?;

    // 人为删中间行 -> gap_detected。
    exec_sql_repo(
        &repo,
        &format!(
            "DELETE FROM workspace_events WHERE workspace_id='{ws}' AND seq={high};",
            ws = esc(&ws_id)
        ),
    )?;
    let ticket = daemon.ws_ticket().await?;
    let path = format!("/ws/events/{ws_id}?ticket={ticket}&epoch={epoch}&after_seq={p}");
    let mut ws = ws_connect(&daemon.ws_url(&path), ORIGIN).await?;
    assert_resync(&mut ws, "gap_detected", &ws_id, &epoch, p, high).await?;

    // epoch 不匹配 -> epoch_mismatch。
    let ticket = daemon.ws_ticket().await?;
    let path = format!("/ws/events/{ws_id}?ticket={ticket}&epoch=stale-epoch&after_seq={p}");
    let mut ws = ws_connect(&daemon.ws_url(&path), ORIGIN).await?;
    assert_resync(&mut ws, "epoch_mismatch", &ws_id, &epoch, p, high).await?;

    // 全剪后 pruned_through == high_seq：旧游标仍触发 pruned，N = H 合法空页。
    exec_sql_repo(
        &repo,
        &format!(
            "UPDATE workspace_event_heads SET pruned_through={high} WHERE workspace_id='{ws}'; DELETE FROM workspace_events WHERE workspace_id='{ws}';",
            ws = esc(&ws_id)
        ),
    )?;
    let ticket = daemon.ws_ticket().await?;
    let path = format!("/ws/events/{ws_id}?ticket={ticket}&epoch={epoch}&after_seq={p}");
    let mut ws = ws_connect(&daemon.ws_url(&path), ORIGIN).await?;
    assert_resync(&mut ws, "pruned", &ws_id, &epoch, high, high).await?;
    let mut ws = connect_control(&daemon, &ws_id, &epoch, &high.to_string()).await?;
    assert_no_frame(&mut ws, Duration::from_millis(400)).await?;
    drop(ws);

    // DB 重建签发新 epoch：旧 epoch 触发 epoch_mismatch。
    let new_epoch = "11111111-2222-4333-8444-555555555555";
    exec_sql_repo(
        &repo,
        &format!(
            "UPDATE workspace_event_heads SET epoch='{new_epoch}', high_seq=0, pruned_through=0 WHERE workspace_id='{ws}'; DELETE FROM workspace_events WHERE workspace_id='{ws}';",
            ws = esc(&ws_id)
        ),
    )?;
    let ticket = daemon.ws_ticket().await?;
    let path = format!("/ws/events/{ws_id}?ticket={ticket}&epoch={epoch}&after_seq=0");
    let mut ws = ws_connect(&daemon.ws_url(&path), ORIGIN).await?;
    assert_resync(&mut ws, "epoch_mismatch", &ws_id, new_epoch, 0, 0).await?;
    let mut ws = connect_control(&daemon, &ws_id, new_epoch, "0").await?;
    assert_no_frame(&mut ws, Duration::from_millis(400)).await?;
    daemon.stop().await
}

#[tokio::test]
async fn maintenance_prune_prunes_aged_events_and_forces_resync() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(tmp.path(), "idle.py", idle_script_body())?;
    let cmd = format!("{} -u \"{}\"", python_bin()?, posix_path(&script));
    let trusted = trusted_scripts_env(&[&script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[
            ("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str()),
            ("LOCKBAY_GC_TICK_MS", "150"),
        ],
    )
    .await?;
    let ws_id = daemon.ws_id.clone();
    let _goal = create_goal(&daemon, &ws_id, "PruneMaint", &cmd).await?;
    let snap = control_snapshot(&daemon, &ws_id).await?;
    let epoch = snap["epoch"].as_str().ok_or("epoch")?.to_owned();
    let high: i64 = snap["watermark"].as_str().ok_or("watermark")?.parse()?;
    // 将事件置为 7 天前，后台维护循环按默认策略连续前缀批剪枝全部过期事件。
    exec_sql_repo(
        &repo,
        &format!(
            "UPDATE workspace_events SET created_at_ms=0 WHERE workspace_id='{ws}';",
            ws = esc(&ws_id)
        ),
    )?;
    let mut pruned = false;
    for _ in 0..80 {
        let head = read_head(&repo, &ws_id)?;
        if head.pruned_through == high {
            pruned = true;
            break;
        }
        sleep(Duration::from_millis(150)).await;
    }
    assert!(
        pruned,
        "maintenance prune did not advance pruned_through to {high}"
    );
    let remaining = sqlite_rows(
        &workspace_db(&repo),
        &format!(
            "SELECT COUNT(*) AS n FROM workspace_events WHERE workspace_id='{ws}'",
            ws = esc(&ws_id)
        ),
    )?;
    assert_eq!(remaining[0]["n"].as_i64(), Some(0));
    let ticket = daemon.ws_ticket().await?;
    let path = format!("/ws/events/{ws_id}?ticket={ticket}&epoch={epoch}&after_seq=0");
    let mut ws = ws_connect(&daemon.ws_url(&path), ORIGIN).await?;
    assert_resync(&mut ws, "pruned", &ws_id, &epoch, high, high).await?;
    daemon.stop().await
}

#[tokio::test]
async fn control_ws_auth_ticket_reconnect_and_transcript_regression() -> TestResult {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(
        tmp.path(),
        "ready.py",
        r#"import json, sys
sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "ready-ws"}]}}) + "\n")
sys.stdout.flush()
for _ in sys.stdin:
    pass
"#,
    )?;
    let cmd = format!("{} -u \"{}\"", python_bin()?, posix_path(&script));
    let trusted = trusted_scripts_env(&[&script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let ws_id = daemon.ws_id.clone();
    let goal = create_goal(&daemon, &ws_id, "Auth", &cmd).await?;
    let gid = goal["goal_id"].as_str().ok_or("gid")?.to_owned();
    let root_pid = goal["root_process_id"]
        .as_str()
        .ok_or("root_pid")?
        .to_owned();
    let snap = control_snapshot(&daemon, &ws_id).await?;
    let epoch = snap["epoch"].as_str().ok_or("epoch")?.to_owned();

    // 无票 / 非法 Origin / 未知工作区均被拒。
    let bad_origin = ws_connect(
        &daemon.ws_url(&format!("/ws/events/{ws_id}?ticket=whatever")),
        "null",
    )
    .await;
    assert_eq!(
        ws_status(bad_origin.err().ok_or("expected 403")?),
        Some(403)
    );
    expect_ws_error(&daemon, &format!("/ws/events/{ws_id}"), 401).await?;
    let unknown_ticket = daemon.ws_ticket().await?;
    expect_ws_error(
        &daemon,
        &format!("/ws/events/unknown-workspace-123?ticket={unknown_ticket}&epoch=e&after_seq=0"),
        404,
    )
    .await?;

    // 单次票据：首次连接成功，重放同一票据立即 401；新票重连成功。
    let first_ticket = daemon.ws_ticket().await?;
    let replay_path = format!("/ws/events/{ws_id}?ticket={first_ticket}&epoch={epoch}&after_seq=0");
    let mut first = ws_connect(&daemon.ws_url(&replay_path), ORIGIN).await?;
    let first_frame = recv_any_event(&mut first).await?;
    assert_eq!(first_frame["seq"], "1");
    expect_ws_error(&daemon, &replay_path, 401).await?;
    let mut reconnected = connect_control(&daemon, &ws_id, &epoch, "0").await?;
    let replay_frame = recv_any_event(&mut reconnected).await?;
    assert_eq!(replay_frame["seq"], "1");
    drop(reconnected);

    // /ws/transcript 回归：HTTP 与 WS 回放无损一致，仍使用单次票据。
    let tr_path = format!("/api/workspaces/{ws_id}/goals/{gid}/transcript?after_seq=0&limit=200");
    let mut http_events = Vec::new();
    for _ in 0..80 {
        let res = daemon.req("GET", &tr_path, None, &[]).await?;
        assert_eq!(res.status, 200, "{}", res.text);
        let items = res.json()?;
        let arr = items.as_array().cloned().unwrap_or_default();
        if arr.iter().any(|item| {
            item["process_id"] == root_pid
                && item["kind"] == "text"
                && item["payload"]["text"] == "ready-ws"
        }) {
            http_events = arr;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        !http_events.is_empty(),
        "transcript ready-ws event not stored"
    );
    let ticket = daemon.ws_ticket().await?;
    let mut tr_ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/transcript/{ws_id}/{gid}?after_seq=0&ticket={ticket}"
        )),
        ORIGIN,
    )
    .await?;
    let mut ws_seqs = Vec::new();
    while ws_seqs.len() < http_events.len() {
        let frame = timeout(Duration::from_secs(10), async {
            while let Some(item) = tr_ws.next().await {
                if let Message::Text(text) = item? {
                    let val: Value = serde_json::from_str(text.as_str())?;
                    return Ok::<Value, Box<dyn Error>>(val);
                }
            }
            Err("transcript ws closed early".into())
        })
        .await??;
        ws_seqs.push(frame["seq"].as_i64().ok_or("transcript seq")?);
    }
    let http_seqs: Vec<i64> = http_events
        .iter()
        .filter_map(|item| item["seq"].as_i64())
        .collect();
    assert_eq!(ws_seqs, http_seqs, "/ws/transcript replay drift");
    daemon.stop().await
}
