mod common;

use common::{Daemon, TestResult, init_repo, raw_http, trusted_scripts_env};
use serde_json::{Value, json};
use std::{
    error::Error,
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tempfile::tempdir;
use tokio::time::{sleep, timeout};

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn find_python() -> Result<String, Box<dyn Error>> {
    for bin in ["python", "python3"] {
        if Command::new(bin)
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

fn write_script(dir: &Path, name: &str, body: &str) -> Result<PathBuf, Box<dyn Error>> {
    let path = dir.join(name);
    fs::write(&path, body)?;
    Ok(path)
}

async fn wait_until<F, Fut>(mut check: F) -> Result<Value, Box<dyn Error>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Option<Value>, Box<dyn Error>>>,
{
    timeout(Duration::from_secs(40), async {
        loop {
            if let Some(value) = check().await? {
                return Ok(value);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?
}

async fn wait_process_state(
    daemon: &Daemon,
    goal_id: &str,
    proc_id: &str,
    expected: &str,
) -> Result<Value, Box<dyn Error>> {
    let mut last = String::new();
    for _ in 0..600 {
        let found = process_state(daemon, goal_id, proc_id).await?;
        last = found["state"].as_str().unwrap_or("?").to_owned();
        if last == expected {
            return Ok(found);
        }
        sleep(Duration::from_millis(40)).await;
    }
    Err(format!("process {proc_id} did not reach {expected}, last={last}").into())
}

async fn process_state(
    daemon: &Daemon,
    goal_id: &str,
    proc_id: &str,
) -> Result<Value, Box<dyn Error>> {
    let resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    let arr = resp.json()?;
    arr.as_array()
        .and_then(|list| list.iter().find(|p| p["process_id"] == proc_id).cloned())
        .ok_or_else(|| format!("missing process {proc_id}: {}", resp.text).into())
}

async fn processes(daemon: &Daemon, goal_id: &str) -> Result<Vec<Value>, Box<dyn Error>> {
    let resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    if resp.status != 200 {
        return Err(format!("processes {}: {}", resp.status, resp.text).into());
    }
    resp.json()?
        .as_array()
        .cloned()
        .ok_or_else(|| "processes not array".into())
}

async fn goal_state(daemon: &Daemon, goal_id: &str) -> Result<Value, Box<dyn Error>> {
    let resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    resp.json()?
        .as_array()
        .and_then(|arr| arr.iter().find(|g| g["goal_id"] == goal_id).cloned())
        .ok_or_else(|| format!("goal {goal_id} missing").into())
}

async fn wait_goal_state(
    daemon: &Daemon,
    goal_id: &str,
    expected: &str,
) -> Result<Value, Box<dyn Error>> {
    let mut last = String::new();
    for _ in 0..800 {
        let found = goal_state(daemon, goal_id).await?;
        last = found["state"].as_str().unwrap_or("?").to_owned();
        if last == expected {
            return Ok(found);
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!("goal {goal_id} did not reach {expected}, last={last}").into())
}

async fn transcript_all(daemon: &Daemon, goal_id: &str) -> Result<Vec<Value>, Box<dyn Error>> {
    let resp = daemon
        .req(
            "GET",
            &format!(
                "/api/workspaces/{}/goals/{goal_id}/transcript?after_seq=0&limit=500",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?;
    if resp.status != 200 {
        return Err(format!("transcript {}: {}", resp.status, resp.text).into());
    }
    resp.json()?
        .as_array()
        .cloned()
        .ok_or_else(|| "transcript not array".into())
}

fn text_values(events: &[Value]) -> Vec<String> {
    events
        .iter()
        .filter(|ev| ev["kind"] == "text")
        .filter_map(|ev| ev["payload"]["text"].as_str().map(str::to_owned))
        .collect()
}

async fn create_goal(daemon: &Daemon, body: Value) -> Result<Value, Box<dyn Error>> {
    let resp = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(body),
            &[],
        )
        .await?;
    if resp.status != 201 {
        return Err(format!("create goal failed {}: {}", resp.status, resp.text).into());
    }
    resp.json()
}

async fn send_message(
    daemon: &Daemon,
    goal_id: &str,
    content: &str,
) -> Result<(u16, String), Box<dyn Error>> {
    let resp = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{goal_id}/message", daemon.ws_id),
            Some(json!({ "content": content })),
            &[],
        )
        .await?;
    Ok((resp.status, resp.text))
}

async fn process_usage(daemon: &Daemon, proc_id: &str) -> Result<Value, Box<dyn Error>> {
    let resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/processes/{proc_id}/usage", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    if resp.status != 200 {
        return Err(format!("usage {}: {}", resp.status, resp.text).into());
    }
    resp.json()
}

fn board_db(repo: &Path) -> Result<PathBuf, Box<dyn Error>> {
    for rel in [".harness/blackboard.db", ".lockbay/blackboard.db"] {
        let path = repo.join(rel);
        if path.exists() {
            return Ok(path);
        }
    }
    Err("board database missing".into())
}

fn python_sql(python: &str, db: &Path, sql: &str) -> Result<String, Box<dyn Error>> {
    let code = "import sqlite3,sys\nc=sqlite3.connect(sys.argv[1], timeout=10)\nrows=c.execute(sys.argv[2]).fetchall()\nc.commit()\nprint('\\n'.join('|'.join('' if v is None else str(v) for v in r) for r in rows))";
    let db_str = db.to_string_lossy().into_owned();
    let out = Command::new(python)
        .args(["-c", code, db_str.as_str(), sql])
        .output()?;
    if !out.status.success() {
        return Err(format!("sqlite failed: {}", String::from_utf8_lossy(&out.stderr)).into());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn row_counts(python: &str, repo: &Path) -> Result<(i64, i64, i64), Box<dyn Error>> {
    let db = board_db(repo)?;
    let raw = python_sql(
        python,
        &db,
        "SELECT (SELECT COUNT(*) FROM goals),(SELECT COUNT(*) FROM processes),(SELECT COUNT(*) FROM agent_session_meta)",
    )?;
    let mut parts = raw.split('|');
    let goals = parts.next().unwrap_or("0").parse()?;
    let procs = parts.next().unwrap_or("0").parse()?;
    let metas = parts.next().unwrap_or("0").parse()?;
    Ok((goals, procs, metas))
}

fn provider_meta(
    python: &str,
    repo: &Path,
    goal_id: &str,
) -> Result<(String, i64), Box<dyn Error>> {
    let db = board_db(repo)?;
    let raw = python_sql(
        python,
        &db,
        &format!(
            "SELECT COALESCE(provider_session_id,''), confirmed_seq FROM agent_session_meta WHERE goal_id='{goal_id}'"
        ),
    )?;
    let (sid, seq) = raw.split_once('|').ok_or("missing session meta row")?;
    Ok((sid.to_owned(), seq.parse()?))
}

fn latest_seq(python: &str, repo: &Path, goal_id: &str) -> Result<i64, Box<dyn Error>> {
    let db = board_db(repo)?;
    let raw = python_sql(
        python,
        &db,
        &format!(
            "SELECT COALESCE(MAX(seq),0) FROM process_transcript_events WHERE goal_id='{goal_id}'"
        ),
    )?;
    Ok(raw.parse()?)
}

fn kernel_headers(token: &str) -> Vec<(&'static str, String)> {
    vec![
        ("x-lockbay-client", "agent-kernel".to_owned()),
        ("authorization", format!("Bearer {token}")),
    ]
}

fn write_wrapper(dir: &Path, python: &str, script: &Path) -> Result<PathBuf, Box<dyn Error>> {
    #[cfg(windows)]
    {
        let wrapper = dir.join("turn_wrapper.cmd");
        let body = format!(
            "@echo off\r\n\"{}\" -u \"{}\"\r\n",
            python,
            script.to_string_lossy().replace('/', "\\")
        );
        fs::write(&wrapper, body)?;
        Ok(wrapper)
    }
    #[cfg(not(windows))]
    {
        use std::os::unix::fs::PermissionsExt;
        let wrapper = dir.join("turn_wrapper.sh");
        let body = format!(
            "#!/bin/sh\nexec \"{}\" -u \"{}\"\n",
            python,
            script.to_string_lossy()
        );
        fs::write(&wrapper, body)?;
        fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755))?;
        Ok(wrapper)
    }
}

#[tokio::test]
async fn claude_stream_event_timed_flush_dedup_and_session_meta() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let stream = write_script(
        tmp.path(),
        "claude_stream_e2e.py",
        r#"import json, os, sys, time
sess = os.environ.get("LOCKBAY_PROCESS_ID", "proc") + "-sess1"
def emit(obj):
    obj.setdefault("session_id", sess)
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
sys.stdin.readline()
emit({"type": "stream_event", "event": {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Alpha"}}})
time.sleep(2.0)
emit({"type": "stream_event", "event": {"type": "content_block_stop", "index": 0}})
emit({"type": "stream_event", "event": {"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "Beta"}}})
emit({"type": "stream_event", "event": {"type": "content_block_stop", "index": 1}})
emit({"type": "assistant", "message": {"id": "msg-e2e", "content": [{"type": "text", "text": "Alpha"}, {"type": "text", "text": "Beta"}]}})
emit({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}})
sys.exit(0)
"#,
    )?;
    let codex = write_script(
        tmp.path(),
        "codex_items_e2e.py",
        r#"import json, sys
sys.stdin.readline()
def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
first = {"type": "item.completed", "item": {"id": "i-1", "type": "agent_message", "text": "Same"}}
second = {"type": "item.completed", "item": {"id": "i-2", "type": "agent_message", "text": "Same"}}
emit(first)
emit(first)
emit(second)
emit({"type": "turn.completed", "usage": {"input_tokens": 1, "output_tokens": 1}})
sys.exit(0)
"#,
    )?;
    let daemon = Daemon::start(&repo, &data).await?;
    let stream_cmd = format!("{python} -u \"{}\"", posix_path(&stream));
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Claude Stream E2E",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": stream_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();

    // Timed flush: Alpha must appear while the script is still sleeping, before result frame.
    let mut saw_timed = false;
    for _ in 0..300 {
        let events = transcript_all(&daemon, &gid).await?;
        if text_values(&events).iter().any(|text| text == "Alpha") {
            assert!(
                events
                    .iter()
                    .all(|ev| !(ev["kind"] == "status" && ev["payload"]["type"] == "result")),
                "Alpha only appeared after the result frame: {events:?}"
            );
            saw_timed = true;
            break;
        }
        sleep(Duration::from_millis(30)).await;
    }
    assert!(saw_timed, "timed flush never emitted Alpha");
    let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
    let events = transcript_all(&daemon, &gid).await?;
    assert_eq!(text_values(&events), vec!["Alpha", "Beta"], "{events:?}");

    // provider_session_id and confirmed_seq are captured into persistent meta.
    let meta = wait_until(|| async {
        let Ok((sid, seq)) = provider_meta(&python, &repo, &gid) else {
            return Ok(None);
        };
        let max_seq = latest_seq(&python, &repo, &gid).unwrap_or(0);
        Ok((seq >= max_seq && seq > 0).then(|| json!({"sid": sid, "seq": seq})))
    })
    .await?;
    assert_eq!(meta["sid"], format!("{pid}-sess1"), "{meta}");
    assert!(meta["seq"].as_i64().unwrap_or(0) > 0, "{meta}");

    // Codex: same text for distinct item ids emits twice, replay of same id once.
    let codex_cmd = format!("{python} -u \"{}\"", posix_path(&codex));
    let codex_goal = create_goal(
        &daemon,
        json!({
            "title": "Codex Item Identity E2E",
            "prompt": "go",
            "preset_id": "codex",
            "custom_cmd": codex_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let codex_gid = codex_goal["goal_id"]
        .as_str()
        .ok_or("missing codex gid")?
        .to_owned();
    let codex_pid = codex_goal["root_process_id"]
        .as_str()
        .ok_or("missing codex pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &codex_gid, &codex_pid, "WAITING_INPUT").await?;
    let codex_events = transcript_all(&daemon, &codex_gid).await?;
    assert_eq!(
        text_values(&codex_events),
        vec!["Same", "Same"],
        "{codex_events:?}"
    );
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn usage_merges_cost_without_limit_and_scopes_no_id_events_across_turns_and_goals()
-> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(
        tmp.path(),
        "usage_multi.py",
        r#"import json, sys
provider = sys.argv[1]
mode = sys.argv[2]
sys.stdin.readline()
def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
if provider == "claude":
    if mode == "merge":
        msg = {"type": "assistant", "message": {"content": [{"type": "text", "text": "hi"}], "usage": {"input_tokens": 8, "output_tokens": 2}}}
        res = {"type": "result", "subtype": "success", "total_cost_usd": 0.015, "usage": {"input_tokens": 8, "output_tokens": 2}}
        emit(msg)
        emit(msg)
        emit(res)
        emit(res)
    else:
        res = {"type": "result", "subtype": "success", "total_cost_usd": 0.004, "usage": {"input_tokens": 6, "output_tokens": 4}}
        emit(res)
        emit(res)
elif provider == "codex":
    term = {"type": "turn.completed", "total_cost_usd": 0.004, "usage": {"input_tokens": 6, "output_tokens": 4}}
    emit(term)
    emit(term)
else:
    term = {"type": "result", "status": "success", "total_cost_usd": 0.004, "stats": {"input_tokens": 6, "output_tokens": 4}}
    emit(term)
    emit(term)
sys.exit(0)
"#,
    )?;
    let daemon = Daemon::start(&repo, &data).await?;
    let claude_merge_cmd = format!("{python} -u \"{}\" claude merge", posix_path(&script));
    let merge_goal = create_goal(
        &daemon,
        json!({
            "title": "Claude No Limit Merge",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": claude_merge_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let merge_gid = merge_goal["goal_id"]
        .as_str()
        .ok_or("missing gid")?
        .to_owned();
    let merge_pid = merge_goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &merge_gid, &merge_pid, "WAITING_INPUT").await?;
    let merged = wait_until(|| async {
        let usage = process_usage(&daemon, &merge_pid).await?;
        Ok((usage["requests"] == 1).then_some(usage))
    })
    .await?;
    assert_eq!(merged["requests"], 1, "{merged}");
    assert_eq!(merged["tokens"], "10", "{merged}");
    assert_eq!(merged["costs"]["USD"], "2", "{merged}");
    assert_eq!(merged["missing_cost"], 0, "{merged}");

    for provider in ["claude", "codex", "gemini"] {
        let cmd = format!("{python} -u \"{}\" {provider} turns", posix_path(&script));
        let body = json!({
            "title": format!("{provider} Turns"),
            "prompt": "go",
            "preset_id": provider,
            "custom_cmd": cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        });
        let first = create_goal(&daemon, body.clone()).await?;
        let gid = first["goal_id"].as_str().ok_or("missing gid")?.to_owned();
        let pid = first["root_process_id"]
            .as_str()
            .ok_or("missing pid")?
            .to_owned();
        let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
        let (status, text) = send_message(&daemon, &gid, "second-turn").await?;
        assert_eq!(status, 200, "{provider}: {text}");
        let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
        let usage = wait_until(|| async {
            let usage = process_usage(&daemon, &pid).await?;
            Ok((usage["requests"] == 2).then_some(usage))
        })
        .await?;
        assert_eq!(usage["requests"], 2, "{provider}: {usage}");
        assert_eq!(usage["tokens"], "20", "{provider}: {usage}");

        let other = create_goal(&daemon, body).await?;
        let other_gid = other["goal_id"]
            .as_str()
            .ok_or("missing other gid")?
            .to_owned();
        let other_pid = other["root_process_id"]
            .as_str()
            .ok_or("missing other pid")?
            .to_owned();
        let _ = wait_process_state(&daemon, &other_gid, &other_pid, "WAITING_INPUT").await?;
        let other_usage = wait_until(|| async {
            let usage = process_usage(&daemon, &other_pid).await?;
            Ok((usage["requests"] == 1).then_some(usage))
        })
        .await?;
        assert_eq!(other_usage["requests"], 1, "{provider}: {other_usage}");
        assert_eq!(other_usage["tokens"], "10", "{provider}: {other_usage}");
    }
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn busy_turn_limit_conflict_and_failed_delivery_leave_no_ghost_message() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let log = tmp.path().join("busy.log");
    let busy = write_script(
        tmp.path(),
        "busy_turn.py",
        r#"import json, os, sys, time
log = sys.argv[1]
with open(log, "a", encoding="utf-8") as fh:
    fh.write(str(os.getpid()) + "\n")
line = sys.stdin.readline().strip()
if line == "SLOW":
    time.sleep(1.4)
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let busy_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&busy),
        posix_path(&log)
    );
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Busy Turn Limit",
            "prompt": "first",
            "preset_id": "claude",
            "custom_cmd": busy_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "max_turns": 2
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_until(|| async {
        let count = fs::read_to_string(&log)
            .unwrap_or_default()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count();
        Ok((count >= 1).then_some(json!(count)))
    })
    .await?;
    let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
    let (status, text) = send_message(&daemon, &gid, "SLOW").await?;
    assert_eq!(status, 200, "{text}");
    let _ = wait_until(|| async {
        let count = fs::read_to_string(&log)
            .unwrap_or_default()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count();
        Ok((count >= 2).then_some(json!(count)))
    })
    .await?;
    let (busy_status, busy_text) = send_message(&daemon, &gid, "third-ghost").await?;
    assert_eq!(busy_status, 409, "{busy_text}");
    assert!(
        busy_text.to_ascii_lowercase().contains("busy"),
        "{busy_text}"
    );
    let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
    let launches = fs::read_to_string(&log)?
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count();
    assert_eq!(launches, 2, "busy conflict must not start a third turn");
    let events = transcript_all(&daemon, &gid).await?;
    let serialized = serde_json::to_string(&events)?;
    assert!(!serialized.contains("third-ghost"), "{serialized}");
    let completed = events
        .iter()
        .filter(|ev| ev["kind"] == "status" && ev["payload"]["event"] == "turn_completed")
        .count();
    assert_eq!(completed, 2, "{events:?}");
    assert!(
        events.iter().all(|ev| ev["kind"] != "handoff"),
        "{events:?}"
    );
    let list = processes(&daemon, &gid).await?;
    assert_eq!(list.len(), 1, "{list:?}");
    assert_eq!(list[0]["generation"], 1, "{list:?}");

    // Failed delivery: remove the executable after the first turn; no ghost user_message.
    let single = write_script(
        tmp.path(),
        "single_turn.py",
        r#"import json, sys
sys.stdin.readline()
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let wrapper = write_wrapper(tmp.path(), &python, &single)?;
    let wrapper_cmd = wrapper.to_string_lossy().into_owned();
    let ghost_goal = create_goal(
        &daemon,
        json!({
            "title": "Ghost Message Guard",
            "prompt": "first",
            "preset_id": "claude",
            "custom_cmd": wrapper_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let ghost_gid = ghost_goal["goal_id"]
        .as_str()
        .ok_or("missing ghost gid")?
        .to_owned();
    let ghost_pid = ghost_goal["root_process_id"]
        .as_str()
        .ok_or("missing ghost pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &ghost_gid, &ghost_pid, "WAITING_INPUT").await?;
    let before = serde_json::to_string(&transcript_all(&daemon, &ghost_gid).await?)?;
    fs::remove_file(&wrapper)?;
    let (fail_status, fail_text) = send_message(&daemon, &ghost_gid, "ghost-user-message").await?;
    assert!(
        (400..500).contains(&fail_status),
        "expected 4xx for unavailable launch, got {fail_status}: {fail_text}"
    );
    let proc_resp = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{ghost_pid}/message",
                daemon.ws_id
            ),
            Some(json!({ "content": "ghost-process-message" })),
            &[],
        )
        .await?;
    assert!(
        (400..500).contains(&proc_resp.status),
        "expected 4xx for unavailable process delivery, got {}: {}",
        proc_resp.status,
        proc_resp.text
    );
    let after = serde_json::to_string(&transcript_all(&daemon, &ghost_gid).await?)?;
    assert_eq!(before, after, "failed delivery must not append transcript");
    assert!(!after.contains("ghost-user-message"));
    assert!(!after.contains("ghost-process-message"));
    let state = process_state(&daemon, &ghost_gid, &ghost_pid).await?;
    assert_eq!(state["state"], "WAITING_INPUT", "{state}");
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn codex_failed_terminal_is_fail_closed_for_root_and_probe() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    let dump = tmp.path().join("dump");
    fs::create_dir_all(&dump)?;
    init_repo(&repo)?;
    let failed = write_script(
        tmp.path(),
        "turn_failed.py",
        r#"import json, sys
sys.stdin.readline()
sys.stdout.write(json.dumps({"type": "turn.failed", "error": "boom"}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let holder = write_script(
        tmp.path(),
        "holder_root.py",
        r#"import json, os, sys, time
dump = sys.argv[1]
pid = os.environ.get("LOCKBAY_PROCESS_ID", "")
with open(os.path.join(dump, pid + ".json"), "w", encoding="utf-8") as fh:
    json.dump({"pid": pid, "token": os.environ.get("LOCKBAY_PROC_TOKEN", "")}, fh)
for _ in sys.stdin:
    time.sleep(0.05)
"#,
    )?;
    let trusted = trusted_scripts_env(&[&failed]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let failed_cmd = format!("{python} -u \"{}\"", posix_path(&failed));
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Codex Failed Root",
            "prompt": "go",
            "preset_id": "codex",
            "custom_cmd": failed_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let _ = wait_goal_state(&daemon, &gid, "FAILED").await?;
    let events = transcript_all(&daemon, &gid).await?;
    let serialized = serde_json::to_string(&events)?;
    assert!(
        events
            .iter()
            .all(|ev| !(ev["kind"] == "status" && ev["payload"]["event"] == "turn_completed")),
        "failed terminal must never record turn_completed: {serialized}"
    );
    assert!(
        !events
            .iter()
            .any(|ev| ev["kind"] == "status" && ev["payload"]["type"] == "result"),
        "{serialized}"
    );
    let handoffs: Vec<&Value> = events.iter().filter(|ev| ev["kind"] == "handoff").collect();
    assert!(!handoffs.is_empty(), "{serialized}");
    assert!(
        handoffs
            .iter()
            .all(|ev| ev["payload"]["reason"] == "protocol_failed"),
        "{handoffs:?}"
    );
    let procs = processes(&daemon, &gid).await?;
    assert!(
        procs.iter().all(|p| p["state"] != "WAITING_INPUT"),
        "{procs:?}"
    );

    // Derived probe: codex turn.failed + exit 0 must fail, never complete.
    let holder_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&holder),
        posix_path(&dump)
    );
    let holder_goal = create_goal(
        &daemon,
        json!({
            "title": "Probe Holder",
            "prompt": "hold",
            "preset_id": "claude",
            "custom_cmd": holder_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let holder_gid = holder_goal["goal_id"]
        .as_str()
        .ok_or("missing holder gid")?
        .to_owned();
    let holder_pid = holder_goal["root_process_id"]
        .as_str()
        .ok_or("missing holder pid")?
        .to_owned();
    let env_path = dump.join(format!("{holder_pid}.json"));
    let root_env = wait_until(|| async {
        let raw = fs::read_to_string(&env_path).ok();
        Ok(raw.and_then(|r| serde_json::from_str::<Value>(&r).ok()))
    })
    .await?;
    let root_tok = root_env["token"]
        .as_str()
        .ok_or("missing root token")?
        .to_owned();
    let headers = kernel_headers(&root_tok);
    let borrowed: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let probe_resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{holder_pid}/probe", daemon.origin),
        Some(&json!({ "prompt": "p", "preset_id": "codex", "custom_cmd": failed_cmd }).to_string()),
        &borrowed,
    )
    .await?;
    assert_eq!(probe_resp.status, 201, "{}", probe_resp.text);
    let probe_pid = probe_resp.json()?["process_id"]
        .as_str()
        .ok_or("missing probe pid")?
        .to_owned();
    let reaped = wait_process_state(&daemon, &holder_gid, &probe_pid, "REAPED").await?;
    let summary = reaped["exit_summary"].as_str().unwrap_or_default();
    assert!(
        summary.contains("protocol terminal reported failure"),
        "probe exit summary not fail-closed: {reaped}"
    );
    assert!(
        !summary.contains("completed cleanly"),
        "failed probe completed: {reaped}"
    );
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn resume_rejects_unknown_legacy_limits_and_index_failure_leaves_no_orphan() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let crash = write_script(
        tmp.path(),
        "legacy_crash.py",
        "import sys\nsys.stdin.readline()\nsys.exit(1)\n",
    )?;
    let good = write_script(
        tmp.path(),
        "legacy_good.py",
        r#"import json, sys
sys.stdin.readline()
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let crash_cmd = format!("{python} -u \"{}\"", posix_path(&crash));
    let good_cmd = format!("{python} -u \"{}\"", posix_path(&good));
    let mut daemon = Daemon::start(&repo, &data).await?;
    let source = create_goal(
        &daemon,
        json!({
            "title": "Legacy Source",
            "prompt": "original",
            "preset_id": "claude",
            "custom_cmd": crash_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let source_gid = source["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let _ = wait_goal_state(&daemon, &source_gid, "FAILED").await?;
    let ws_id = daemon.ws_id.clone();
    daemon.stop().await?;
    sleep(Duration::from_millis(250)).await;

    // Simulate a legacy goal with no session metadata row.
    let db = board_db(&repo)?;
    python_sql(
        &python,
        &db,
        &format!("DELETE FROM agent_session_meta WHERE goal_id='{source_gid}'"),
    )?;
    daemon = Daemon::start(&repo, &data).await?;
    let resume_body = json!({
        "title": "Legacy Resumed",
        "prompt": "continue",
        "preset_id": "claude",
        "custom_cmd": good_cmd,
        "permission_mode": "auto",
        "isolation_mode": "shared_read_write"
    });
    let (goals_before, _, _) = row_counts(&python, &repo)?;
    let rejected = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals/{source_gid}/resume"),
            Some(resume_body.clone()),
            &[],
        )
        .await?;
    assert_eq!(rejected.status, 409, "{}", rejected.text);
    assert!(
        rejected.text.contains("resume_missing_config"),
        "{}",
        rejected.text
    );
    assert_eq!(row_counts(&python, &repo)?.0, goals_before);
    let mut explicit_body = resume_body.clone();
    if let Some(obj) = explicit_body.as_object_mut() {
        obj.insert("max_turns".into(), json!(3));
        obj.insert("max_exec_ms".into(), json!(12000));
    }
    let resumed = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals/{source_gid}/resume"),
            Some(explicit_body.clone()),
            &[("idempotency-key", "legacy-explicit")],
        )
        .await?;
    assert_eq!(resumed.status, 201, "{}", resumed.text);
    let view = resumed.json()?;
    let new_gid = view["goal_id"]
        .as_str()
        .ok_or("missing new gid")?
        .to_owned();
    let new_pid = view["root_process_id"]
        .as_str()
        .ok_or("missing new pid")?
        .to_owned();
    assert_eq!(view["source_goal_id"], source_gid);
    assert!(view["resume_reason"].is_null(), "{view}");
    assert_eq!(view["can_resume"], false, "{view}");
    assert_eq!(view["state"], "ACTIVE", "{view}");
    let _ = wait_process_state(&daemon, &new_gid, &new_pid, "WAITING_INPUT").await?;
    let db = board_db(&repo)?;
    let meta_row = python_sql(
        &python,
        &db,
        &format!(
            "SELECT COALESCE(CAST(max_turns AS TEXT),'NULL'), COALESCE(CAST(max_exec_ms AS TEXT),'NULL'), COALESCE(failure_reason,'') FROM agent_session_meta WHERE goal_id='{new_gid}'"
        ),
    )?;
    assert_eq!(meta_row, "3|12000|", "{meta_row}");
    assert_eq!(goal_state(&daemon, &source_gid).await?["state"], "FAILED");

    // Skill index I/O failure: runtime path replaced by a regular file.
    let runtime = repo.join(".lockbay/runtime");
    if !runtime.is_dir() {
        fs::create_dir_all(&runtime)?;
    }
    let backup = repo.join(".lockbay/runtime_bak");
    if backup.exists() {
        let _ = fs::remove_dir_all(&backup);
    }
    fs::rename(&runtime, &backup)?;
    fs::write(&runtime, "blocked-runtime-path")?;
    let counts_before = row_counts(&python, &repo)?;
    let create_failed = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals"),
            Some(json!({
                "title": "Index Blocked",
                "prompt": "go",
                "preset_id": "claude",
                "custom_cmd": good_cmd,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert!(
        (400..500).contains(&create_failed.status),
        "expected 4xx index failure, got {}: {}",
        create_failed.status,
        create_failed.text
    );
    assert_eq!(
        row_counts(&python, &repo)?,
        counts_before,
        "index failure must leave zero goal/process/meta rows"
    );
    let resume_failed = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals/{source_gid}/resume"),
            Some(explicit_body.clone()),
            &[("idempotency-key", "index-fail-key")],
        )
        .await?;
    assert!(
        (400..500).contains(&resume_failed.status),
        "expected 4xx resume index failure, got {}: {}",
        resume_failed.status,
        resume_failed.text
    );
    assert_eq!(
        row_counts(&python, &repo)?,
        counts_before,
        "resume index failure must leave zero orphan goal rows"
    );
    fs::remove_file(&runtime)?;
    fs::rename(&backup, &runtime)?;

    let retried = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals/{source_gid}/resume"),
            Some(explicit_body),
            &[("idempotency-key", "index-fail-key")],
        )
        .await?;
    assert_eq!(retried.status, 201, "{}", retried.text);
    let retry_view = retried.json()?;
    let retry_gid = retry_view["goal_id"]
        .as_str()
        .ok_or("missing retry gid")?
        .to_owned();
    let retry_pid = retry_view["root_process_id"]
        .as_str()
        .ok_or("missing retry pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &retry_gid, &retry_pid, "WAITING_INPUT").await?;
    let counts_after = row_counts(&python, &repo)?;
    assert_eq!(counts_after.0, counts_before.0 + 1, "{counts_after:?}");
    assert_eq!(counts_after.1, counts_before.1 + 1, "{counts_after:?}");
    let active_orphans = python_sql(
        &python,
        &board_db(&repo)?,
        "SELECT COUNT(*) FROM goals g WHERE g.state='ACTIVE' AND NOT EXISTS (SELECT 1 FROM processes p WHERE p.goal_id=g.goal_id)",
    )?;
    assert_eq!(active_orphans, "0", "orphan ACTIVE goals found");
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn transcript_1007_events_stay_under_one_mib_and_cross_oversized_event() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(
        tmp.path(),
        "many_big_root.py",
        r#"import json, sys
sys.stdin.readline()
for i in range(1, 1008):
    text = ("B" * 1100000) if i == 501 else f"msg-{i}"
    sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}}) + "\n")
    sys.stdout.flush()
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let cmd = format!("{python} -u \"{}\"", posix_path(&script));
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Paged Big History",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
    let base = format!("/api/workspaces/{}/goals/{gid}/transcript", daemon.ws_id);

    let mut cursor = 0i64;
    let mut forward = Vec::new();
    for _ in 0..100 {
        let resp = daemon
            .req(
                "GET",
                &format!("{base}?after_seq={cursor}&limit=500"),
                None,
                &[],
            )
            .await?;
        assert_eq!(resp.status, 200, "{}", resp.text);
        assert!(
            resp.text.len() <= 1_048_576,
            "forward page exceeded 1 MiB: {} bytes",
            resp.text.len()
        );
        let page = resp.json()?;
        let events = page.as_array().ok_or("page not array")?;
        if events.is_empty() {
            break;
        }
        for ev in events {
            let seq = ev["seq"].as_i64().ok_or("missing seq")?;
            assert!(seq > cursor, "cursor did not advance: {seq} <= {cursor}");
            cursor = seq;
            forward.push(seq);
        }
    }
    assert!(
        forward.len() >= 1007,
        "expected >=1007 events, got {}",
        forward.len()
    );
    let expected_all: Vec<i64> = (1..=forward.len() as i64).collect();
    assert_eq!(
        forward, expected_all,
        "forward sequence has gaps/duplicates"
    );

    // Forward cursor crosses the oversized 501st event via truncation summary.
    let cross = daemon
        .req("GET", &format!("{base}?after_seq=500&limit=2"), None, &[])
        .await?;
    assert_eq!(cross.status, 200, "{}", cross.text);
    assert!(cross.text.len() <= 1_048_576, "len={}", cross.text.len());
    let cross_page = cross.json()?;
    let cross_arr = cross_page.as_array().ok_or("cross page not array")?;
    assert!(!cross_arr.is_empty(), "after_seq=500 returned empty page");
    assert_eq!(cross_arr[0]["seq"], 501, "{cross_page}");
    assert_eq!(cross_arr[0]["kind"], "text", "{cross_page}");
    assert_eq!(cross_arr[0]["process_id"], pid, "{cross_page}");
    let summary_text = cross_arr[0]["payload"]["text"]
        .as_str()
        .ok_or("missing summary text")?;
    assert!(
        summary_text.contains("truncated transcript event"),
        "{cross_page}"
    );
    assert!(
        summary_text.len() < 1024,
        "summary payload should stay small: {}",
        summary_text.len()
    );

    // Reverse cursor crosses the same oversized event.
    let reverse_cross = daemon
        .req("GET", &format!("{base}?before_seq=502&limit=2"), None, &[])
        .await?;
    assert_eq!(reverse_cross.status, 200, "{}", reverse_cross.text);
    assert!(
        reverse_cross.text.len() <= 1_048_576,
        "reverse page exceeded 1 MiB: {}",
        reverse_cross.text.len()
    );
    let reverse_page = reverse_cross.json()?;
    let reverse_arr = reverse_page.as_array().ok_or("reverse not array")?;
    assert!(
        reverse_arr.iter().any(|ev| ev["seq"] == 501
            && ev["payload"]["text"]
                .as_str()
                .is_some_and(|text| text.contains("truncated transcript event"))),
        "{reverse_page}"
    );

    // Reverse pagination covers every sequence without gaps/duplicates.
    let mut reverse_all = Vec::new();
    let mut before_cursor: Option<i64> = None;
    for _ in 0..100 {
        let query = match before_cursor {
            Some(before) => format!("{base}?before_seq={before}&limit=500"),
            None => format!("{base}?tail=true&limit=500"),
        };
        let resp = daemon.req("GET", &query, None, &[]).await?;
        assert_eq!(resp.status, 200, "{}", resp.text);
        assert!(
            resp.text.len() <= 1_048_576,
            "reverse page exceeded 1 MiB: {}",
            resp.text.len()
        );
        let page = resp.json()?;
        let events = page.as_array().ok_or("reverse page not array")?;
        if events.is_empty() {
            break;
        }
        let mut last = i64::MIN;
        let mut first = i64::MAX;
        for ev in events {
            let seq = ev["seq"].as_i64().ok_or("missing seq")?;
            assert!(seq > last, "reverse page not ascending: {events:?}");
            last = seq;
            first = first.min(seq);
            reverse_all.push(seq);
        }
        if first <= 1 {
            break;
        }
        before_cursor = Some(first);
    }
    reverse_all.sort_unstable();
    let expected_len = forward.len();
    reverse_all.dedup();
    assert_eq!(reverse_all.len(), expected_len, "reverse duplicates/gaps");
    assert_eq!(reverse_all, expected_all, "reverse sequence mismatch");
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn private_logs_concurrent_reads_never_hit_os_error_5_and_survive_restart() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let noisy = write_script(
        tmp.path(),
        "noisy_root.py",
        r#"import json, sys, time
sys.stdin.readline()
for i in range(80):
    sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": f"concurrent-log-{i}"}]}}) + "\n")
    sys.stdout.flush()
    time.sleep(0.008)
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let cmd = format!("{python} -u \"{}\"", posix_path(&noisy));
    let mut daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Concurrent Private Logs",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let origin = daemon.origin.clone();
    let auth = format!("Bearer {}", daemon.token);
    let ws = daemon.ws_id.clone();
    let urls = vec![
        format!("{origin}/api/workspaces/{ws}/goals/{gid}/processes"),
        format!("{origin}/api/workspaces/{ws}/processes/{pid}/log"),
        format!("{origin}/api/workspaces/{ws}/goals"),
        format!("{origin}/api/workspaces/{ws}/processes/{pid}/usage"),
    ];
    let mut tasks = Vec::new();
    for worker in 0..5usize {
        let urls = urls.clone();
        let auth = auth.clone();
        tasks.push(tokio::spawn(async move {
            let mut errors = Vec::new();
            for step in 0..40usize {
                let url = &urls[(worker + step) % urls.len()];
                let headers = [
                    ("x-lockbay-client", "desktop-ui"),
                    ("authorization", auth.as_str()),
                ];
                match raw_http("GET", url, None, &headers).await {
                    Ok(resp) => {
                        if resp.status != 200
                            || resp.text.contains("os error 5")
                            || resp.text.contains("FORBIDDEN")
                        {
                            errors.push(format!("{} {} {}", resp.status, url, resp.text));
                        }
                    }
                    Err(err) => errors.push(format!("{url}: {err}")),
                }
            }
            errors
        }));
    }
    let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
    let results = futures_util::future::join_all(tasks).await;
    for result in results {
        let errors = result?;
        assert!(errors.is_empty(), "concurrent access errors: {errors:?}");
    }
    let log_resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/processes/{pid}/log", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(log_resp.status, 200, "{}", log_resp.text);
    let log_json = log_resp.json()?;
    let content = log_json["content"].as_str().unwrap_or_default();
    assert!(content.contains("concurrent-log-79"), "{content}");

    let ws_id = daemon.ws_id.clone();
    daemon.stop().await?;
    sleep(Duration::from_millis(250)).await;
    daemon = Daemon::start(&repo, &data).await?;
    let restarted = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{ws_id}/processes/{pid}/log"),
            None,
            &[],
        )
        .await?;
    assert_eq!(restarted.status, 200, "{}", restarted.text);
    let restarted_json = restarted.json()?;
    let restarted_text = restarted_json["content"].as_str().unwrap_or_default();
    assert!(
        restarted_text.contains("concurrent-log-0") && restarted_text.contains("concurrent-log-79"),
        "{restarted_text}"
    );
    daemon.stop().await?;
    Ok(())
}

#[test]
fn proc_channel_gc_protects_running_root_and_reclaims_ended_channels() -> TestResult {
    use lockbay_core::SafeId;
    let terminals = lockbay_runtime::manual::Terminals::default();
    let running: SafeId = "proc-0000running".parse()?;
    terminals.open_process_channel(&running)?;
    terminals.push_process_output(&running, "root-before-gc\n".into());
    let mut ended = Vec::new();
    for i in 0..127 {
        let id: SafeId = format!("proc-ended{i:04}").parse()?;
        terminals.open_process_channel(&id)?;
        terminals.push_process_output(&id, format!("ended-{i}\n"));
        terminals.mark_process_channel_ended(&id);
        ended.push(id);
    }
    let extra: SafeId = "proc-zzzz-extra".parse()?;
    terminals.open_process_channel(&extra)?;
    let (root_content, _) = terminals
        .read_process_log(&running)
        .ok_or("running root channel was reclaimed")?;
    assert!(
        root_content.contains("root-before-gc"),
        "running root history lost: {root_content}"
    );
    let first_ended: SafeId = "proc-ended0000".parse()?;
    assert!(
        terminals.read_process_log(&first_ended).is_none(),
        "ended lexicographically-first channel should have been reclaimed"
    );
    assert!(terminals.read_process_log(&extra).is_some());
    terminals.mark_process_channel_ended(&running);
    terminals.mark_process_channel_ended(&extra);
    Ok(())
}
