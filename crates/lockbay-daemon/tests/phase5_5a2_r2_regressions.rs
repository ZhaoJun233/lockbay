mod common;

use common::{
    Daemon, TestResult, connect_control, control_snapshot, init_repo, raw_http, recv_control_event,
    trusted_scripts_env,
};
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

async fn wait_process_state(
    daemon: &Daemon,
    goal_id: &str,
    proc_id: &str,
    expected: &str,
) -> Result<Value, Box<dyn Error>> {
    let mut last = String::new();
    for _ in 0..800 {
        let found = process_state(daemon, goal_id, proc_id).await?;
        last = found["state"].as_str().unwrap_or("?").to_owned();
        if last == expected {
            return Ok(found);
        }
        sleep(Duration::from_millis(40)).await;
    }
    Err(format!("process {proc_id} did not reach {expected}, last={last}").into())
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
    for _ in 0..900 {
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

fn count_user_messages(events: &[Value]) -> usize {
    events
        .iter()
        .filter(|ev| ev["payload"]["event"] == "user_message")
        .count()
}

#[tokio::test]
async fn pending_tokens_block_followup_and_exit_never_relaunches() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let delivered = tmp.path().join("delivered");
    let pending = write_script(
        tmp.path(),
        "pending_tokens.py",
        r#"import json, pathlib, sys
marker = pathlib.Path(sys.argv[1])
sys.stdin.readline()
print(json.dumps({"type": "assistant", "message": {"id": "first", "content": [{"type": "text", "text": "over-limit"}], "usage": {"input_tokens": 8, "output_tokens": 2}}}), flush=True)
next_line = sys.stdin.readline().strip()
if next_line == "second":
    marker.write_text("second", encoding="utf-8")
print('{"type": "result", "subtype": "success", "total_cost_usd": 0.015}', flush=True)
"#,
    )?;
    let pending_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&pending),
        posix_path(&delivered)
    );
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Pending Tokens",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": pending_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": { "tokens": 5 }
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(6) {
        let texts = text_values(&transcript_all(&daemon, &gid).await?);
        let state = goal_state(&daemon, &gid).await?;
        if texts == ["over-limit"] || state["state"] == "FAILED" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    sleep(Duration::from_millis(750)).await;
    let (status, text) = send_message(&daemon, &gid, "second").await?;
    assert_eq!(
        status, 409,
        "over-budget pending tokens must block delivery: {text}"
    );
    sleep(Duration::from_millis(400)).await;
    assert!(
        !delivered.exists(),
        "over-budget root must never receive follow-up input"
    );
    let events = transcript_all(&daemon, &gid).await?;
    assert_eq!(count_user_messages(&events), 0, "{events:?}");
    let failed = wait_goal_state(&daemon, &gid, "FAILED").await?;
    assert_eq!(failed["resume_reason"], "budget_exhausted", "{failed}");

    let launches = tmp.path().join("launches");
    let crash = write_script(
        tmp.path(),
        "exit_over_budget.py",
        r#"import json, pathlib, sys
with open(pathlib.Path(sys.argv[1]), "a", encoding="utf-8") as fh:
    fh.write("started\n")
sys.stdin.readline()
print(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "usage"}], "usage": {"input_tokens": 7, "output_tokens": 3}}}), flush=True)
sys.exit(1)
"#,
    )?;
    let crash_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&crash),
        posix_path(&launches)
    );
    let crash_goal = create_goal(
        &daemon,
        json!({
            "title": "Exit Over Budget",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": crash_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": { "tokens": 5 }
        }),
    )
    .await?;
    let crash_gid = crash_goal["goal_id"]
        .as_str()
        .ok_or("missing crash gid")?
        .to_owned();
    let crash_pid = crash_goal["root_process_id"]
        .as_str()
        .ok_or("missing crash pid")?
        .to_owned();
    let crash_failed = wait_goal_state(&daemon, &crash_gid, "FAILED").await?;
    assert_eq!(
        crash_failed["resume_reason"], "budget_exhausted",
        "{crash_failed}"
    );
    let launch_count = fs::read_to_string(&launches)?
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count();
    assert_eq!(
        launch_count, 1,
        "no second generation after over-budget exit"
    );
    let procs = processes(&daemon, &crash_gid).await?;
    assert_eq!(procs.len(), 1, "{procs:?}");
    let crash_events = transcript_all(&daemon, &crash_gid).await?;
    assert!(
        crash_events.iter().all(|ev| ev["kind"] != "handoff"),
        "{crash_events:?}"
    );
    let usage = process_usage(&daemon, &crash_pid).await?;
    assert_eq!(usage["requests"], 1, "{usage}");
    assert_eq!(usage["tokens"], "10", "{usage}");
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn derived_probe_never_overwrites_root_provider_session() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let token_file = tmp.path().join("root_token.txt");
    let root_script = write_script(
        tmp.path(),
        "root_session.py",
        r#"import json, os, pathlib, sys
pathlib.Path(sys.argv[1]).write_text(os.environ.get("LOCKBAY_PROC_TOKEN", ""), encoding="utf-8")
sys.stdin.readline()
print(json.dumps({"type": "system", "subtype": "init", "session_id": "local-root"}), flush=True)
for line in sys.stdin:
    if line.strip() == "follow":
        print(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}), flush=True)
"#,
    )?;
    let probe_script = write_script(
        tmp.path(),
        "probe_session.py",
        r#"import json, sys
sys.stdin.readline()
print(json.dumps({"type": "system", "subtype": "init", "session_id": "local-child"}), flush=True)
print(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}), flush=True)
"#,
    )?;
    let trusted = trusted_scripts_env(&[&root_script, &probe_script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let root_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&root_script),
        posix_path(&token_file)
    );
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Root Session",
            "prompt": "hold",
            "preset_id": "claude",
            "custom_cmd": root_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let root_pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing root pid")?
        .to_owned();
    let _ = wait_until(|| async {
        let Ok((sid, seq)) = provider_meta(&python, &repo, &gid) else {
            return Ok(None);
        };
        Ok((sid == "local-root").then(|| json!({ "sid": sid, "seq": seq })))
    })
    .await?;
    let token = fs::read_to_string(&token_file)?;
    let before = provider_meta(&python, &repo, &gid)?;
    let headers = kernel_headers(&token);
    let borrowed: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let probe_cmd = format!("{python} -u \"{}\"", posix_path(&probe_script));
    let resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(
            &json!({
                "prompt": "probe",
                "preset_id": "claude",
                "custom_cmd": probe_cmd
            })
            .to_string(),
        ),
        &borrowed,
    )
    .await?;
    assert_eq!(resp.status, 201, "{}", resp.text);
    let child_pid = resp.json()?["process_id"]
        .as_str()
        .ok_or("missing child pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &gid, &child_pid, "REAPED").await?;
    let after = provider_meta(&python, &repo, &gid)?;
    assert_eq!(
        after, before,
        "derived probe must not overwrite root provider_session_id or confirmed_seq"
    );
    let max_seq = latest_seq(&python, &repo, &gid)?;
    assert!(
        max_seq > before.1,
        "probe frames must advance transcript without moving confirmed_seq: before={before:?} max={max_seq}"
    );
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn claude_cross_message_and_unindexed_delta_dedup() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(
        tmp.path(),
        "claude_modes.py",
        r#"import json, sys, time
mode = sys.argv[1]
sys.stdin.readline()
def emit(obj):
    print(json.dumps(obj), flush=True)
def wrapped(event):
    print(json.dumps({"type": "stream_event", "event": event}), flush=True)
if mode == "two_messages":
    for mid, text in [("msg1", "Alpha"), ("msg2", "Beta")]:
        wrapped({"type": "message_start", "message": {"id": mid}})
        wrapped({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}})
        time.sleep(0.35)
        wrapped({"type": "content_block_stop", "index": 0})
        emit({"type": "assistant", "message": {"id": mid, "content": [{"type": "text", "text": text}]}})
        wrapped({"type": "message_stop"})
elif mode == "multi_stop":
    for mid, text in [("msg-A", "Alpha"), ("msg-B", "Beta")]:
        wrapped({"type": "message_start", "message": {"id": mid}})
        wrapped({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}})
        wrapped({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}})
        time.sleep(0.35)
        wrapped({"type": "content_block_stop", "index": 0})
        wrapped({"type": "message_stop"})
        emit({"type": "assistant", "message": {"id": mid, "content": [{"type": "text", "text": text}]}})
elif mode == "unindexed":
    emit({"type": "content_block_delta", "delta": {"type": "text_delta", "text": "Alpha"}})
    time.sleep(1.1)
    emit({"type": "content_block_stop"})
    emit({"type": "content_block_delta", "delta": {"type": "text_delta", "text": "Beta"}})
    emit({"type": "content_block_stop"})
    emit({"type": "assistant", "message": {"content": [{"type": "text", "text": "Alpha"}, {"type": "text", "text": "Beta"}]}})
elif mode == "same_replay":
    for mid in ["msgA", "msgB"]:
        wrapped({"type": "message_start", "message": {"id": mid}})
        wrapped({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Same"}})
        wrapped({"type": "content_block_stop", "index": 0})
        emit({"type": "assistant", "message": {"id": mid, "content": [{"type": "text", "text": "Same"}]}})
        wrapped({"type": "message_stop"})
    emit({"type": "assistant", "message": {"id": "msgB", "content": [{"type": "text", "text": "Same"}]}})
emit({"type": "result", "subtype": "success"})
"#,
    )?;
    let daemon = Daemon::start(&repo, &data).await?;
    for mode in ["two_messages", "multi_stop"] {
        let cmd = format!("{python} -u \"{}\" {mode}", posix_path(&script));
        let goal = create_goal(
            &daemon,
            json!({
                "title": mode,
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
        let texts = text_values(&transcript_all(&daemon, &gid).await?);
        assert_eq!(texts, ["Alpha", "Beta"], "{mode}");
    }
    let unindexed_cmd = format!("{python} -u \"{}\" unindexed", posix_path(&script));
    let unindexed = create_goal(
        &daemon,
        json!({
            "title": "unindexed",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": unindexed_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let ugid = unindexed["goal_id"]
        .as_str()
        .ok_or("missing gid")?
        .to_owned();
    let upid = unindexed["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let early = wait_until(|| async {
        let texts = text_values(&transcript_all(&daemon, &ugid).await?);
        Ok((texts == ["Alpha"]).then_some(json!(texts)))
    })
    .await?;
    assert_eq!(early, json!(["Alpha"]));
    let _ = wait_process_state(&daemon, &ugid, &upid, "WAITING_INPUT").await?;
    let final_texts = text_values(&transcript_all(&daemon, &ugid).await?);
    assert_eq!(final_texts, ["Alpha", "Beta"], "unindexed");
    let replay_cmd = format!("{python} -u \"{}\" same_replay", posix_path(&script));
    let replay = create_goal(
        &daemon,
        json!({
            "title": "same_replay",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": replay_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let rgid = replay["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let rpid = replay["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &rgid, &rpid, "WAITING_INPUT").await?;
    let replay_texts = text_values(&transcript_all(&daemon, &rgid).await?);
    assert_eq!(replay_texts, ["Same", "Same"], "same_replay");
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn resume_first_ws_goal_updated_matches_http_source_metadata() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let crash = write_script(
        tmp.path(),
        "crash_source.py",
        "import sys\nsys.stdin.readline()\nsys.exit(1)\n",
    )?;
    let good = write_script(
        tmp.path(),
        "resume_target.py",
        r#"import json, sys
sys.stdin.readline()
print(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}), flush=True)
"#,
    )?;
    let daemon = Daemon::start(&repo, &data).await?;
    let source = create_goal(
        &daemon,
        json!({
            "title": "WS Source",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": format!("{python} -u \"{}\"", posix_path(&crash)),
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let source_gid = source["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let _ = wait_goal_state(&daemon, &source_gid, "FAILED").await?;
    let snap = control_snapshot(&daemon, &daemon.ws_id).await?;
    let epoch = snap["epoch"].as_str().ok_or("missing epoch")?;
    let watermark = snap["watermark"].as_str().ok_or("missing watermark")?;
    let mut ws = connect_control(&daemon, &daemon.ws_id, epoch, watermark).await?;
    let good_cmd = format!("{python} -u \"{}\"", posix_path(&good));
    let resumed = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{source_gid}/resume", daemon.ws_id),
            Some(json!({
                "title": "WS Resumed",
                "prompt": "follow",
                "preset_id": "claude",
                "custom_cmd": good_cmd,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write"
            })),
            &[("idempotency-key", "r2-ws-resume")],
        )
        .await?;
    assert_eq!(resumed.status, 201, "{}", resumed.text);
    let http_view = resumed.json()?;
    let new_gid = http_view["goal_id"]
        .as_str()
        .ok_or("missing new gid")?
        .to_owned();
    let new_pid = http_view["root_process_id"]
        .as_str()
        .ok_or("missing new pid")?
        .to_owned();
    let project = |view: &Value| {
        json!([
            view["source_goal_id"],
            view["can_resume"],
            view["resume_reason"],
            view["state"],
            view["root_process_id"],
            view["generation"]
        ])
    };
    assert_eq!(http_view["source_goal_id"], source_gid);
    assert_eq!(http_view["can_resume"], false);
    assert_eq!(http_view["resume_reason"], Value::Null);
    let ev = timeout(Duration::from_secs(15), async {
        loop {
            let ev = recv_control_event(&mut ws, "goal_updated").await?;
            if ev["payload"]["goal_id"] == new_gid {
                return Ok::<Value, Box<dyn Error>>(ev);
            }
        }
    })
    .await??;
    let ws_view = &ev["payload"];
    assert_eq!(
        project(ws_view),
        project(&http_view),
        "first WS goal_updated must match HTTP view: ws={ws_view} http={http_view}"
    );
    let listed = goal_state(&daemon, &new_gid).await?;
    assert_eq!(project(&listed), project(&http_view), "{listed}");
    let _ = wait_process_state(&daemon, &new_gid, &new_pid, "WAITING_INPUT").await?;
    daemon.stop().await?;
    Ok(())
}
