mod common;

use common::{Daemon, TestResult, init_repo, raw_http, trusted_scripts_env, ws_connect};
use futures_util::StreamExt;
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
use tokio_tungstenite::tungstenite::Message as ClientMsg;

const ORIGIN: &str = "http://127.0.0.1:5173";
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
    timeout(Duration::from_secs(25), async {
        loop {
            if let Some(value) = check().await? {
                return Ok(value);
            }
            sleep(Duration::from_millis(60)).await;
        }
    })
    .await?
}

fn read_jsonl(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect()
}

async fn wait_log_lines(path: &Path, count: usize) -> Result<Vec<Value>, Box<dyn Error>> {
    let target = path.to_path_buf();
    let value = wait_until(|| async {
        let lines = read_jsonl(&target);
        Ok((lines.len() >= count).then_some(Value::Array(lines)))
    })
    .await?;
    let arr = value.as_array().ok_or("log lines not array")?.clone();
    Ok(arr)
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
    for _ in 0..250 {
        let found = process_state(daemon, goal_id, proc_id).await?;
        last = found["state"].as_str().unwrap_or("?").to_owned();
        if last == expected {
            return Ok(found);
        }
        sleep(Duration::from_millis(30)).await;
    }
    Err(format!("process {proc_id} did not reach {expected}, last={last}").into())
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
    for _ in 0..250 {
        let found = goal_state(daemon, goal_id).await?;
        last = found["state"].as_str().unwrap_or("?").to_owned();
        if last == expected {
            return Ok(found);
        }
        sleep(Duration::from_millis(30)).await;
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
        return Err(format!("transcript status {}: {}", resp.status, resp.text).into());
    }
    resp.json()?
        .as_array()
        .cloned()
        .ok_or_else(|| "transcript not array".into())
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

fn kernel_headers(token: &str) -> Vec<(&str, String)> {
    vec![
        ("x-lockbay-client", "agent-kernel".to_owned()),
        ("authorization", format!("Bearer {token}")),
    ]
}

async fn kernel_get(
    origin: &str,
    path: &str,
    token: &str,
) -> Result<common::HttpRes, Box<dyn Error>> {
    let headers = kernel_headers(token);
    let borrowed: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
    raw_http("GET", &format!("{origin}{path}"), None, &borrowed).await
}

async fn wait_transcript_frame<F>(
    ws: &mut common::WsStream,
    predicate: F,
) -> Result<Value, Box<dyn Error>>
where
    F: Fn(&Value) -> bool,
{
    timeout(Duration::from_secs(15), async {
        loop {
            let frame = ws.next().await.ok_or("websocket closed")??;
            if let ClientMsg::Text(text) = frame {
                let val: Value = serde_json::from_str(text.as_str())?;
                if predicate(&val) {
                    return Ok(val);
                }
            }
        }
    })
    .await?
}

#[tokio::test]
async fn dual_mode_root_rotates_tokens_rejects_busy_without_consuming_handoffs() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let log = tmp.path().join("turns.jsonl");
    let script = write_script(
        tmp.path(),
        "turn_root.py",
        r#"import json, os, sys, time
log = sys.argv[1]
proc = os.environ.get("LOCKBAY_PROCESS_ID", "")
tok = os.environ.get("LOCKBAY_PROC_TOKEN", "")
gen = os.environ.get("LOCKBAY_GENERATION", "")
with open(log, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({"proc": proc, "token": tok, "gen": gen}) + "\n")
line = sys.stdin.readline().strip()
if line == "SLOW":
    time.sleep(1.4)
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let custom = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&script),
        posix_path(&log)
    );
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Dual Mode Root",
            "prompt": "turn-0",
            "preset_id": "claude",
            "custom_cmd": custom,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "max_turns": 24
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing root pid")?
        .to_owned();
    assert_eq!(goal["generation"], 1);

    let first = wait_log_lines(&log, 1).await?;
    assert_eq!(first[0]["proc"], pid);
    let tok1 = first[0]["token"]
        .as_str()
        .ok_or("missing token")?
        .to_owned();
    assert!(!tok1.is_empty());
    let idle = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
    assert_eq!(idle["generation"], 1);

    // Old execution token is revoked as soon as the logical Root becomes IdleForTurn.
    let old = kernel_get(
        &daemon.origin,
        &format!("/api/kernel/processes/{pid}/skills/lockbay.kernel"),
        &tok1,
    )
    .await?;
    assert_eq!(old.status, 401, "{}", old.text);

    // Five more clean turns keep the same logical process/generation (no handoff budget consumed).
    let mut tokens = vec![tok1];
    for turn in 1..=5 {
        let (status, text) = send_message(&daemon, &gid, &format!("turn-{turn}")).await?;
        assert_eq!(status, 200, "{text}");
        let lines = wait_log_lines(&log, tokens.len() + 1).await?;
        let latest = lines.last().ok_or("missing latest launch")?;
        assert_eq!(latest["proc"], pid);
        let tok = latest["token"].as_str().ok_or("missing new token")?;
        assert_ne!(tok, tokens[tokens.len() - 1].as_str());
        tokens.push(tok.to_owned());
        let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
    }
    let procs = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{gid}/processes", daemon.ws_id),
            None,
            &[],
        )
        .await?
        .json()?;
    let list = procs.as_array().ok_or("processes not array")?;
    assert_eq!(list.len(), 1, "logical root must stay one process row");
    assert_eq!(list[0]["generation"], 1);

    // Busy state rejects delivery before writing any success event.
    let (status, text) = send_message(&daemon, &gid, "SLOW").await?;
    assert_eq!(status, 200, "{text}");
    let _ = wait_log_lines(&log, 7).await?;
    let (busy_status, busy_text) = send_message(&daemon, &gid, "blocked-busy").await?;
    assert_eq!(busy_status, 409, "{busy_text}");
    let proc_msg = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/processes/{pid}/message", daemon.ws_id),
            Some(json!({ "content": "blocked-process-msg" })),
            &[],
        )
        .await?;
    assert_eq!(proc_msg.status, 409, "{}", proc_msg.text);
    let nul_status = send_message(&daemon, &gid, "bad\u{0}input").await;
    assert!(matches!(nul_status, Err(_) | Ok((400, _))));
    let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;

    let events = transcript_all(&daemon, &gid).await?;
    let text = serde_json::to_string(&events)?;
    assert!(!text.contains("blocked-busy"), "{text}");
    assert!(!text.contains("blocked-process-msg"), "{text}");
    assert!(!text.contains("bad\\u0000"), "{text}");
    assert!(
        events.iter().all(|ev| ev["kind"] != "handoff"),
        "clean turns must never record handoff: {text}"
    );
    let completions = events
        .iter()
        .filter(|ev| ev["kind"] == "status" && ev["payload"]["event"] == "turn_completed")
        .count();
    assert_eq!(completions, 7, "one turn_completed per completed turn");

    let final_goal = goal_state(&daemon, &gid).await?;
    assert_eq!(final_goal["state"], "ACTIVE");
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn late_root_monitor_callback_does_not_mutate_rebuilt_generation() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(
        tmp.path(),
        "late_root.py",
        r#"import json, sys, time
def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
emit({"type": "assistant", "message": {"content": [{"type": "text", "text": "ready"}]}})
for raw in sys.stdin:
    line = raw.strip()
    if line == "EXIT_LATE":
        emit({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}})
        try:
            sys.stdout.close()
        except Exception:
            pass
        time.sleep(2.0)
        sys.exit(0)
"#,
    )?;
    let custom = format!("{python} -u \"{}\"", posix_path(&script));
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Late Callback",
            "prompt": "hold",
            "preset_id": "claude",
            "custom_cmd": custom,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let old_pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let (status, text) = send_message(&daemon, &gid, "EXIT_LATE").await?;
    assert_eq!(status, 200, "{text}");
    // Wait until the result terminal line is stored (monitor is now polling exit / EOF).
    let mut saw_result = false;
    for _ in 0..120 {
        let evs = transcript_all(&daemon, &gid).await?;
        if evs.iter().any(|ev| {
            ev["process_id"] == old_pid
                && ev["kind"] == "status"
                && ev["payload"]["type"] == "result"
        }) {
            saw_result = true;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_result, "result terminal line not observed");
    // Rebuild the root while the old monitor callback is still in flight.
    let patched = daemon
        .req(
            "PATCH",
            &format!("/api/workspaces/{}/goals/{gid}/permission", daemon.ws_id),
            Some(json!({ "permission_mode": "auto", "reasoning_effort": "xhigh" })),
            &[],
        )
        .await?;
    assert_eq!(patched.status, 200, "{}", patched.text);
    let new_pid = patched.json()?["root_process_id"]
        .as_str()
        .ok_or("missing new pid")?
        .to_owned();
    assert_ne!(new_pid, old_pid);
    sleep(Duration::from_millis(300)).await;
    let new_proc = process_state(&daemon, &gid, &new_pid).await?;
    assert_eq!(new_proc["state"], "RUNNING", "{new_proc}");
    assert_eq!(new_proc["generation"], 2);
    let old_proc = process_state(&daemon, &gid, &old_pid).await?;
    assert_eq!(old_proc["state"], "REAPED", "{old_proc}");
    let events = transcript_all(&daemon, &gid).await?;
    let handoffs: Vec<&Value> = events.iter().filter(|ev| ev["kind"] == "handoff").collect();
    assert_eq!(handoffs.len(), 1, "{events:?}");
    assert_eq!(handoffs[0]["payload"]["reason"], "permission_changed");
    assert!(
        !events
            .iter()
            .any(|ev| { ev["kind"] == "status" && ev["payload"]["event"] == "turn_completed" }),
        "stale callback must not enter idle or complete a turn"
    );
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn open_ask_defers_child_reap_and_reviewer_without_verdict_fails() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    let dump = tmp.path().join("dump");
    fs::create_dir_all(&dump)?;
    init_repo(&repo)?;
    let root_script = write_script(
        tmp.path(),
        "root_hold.py",
        r#"import json, os, sys, time
dump = sys.argv[1]
pid = os.environ.get("LOCKBAY_PROCESS_ID", "")
with open(os.path.join(dump, pid + ".json"), "w", encoding="utf-8") as fh:
    json.dump({"pid": pid, "token": os.environ.get("LOCKBAY_PROC_TOKEN", "")}, fh)
for _ in sys.stdin:
    time.sleep(0.05)
"#,
    )?;
    let probe_script = write_script(
        tmp.path(),
        "probe_ask_exit.py",
        r#"import json, os, sys, urllib.request
api = os.environ.get("LOCKBAY_API_URL", "")
pid = os.environ.get("LOCKBAY_PROCESS_ID", "")
tok = os.environ.get("LOCKBAY_PROC_TOKEN", "")
req = urllib.request.Request(
    api + "/api/kernel/processes/" + pid + "/ask",
    data=json.dumps({"question": "short-lived confirmation?"}).encode(),
    headers={
        "X-Lockbay-Client": "agent-kernel",
        "Authorization": "Bearer " + tok,
        "Content-Type": "application/json",
    },
    method="POST",
)
urllib.request.urlopen(req, timeout=5).read()
sys.exit(0)
"#,
    )?;
    let reviewer_script = write_script(
        tmp.path(),
        "reviewer_no_verdict.py",
        r#"import sys
sys.stdin.readline()
sys.exit(0)
"#,
    )?;
    let flush_probe_script = write_script(
        tmp.path(),
        "probe_delta_exit.py",
        r#"import json, sys
sys.stdout.write(json.dumps({"type": "message", "role": "model", "content": "Partial", "delta": True}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let trusted = trusted_scripts_env(&[&probe_script, &reviewer_script, &flush_probe_script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let root_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&root_script),
        posix_path(&dump)
    );
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Ask and Reviewer",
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
    let env_path = dump.join(format!("{root_pid}.json"));
    let root_env = wait_until(|| async {
        let raw = fs::read_to_string(&env_path).ok();
        Ok(raw.and_then(|r| serde_json::from_str::<Value>(&r).ok()))
    })
    .await?;
    let root_tok = root_env["token"]
        .as_str()
        .ok_or("missing root token")?
        .to_owned();

    // Spawn a short-lived Probe that creates an ask and exits immediately.
    let probe_cmd = format!("{python} -u \"{}\"", posix_path(&probe_script));
    let spawn_headers = kernel_headers(&root_tok);
    let borrowed: Vec<(&str, &str)> = spawn_headers
        .iter()
        .map(|(k, v)| (*k, v.as_str()))
        .collect();
    let probe_resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(&json!({ "prompt": "p", "preset_id": "claude", "custom_cmd": probe_cmd }).to_string()),
        &borrowed,
    )
    .await?;
    assert_eq!(probe_resp.status, 201, "{}", probe_resp.text);
    let probe_pid = probe_resp.json()?["process_id"]
        .as_str()
        .ok_or("missing probe pid")?
        .to_owned();
    let ask = wait_until(|| async {
        let resp = daemon
            .req(
                "GET",
                &format!(
                    "/api/workspaces/{}/goals/{gid}/asks?open_only=true",
                    daemon.ws_id
                ),
                None,
                &[],
            )
            .await?;
        Ok(resp
            .json()
            .ok()
            .and_then(|v| v.as_array().and_then(|a| a.first().cloned())))
    })
    .await?;
    let ask_id = ask["ask_id"].as_str().ok_or("missing ask id")?.to_owned();
    assert_eq!(ask["from_process_id"], probe_pid);
    sleep(Duration::from_millis(500)).await;
    let held = process_state(&daemon, &gid, &probe_pid).await?;
    assert_eq!(
        held["state"], "WAITING_INPUT",
        "ask must defer reap: {held}"
    );
    let reply = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/asks/{ask_id}/reply", daemon.ws_id),
            Some(json!({ "answer": "confirmed" })),
            &[],
        )
        .await?;
    assert_eq!(reply.status, 200, "{}", reply.text);
    let _ = wait_process_state(&daemon, &gid, &probe_pid, "REAPED").await?;

    // Abnormal-exit Delta flush: Probe emits a Gemini delta and exits cleanly.
    let flush_cmd = format!("{python} -u \"{}\"", posix_path(&flush_probe_script));
    let flush_resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(&json!({ "prompt": "p", "preset_id": "gemini", "custom_cmd": flush_cmd }).to_string()),
        &borrowed,
    )
    .await?;
    assert_eq!(flush_resp.status, 201, "{}", flush_resp.text);
    let flush_pid = flush_resp.json()?["process_id"]
        .as_str()
        .ok_or("missing flush pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &gid, &flush_pid, "REAPED").await?;
    let flushed = wait_until(|| async {
        let events = transcript_all(&daemon, &gid).await?;
        Ok(events.into_iter().find(|ev| {
            ev["process_id"] == flush_pid
                && ev["kind"] == "text"
                && ev["payload"]["text"] == "Partial"
        }))
    })
    .await?;
    assert_eq!(flushed["payload"]["text"], "Partial");

    // Reviewer exits 0 without submitting a verdict -> never Completed/PASS.
    let reviewer_cmd = format!("{python} -u \"{}\"", posix_path(&reviewer_script));
    let review_resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/review", daemon.origin),
        Some(&json!({ "preset_id": "claude", "custom_cmd": reviewer_cmd }).to_string()),
        &borrowed,
    )
    .await?;
    assert_eq!(review_resp.status, 201, "{}", review_resp.text);
    let reviewer_pid = review_resp.json()?["process_id"]
        .as_str()
        .ok_or("missing reviewer pid")?
        .to_owned();
    let reaped = wait_process_state(&daemon, &gid, &reviewer_pid, "REAPED").await?;
    assert_eq!(
        reaped["exit_summary"], "Reviewer exited without verdict",
        "{reaped}"
    );
    let verdicts = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{gid}/verdicts", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(verdicts.json()?.as_array().map(Vec::len), Some(0));
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn delta_dedup_usage_idempotency_rounding_and_budget_gaps() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let script = write_script(
        tmp.path(),
        "provider_stream.py",
        r#"import json, os, sys
provider = sys.argv[1]
mode = sys.argv[2]
sess = os.environ.get("LOCKBAY_PROCESS_ID", "proc") + "-sess"
def emit(obj):
    obj.setdefault("session_id", sess)
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
sys.stdin.readline()
if provider == "claude":
    emit({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hel"}})
    emit({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "lo"}})
    emit({"type": "content_block_stop", "index": 0})
    emit({"type": "assistant", "message": {"id": "msg-1", "content": [{"type": "text", "text": "Hello"}], "usage": {"input_tokens": 12, "output_tokens": 8}}})
    emit({"type": "result", "subtype": "success", "total_cost_usd": 0.0123, "usage": {"input_tokens": 12, "output_tokens": 8}})
    emit({"type": "result", "subtype": "success", "total_cost_usd": 0.0123, "usage": {"input_tokens": 12, "output_tokens": 8}})
elif provider == "codex":
    emit({"type": "thread.started", "thread_id": "th-" + sess})
    emit({"type": "turn.started", "turn_id": "t-" + sess})
    emit({"type": "item.updated", "item": {"id": "i-1", "type": "agent_message", "text": "Hel"}})
    emit({"type": "item.updated", "item": {"id": "i-1", "type": "agent_message", "text": "Hello"}})
    emit({"type": "item.completed", "item": {"id": "i-1", "type": "agent_message", "text": "Hello world"}})
    emit({"type": "turn.completed", "turn_id": "t-" + sess, "usage": {"input_tokens": 10, "cached_input_tokens": 4, "output_tokens": 2}})
else:
    emit({"type": "message", "role": "model", "content": "Hel", "delta": True})
    emit({"type": "message", "role": "model", "content": "lo", "delta": True})
    emit({"type": "message", "role": "model", "content": "Hello"})
    emit({"type": "result", "status": "success", "stats": {"total_tokens": 12, "input_tokens": 8, "output_tokens": 2, "cached_tokens": 3}})
if mode == "overflow":
    emit({"type": "result", "subtype": "success", "usage": {"input_tokens": 10, "output_tokens": 0}})
sys.exit(0)
"#,
    )?;
    let cmd = |provider: &str, mode: &str| {
        format!("{python} -u \"{}\" {provider} {mode}", posix_path(&script))
    };
    let daemon = Daemon::start(&repo, &data).await?;

    // Claude: delta buffer dedup + delayed token/cost merge + replay idempotency + USD half-up minor.
    let claude = create_goal(
        &daemon,
        json!({
            "title": "Claude Usage",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd("claude", "normal"),
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": { "cost": { "currency": "USD", "minor": 50 } }
        }),
    )
    .await?;
    let claude_gid = claude["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let claude_pid = claude["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &claude_gid, &claude_pid, "WAITING_INPUT").await?;
    let usage = wait_until(|| async {
        let resp = daemon
            .req(
                "GET",
                &format!(
                    "/api/workspaces/{}/processes/{claude_pid}/usage",
                    daemon.ws_id
                ),
                None,
                &[],
            )
            .await?;
        let Ok(val) = resp.json() else {
            return Ok(None);
        };
        Ok((val["costs"]["USD"] == "1" && val["requests"] == 1).then_some(val))
    })
    .await?;
    assert_eq!(usage["tokens"], "20", "{usage}");
    assert_eq!(usage["costs"]["USD"], "1", "{usage}");
    assert_eq!(
        usage["requests"], 1,
        "replayed result must not double-settle"
    );
    let events = transcript_all(&daemon, &claude_gid).await?;
    let texts: Vec<String> = events
        .iter()
        .filter(|ev| ev["kind"] == "text")
        .filter_map(|ev| ev["payload"]["text"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(
        texts,
        vec!["Hello".to_owned()],
        "delta dedup failed: {texts:?}"
    );

    // Codex & Gemini delta protocols emit exactly one deduplicated text event.
    for (provider, expected) in [("codex", "Hello world"), ("gemini", "Hello")] {
        let goal = create_goal(
            &daemon,
            json!({
                "title": format!("{provider} Delta"),
                "prompt": "go",
                "preset_id": provider,
                "custom_cmd": cmd(provider, "normal"),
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
        let evs = transcript_all(&daemon, &gid).await?;
        let texts: Vec<String> = evs
            .iter()
            .filter(|ev| ev["kind"] == "text")
            .filter_map(|ev| ev["payload"]["text"].as_str().map(str::to_owned))
            .collect();
        assert_eq!(texts, vec![expected.to_owned()], "{provider}: {texts:?}");
    }

    // Currency mismatch stays a visible missing gap and blocks further continuation.
    let euro_goal = create_goal(
        &daemon,
        json!({
            "title": "Currency Mismatch",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd("claude", "normal"),
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": { "cost": { "currency": "EUR", "minor": 50 } }
        }),
    )
    .await?;
    let euro_gid = euro_goal["goal_id"]
        .as_str()
        .ok_or("missing gid")?
        .to_owned();
    let euro_pid = euro_goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &euro_gid, &euro_pid, "WAITING_INPUT").await?;
    let euro_usage = wait_until(|| async {
        let resp = daemon
            .req(
                "GET",
                &format!(
                    "/api/workspaces/{}/processes/{euro_pid}/usage",
                    daemon.ws_id
                ),
                None,
                &[],
            )
            .await?;
        let Ok(val) = resp.json() else {
            return Ok(None);
        };
        Ok((val["missing_cost"].as_i64().unwrap_or(0) >= 1).then_some(val))
    })
    .await?;
    assert!(
        euro_usage["costs"]
            .as_object()
            .is_none_or(|m| m.get("USD").is_none()),
        "mismatched currency must not fabricate USD cost: {euro_usage}"
    );
    let (pending_status, pending_text) = send_message(&daemon, &euro_gid, "next").await?;
    assert_eq!(pending_status, 409, "{pending_text}");
    assert!(
        pending_text.contains("settlement pending"),
        "{pending_text}"
    );

    // Budget exhaustion kills the goal and blocks both continue and resumable budget.
    let limited = create_goal(
        &daemon,
        json!({
            "title": "Limited Usage",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd("claude", "overflow"),
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": { "tokens": 15 }
        }),
    )
    .await?;
    let limited_gid = limited["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let failed = wait_goal_state(&daemon, &limited_gid, "FAILED").await?;
    assert_eq!(failed["can_resume"], false, "{failed}");
    assert_eq!(failed["resume_reason"], "budget_exhausted", "{failed}");
    let (limited_status, limited_text) = send_message(&daemon, &limited_gid, "again").await?;
    assert_eq!(limited_status, 409, "{limited_text}");
    let resume_resp = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/goals/{limited_gid}/resume",
                daemon.ws_id
            ),
            Some(json!({ "title": "Blocked Resume", "prompt": "retry" })),
            &[],
        )
        .await?;
    assert_eq!(resume_resp.status, 409, "{}", resume_resp.text);
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn resume_creates_related_goal_with_idempotency_and_revalidates() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let crash = write_script(
        tmp.path(),
        "crash_root.py",
        "import sys\nsys.stdin.readline()\nsys.exit(1)\n",
    )?;
    let good = write_script(
        tmp.path(),
        "good_root.py",
        r#"import json, sys
sys.stdin.readline()
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let crash_cmd = format!("{python} -u \"{}\"", posix_path(&crash));
    let good_cmd = format!("{python} -u \"{}\"", posix_path(&good));
    let daemon = Daemon::start(&repo, &data).await?;

    // Crash until auto-handoff generations are exhausted -> FAILED (resumable transient crash).
    let source = create_goal(
        &daemon,
        json!({
            "title": "Crash Source",
            "prompt": "original",
            "preset_id": "claude",
            "custom_cmd": crash_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "max_turns": 7,
            "context_threshold_pct": 65
        }),
    )
    .await?;
    let source_gid = source["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let failed = wait_goal_state(&daemon, &source_gid, "FAILED").await?;
    assert_eq!(failed["can_resume"], true, "{failed}");
    assert_eq!(
        failed["resume_reason"], "transient_process_crash",
        "{failed}"
    );

    // Escalation and missing config are rejected before mutation.
    let escalate = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{source_gid}/resume", daemon.ws_id),
            Some(json!({
                "title": "Escalate",
                "prompt": "p",
                "preset_id": "claude",
                "custom_cmd": good_cmd,
                "permission_mode": "full_access",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert_eq!(escalate.status, 409, "{}", escalate.text);
    let missing_cfg = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{source_gid}/resume", daemon.ws_id),
            Some(json!({ "title": "No Command", "prompt": "p", "preset_id": "custom" })),
            &[],
        )
        .await?;
    assert_eq!(missing_cfg.status, 409, "{}", missing_cfg.text);

    // Successful resume -> 201 new related Goal, source stays FAILED and immutable.
    let resume_body = json!({
        "title": "Resumed Goal",
        "prompt": "continue from context",
        "preset_id": "claude",
        "custom_cmd": good_cmd,
        "permission_mode": "auto",
        "isolation_mode": "shared_read_write"
    });
    let resumed = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{source_gid}/resume", daemon.ws_id),
            Some(resume_body.clone()),
            &[("idempotency-key", "resume-key-1")],
        )
        .await?;
    assert_eq!(resumed.status, 201, "{}", resumed.text);
    assert_eq!(
        resumed
            .headers
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let new_goal = resumed.json()?;
    let new_gid = new_goal["goal_id"]
        .as_str()
        .ok_or("missing new gid")?
        .to_owned();
    assert_ne!(new_gid, source_gid);
    assert_eq!(new_goal["source_goal_id"], source_gid);
    assert_eq!(new_goal["state"], "ACTIVE");
    let source_after = goal_state(&daemon, &source_gid).await?;
    assert_eq!(source_after["state"], "FAILED");
    assert_eq!(source_after["title"], "Crash Source");

    // Idempotent replay returns the same related goal without extra creation.
    let replay = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{source_gid}/resume", daemon.ws_id),
            Some(resume_body.clone()),
            &[("idempotency-key", "resume-key-1")],
        )
        .await?;
    assert_eq!(replay.status, 201, "{}", replay.text);
    assert_eq!(replay.json()?["goal_id"], new_gid);
    assert_eq!(replay.json()?["source_goal_id"], source_gid);

    // Same idempotency key against a different source is a conflict.
    let active = create_goal(
        &daemon,
        json!({
            "title": "Other Goal",
            "prompt": "hold",
            "preset_id": "claude",
            "custom_cmd": good_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let other_gid = active["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let conflict_key = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{other_gid}/resume", daemon.ws_id),
            Some(resume_body.clone()),
            &[("idempotency-key", "resume-key-1")],
        )
        .await?;
    assert_eq!(conflict_key.status, 409, "{}", conflict_key.text);

    // Active goals and cancelled goals cannot be resumed; missing goal is 404.
    let active_resume = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{other_gid}/resume", daemon.ws_id),
            Some(resume_body.clone()),
            &[],
        )
        .await?;
    assert_eq!(active_resume.status, 409, "{}", active_resume.text);
    let cancelled = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{other_gid}/cancel", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(cancelled.status, 200, "{}", cancelled.text);
    let cancelled_resume = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{other_gid}/resume", daemon.ws_id),
            Some(resume_body.clone()),
            &[],
        )
        .await?;
    assert_eq!(cancelled_resume.status, 409, "{}", cancelled_resume.text);
    let missing = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/goals/goal-doesnotexist/resume",
                daemon.ws_id
            ),
            Some(resume_body.clone()),
            &[],
        )
        .await?;
    assert_eq!(missing.status, 404, "{}", missing.text);

    // Startup rollback: invalid executable fails without leaving an ACTIVE goal or touching source.
    let before_resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(before_resp.status, 200, "{}", before_resp.text);
    let before_goals = before_resp.json()?;
    let before_arr = before_goals.as_array().ok_or("before goals not array")?;
    let before_active = before_arr.iter().filter(|g| g["state"] == "ACTIVE").count();
    let rollback = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{source_gid}/resume", daemon.ws_id),
            Some(json!({
                "title": "Broken Start",
                "prompt": "p",
                "preset_id": "custom",
                "custom_cmd": "definitely-not-a-real-executable-xyz --flag"
            })),
            &[("idempotency-key", "resume-key-rollback")],
        )
        .await?;
    assert!(
        rollback.status >= 400,
        "{} {}",
        rollback.status,
        rollback.text
    );
    let after_resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(after_resp.status, 200, "{}", after_resp.text);
    let after_goals = after_resp.json()?;
    let after_arr = after_goals.as_array().ok_or("after goals not array")?;
    let after_active = after_arr.iter().filter(|g| g["state"] == "ACTIVE").count();
    assert_eq!(
        after_active, before_active,
        "rollback must not leave ACTIVE goal"
    );
    assert_eq!(goal_state(&daemon, &source_gid).await?["state"], "FAILED");

    // Budget revalidation: remaining budget is carried into the new related goal.
    let usage_script = write_script(
        tmp.path(),
        "usage_crash.py",
        r#"import json, os, sys
marker = sys.argv[1]
if not os.path.exists(marker):
    open(marker, "w", encoding="utf-8").close()
    sys.stdout.write(json.dumps({"type": "usage", "tokens": 30}) + "\n")
    sys.stdout.flush()
sys.stdin.readline()
sys.exit(1)
"#,
    )?;
    let usage_marker = tmp.path().join("usage_marker");
    let usage_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&usage_script),
        posix_path(&usage_marker)
    );
    let budget_source = create_goal(
        &daemon,
        json!({
            "title": "Budgeted Crash",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": usage_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": { "tokens": 100 }
        }),
    )
    .await?;
    let budget_gid = budget_source["goal_id"]
        .as_str()
        .ok_or("missing gid")?
        .to_owned();
    let _ = wait_goal_state(&daemon, &budget_gid, "FAILED").await?;
    let budget_resumed = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{budget_gid}/resume", daemon.ws_id),
            Some(json!({
                "title": "Remaining Budget",
                "prompt": "retry",
                "preset_id": "claude",
                "custom_cmd": good_cmd
            })),
            &[("idempotency-key", "resume-key-budget")],
        )
        .await?;
    assert_eq!(budget_resumed.status, 201, "{}", budget_resumed.text);
    let budget_view = budget_resumed.json()?;
    assert_eq!(budget_view["source_goal_id"], budget_gid);
    assert_eq!(budget_view["usage_limits"]["tokens"], 70, "{budget_view}");

    // Budget-exhausted goals are explicitly non-resumable.
    let usage_bomb = write_script(
        tmp.path(),
        "usage_root.py",
        r#"import json, sys
sys.stdin.readline()
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 10, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let usage_cmd = format!("{python} -u \"{}\"", posix_path(&usage_bomb));
    let exhausted = create_goal(
        &daemon,
        json!({
            "title": "Exhausted Source",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": usage_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": { "tokens": 5 }
        }),
    )
    .await?;
    let exhausted_gid = exhausted["goal_id"]
        .as_str()
        .ok_or("missing gid")?
        .to_owned();
    let _ = wait_goal_state(&daemon, &exhausted_gid, "FAILED").await?;
    let blocked = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/goals/{exhausted_gid}/resume",
                daemon.ws_id
            ),
            Some(json!({
                "title": "No Budget",
                "prompt": "retry",
                "preset_id": "claude",
                "custom_cmd": good_cmd
            })),
            &[],
        )
        .await?;
    assert_eq!(blocked.status, 409, "{}", blocked.text);

    // Delayed workspace reopen: closing the workspace then resuming reopens it on demand.
    let closed = daemon
        .req(
            "DELETE",
            &format!("/api/workspaces/{}", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert!(closed.status < 400, "{} {}", closed.status, closed.text);
    let reopened = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{source_gid}/resume", daemon.ws_id),
            Some(resume_body.clone()),
            &[("idempotency-key", "resume-after-close")],
        )
        .await?;
    assert_eq!(reopened.status, 201, "{}", reopened.text);
    assert_eq!(reopened.json()?["source_goal_id"], source_gid);

    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn private_process_logs_survive_restart_and_proc_channels_reclaim() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    let dump = tmp.path().join("dump");
    fs::create_dir_all(&dump)?;
    init_repo(&repo)?;
    let echo = write_script(
        tmp.path(),
        "echo_root.py",
        r#"import json, sys
sys.stdin.readline()
sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "logline-one Bearer secretlogtoken"}]}}) + "\n")
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let echo_cmd = format!("{python} -u \"{}\"", posix_path(&echo));
    let quick = write_script(
        tmp.path(),
        "child_quick.py",
        "import sys\nsys.stdin.readline()\nsys.exit(0)\n",
    )?;
    let quick_cmd = format!("{python} -u \"{}\"", posix_path(&quick));
    let trusted = trusted_scripts_env(&[&quick]);
    let mut daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Log Persist",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": echo_cmd,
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
    let log_resp = wait_until(|| async {
        let resp = daemon
            .req(
                "GET",
                &format!("/api/workspaces/{}/processes/{pid}/log", daemon.ws_id),
                None,
                &[],
            )
            .await?;
        let Ok(val) = resp.json() else {
            return Ok(None);
        };
        Ok(val["content"]
            .as_str()
            .is_some_and(|s| s.contains("logline-one"))
            .then_some(val))
    })
    .await?;
    let content = log_resp["content"].as_str().ok_or("missing content")?;
    assert!(content.contains("[REDACTED]"), "{content}");
    assert!(!content.contains("secretlogtoken"), "{content}");
    let log_dir = data.join("process-logs");
    assert!(log_dir.is_dir(), "private process log root missing");
    let file = log_dir
        .join(&daemon.ws_id)
        .join(&gid)
        .join(format!("{pid}.log"));
    let raw = fs::read_to_string(&file)?;
    assert!(raw.contains("logline-one"), "log file not persisted");
    assert!(!raw.contains("secretlogtoken"));
    let review_resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/processes/{pid}/review", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(review_resp.status, 200, "{}", review_resp.text);

    // Restart on the same data dir must still serve the private log.
    let ws_id = daemon.ws_id.clone();
    daemon.stop().await?;
    sleep(Duration::from_millis(250)).await;
    daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let restarted = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{ws_id}/processes/{pid}/log"),
            None,
            &[],
        )
        .await?;
    assert_eq!(restarted.status, 200, "{}", restarted.text);
    let restarted_text = restarted.json()?;
    assert!(
        restarted_text["content"]
            .as_str()
            .is_some_and(|s| s.contains("logline-one") && s.contains("[REDACTED]")),
        "{restarted_text}"
    );

    // Spawn >128 short-lived children over the same daemon: ended unsubscribed proc-* channels reclaim.
    let holder = write_script(
        tmp.path(),
        "hold_dump.py",
        r#"import json, os, sys, time
dump = sys.argv[1]
with open(os.path.join(dump, "hold.json"), "w", encoding="utf-8") as fh:
    json.dump({"pid": os.environ.get("LOCKBAY_PROCESS_ID", ""), "token": os.environ.get("LOCKBAY_PROC_TOKEN", "")}, fh)
for _ in sys.stdin:
    time.sleep(0.05)
"#,
    )?;
    let holder_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&holder),
        posix_path(&dump)
    );
    let fresh = create_goal(
        &daemon,
        json!({
            "title": "Channel Reclaim Root",
            "prompt": "hold",
            "preset_id": "claude",
            "custom_cmd": holder_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let fresh_gid = fresh["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let fresh_pid = fresh["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let env_path = dump.join("hold.json");
    let root_env = wait_until(|| async {
        Ok(fs::read_to_string(&env_path)
            .ok()
            .and_then(|r| serde_json::from_str::<Value>(&r).ok()))
    })
    .await?;
    assert_eq!(root_env["pid"], fresh_pid);
    let root_tok = root_env["token"]
        .as_str()
        .ok_or("missing root token")?
        .to_owned();

    // Keep a manual agent-* terminal channel subscribed while proc channels churn.
    let ticket = daemon.ws_ticket().await?;
    let mut manual_ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/terminal/{}/agent-1?ticket={ticket}",
            daemon.ws_id
        )),
        ORIGIN,
    )
    .await?;
    let headers = kernel_headers(&root_tok);
    let borrowed: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
    for index in 0..130 {
        let resp = raw_http(
            "POST",
            &format!("{}/api/kernel/processes/{fresh_pid}/probe", daemon.origin),
            Some(
                &json!({ "prompt": "p", "preset_id": "claude", "custom_cmd": quick_cmd })
                    .to_string(),
            ),
            &borrowed,
        )
        .await?;
        assert_eq!(resp.status, 201, "probe {index}: {}", resp.text);
        let child_pid = resp.json()?["process_id"]
            .as_str()
            .ok_or("missing child pid")?
            .to_owned();
        let _ = wait_process_state(&daemon, &fresh_gid, &child_pid, "REAPED").await?;
    }
    assert!(
        timeout(Duration::from_millis(120), manual_ws.next())
            .await
            .is_err(),
        "manual agent terminal channel must stay open"
    );
    drop(manual_ws);
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn transcript_reverse_paging_no_store_and_ws_high_water() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let many = write_script(
        tmp.path(),
        "many_root.py",
        r#"import json, sys
sys.stdin.readline()
for i in range(6):
    sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": f"msg-{i}"}]}}) + "\n")
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let many_cmd = format!("{python} -u \"{}\"", posix_path(&many));
    let live = write_script(
        tmp.path(),
        "live_root.py",
        r#"import json, sys
def emit(text):
    sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}}) + "\n")
    sys.stdout.flush()
emit("ready")
for raw in sys.stdin:
    line = raw.strip()
    if line == "one":
        emit("live-one")
"#,
    )?;
    let live_cmd = format!("{python} -u \"{}\"", posix_path(&live));
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Paging",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": many_cmd,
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

    let all_resp = daemon
        .req(
            "GET",
            &format!(
                "/api/workspaces/{}/goals/{gid}/transcript?after_seq=0&limit=500",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?;
    assert_eq!(
        all_resp
            .headers
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let all = all_resp.json()?;
    let all_arr = all.as_array().ok_or("transcript not array")?;
    assert!(
        all_arr.len() >= 7,
        "expected >=7 events, got {}",
        all_arr.len()
    );
    let seqs: Vec<i64> = all_arr.iter().filter_map(|ev| ev["seq"].as_i64()).collect();
    assert!(
        seqs.windows(2).all(|w| w[0] < w[1]),
        "not ascending: {seqs:?}"
    );
    let max_seq = *seqs.last().ok_or("empty seqs")?;

    let base = format!("/api/workspaces/{}/goals/{gid}/transcript", daemon.ws_id);
    let tail = daemon
        .req("GET", &format!("{base}?tail=true&limit=2"), None, &[])
        .await?;
    assert_eq!(tail.status, 200, "{}", tail.text);
    let tail_arr = tail.json()?;
    assert_eq!(tail_arr.as_array().map(Vec::len), Some(2));
    assert_eq!(tail_arr[1]["seq"], max_seq);

    let before_seq = tail_arr[0]["seq"].as_i64().ok_or("missing seq")?;
    let before = daemon
        .req(
            "GET",
            &format!("{base}?before_seq={before_seq}&limit=2"),
            None,
            &[],
        )
        .await?;
    assert_eq!(before.status, 200, "{}", before.text);
    let before_arr = before.json()?;
    let before_vec = before_arr.as_array().ok_or("before not array")?;
    assert_eq!(before_vec.len(), 2);
    assert!(
        before_vec
            .iter()
            .all(|ev| ev["seq"].as_i64().unwrap_or(i64::MAX) < before_seq)
    );
    assert!(before_vec[0]["seq"].as_i64() < before_vec[1]["seq"].as_i64());

    // after_seq stays compatible and returns an ascending array.
    let after = daemon
        .req("GET", &format!("{base}?after_seq=0&limit=3"), None, &[])
        .await?;
    assert_eq!(after.status, 200, "{}", after.text);
    assert_eq!(after.json()?.as_array().map(Vec::len), Some(3));

    for bad in [
        format!("{base}?tail=true&after_seq=0"),
        format!("{base}?tail=true&before_seq=3"),
        format!("{base}?after_seq=0&before_seq=3"),
        format!("{base}?before_seq=0"),
    ] {
        let resp = daemon.req("GET", &bad, None, &[]).await?;
        assert_eq!(resp.status, 400, "{bad}: {}", resp.text);
        assert_eq!(
            resp.headers
                .get("cache-control")
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
    }
    let clamped = daemon
        .req("GET", &format!("{base}?tail=true&limit=9999"), None, &[])
        .await?;
    assert_eq!(clamped.status, 200);
    assert!(clamped.json()?.as_array().is_some_and(|a| a.len() <= 500));

    // Strict byte budget: the first oversized event becomes a metadata-preserving summary and
    // the page stays within 1 MiB so forward/backward cursors can still advance past it.
    let big = write_script(
        tmp.path(),
        "big_root.py",
        r#"import json, sys
sys.stdin.readline()
sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "B" * 1100000}]}}) + "\n")
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
    )?;
    let big_cmd = format!("{python} -u \"{}\"", posix_path(&big));
    let big_goal = create_goal(
        &daemon,
        json!({
            "title": "Big Payload",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": big_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let big_gid = big_goal["goal_id"]
        .as_str()
        .ok_or("missing gid")?
        .to_owned();
    let big_pid = big_goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &big_gid, &big_pid, "WAITING_INPUT").await?;
    let big_base = format!(
        "/api/workspaces/{}/goals/{big_gid}/transcript",
        daemon.ws_id
    );
    let big_after = daemon
        .req(
            "GET",
            &format!("{big_base}?after_seq=0&limit=10"),
            None,
            &[],
        )
        .await?;
    assert_eq!(big_after.status, 200, "{}", big_after.text);
    assert!(
        big_after.text.len() <= 1_048_576,
        "page must stay within 1 MiB: {}",
        big_after.text.len()
    );
    let big_after_page = big_after.json()?;
    let big_after_arr = big_after_page.as_array().ok_or("big after not array")?;
    assert!(
        !big_after_arr.is_empty(),
        "oversized first event must yield a truncation summary, not stall paging"
    );
    assert_eq!(big_after_arr[0]["seq"], 1, "{big_after_page}");
    assert_eq!(big_after_arr[0]["kind"], "text", "{big_after_page}");
    assert_eq!(big_after_arr[0]["process_id"], big_pid);
    assert!(
        big_after_arr[0]["payload"]["text"]
            .as_str()
            .is_some_and(|text| text.contains("truncated transcript event")),
        "{big_after_page}"
    );
    let big_after_seqs: Vec<i64> = big_after_arr
        .iter()
        .filter_map(|ev| ev["seq"].as_i64())
        .collect();
    assert!(
        big_after_seqs.windows(2).all(|w| w[0] < w[1]),
        "{big_after_seqs:?}"
    );
    assert!(
        big_after_seqs.contains(&2),
        "page should continue with later events: {big_after_seqs:?}"
    );
    let big_tail = daemon
        .req("GET", &format!("{big_base}?tail=true&limit=3"), None, &[])
        .await?;
    assert_eq!(big_tail.status, 200, "{}", big_tail.text);
    let big_page = big_tail.json()?;
    let big_arr = big_page.as_array().ok_or("big tail not array")?;
    assert_eq!(
        big_arr.len(),
        2,
        "oversized event must be dropped from page"
    );
    assert!(big_arr.iter().all(|ev| ev["seq"] != 1));
    let small_tail = daemon
        .req("GET", &format!("{big_base}?tail=true&limit=1"), None, &[])
        .await?;
    assert_eq!(small_tail.status, 200, "{}", small_tail.text);
    assert_eq!(small_tail.json()?.as_array().map(Vec::len), Some(1));

    // WS high-water replay: stored ready event is replayed, then live broadcast continues.
    let live_goal = create_goal(
        &daemon,
        json!({
            "title": "Live WS",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": live_cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write"
        }),
    )
    .await?;
    let live_gid = live_goal["goal_id"]
        .as_str()
        .ok_or("missing gid")?
        .to_owned();
    let live_pid = live_goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_until(|| async {
        let evs = transcript_all(&daemon, &live_gid).await?;
        Ok(evs.into_iter().find(|ev| {
            ev["process_id"] == live_pid && ev["kind"] == "text" && ev["payload"]["text"] == "ready"
        }))
    })
    .await?;
    let ticket = daemon.ws_ticket().await?;
    let mut ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/transcript/{}/{live_gid}?after_seq=0&ticket={ticket}",
            daemon.ws_id
        )),
        ORIGIN,
    )
    .await?;
    let ready = wait_transcript_frame(&mut ws, |v| {
        v["process_id"] == live_pid && v["payload"]["text"] == "ready"
    })
    .await?;
    let seq_ready = ready["seq"].as_i64().ok_or("missing seq")?;
    let (status, text) = send_message(&daemon, &live_gid, "one").await?;
    assert_eq!(status, 200, "{text}");
    let live_ev = wait_transcript_frame(&mut ws, |v| {
        v["process_id"] == live_pid && v["payload"]["text"] == "live-one"
    })
    .await?;
    assert_eq!(live_ev["seq"].as_i64(), Some(seq_ready + 2));
    drop(ws);
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn provider_diagnostics_endpoint_is_independent_and_legacy_schema_is_frozen() -> TestResult {
    let _serial = SERIAL.lock().await;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let daemon = Daemon::start(&repo, &data).await?;
    let legacy = daemon.req("GET", "/api/diagnostics", None, &[]).await?;
    assert_eq!(legacy.status, 200, "{}", legacy.text);
    assert_eq!(
        legacy
            .headers
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let legacy_json = legacy.json()?;
    let keys: Vec<&str> = legacy_json
        .as_object()
        .map(|obj| obj.keys().map(String::as_str).collect())
        .unwrap_or_default();
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        vec![
            "active_goals_count",
            "active_processes_count",
            "cli_crash_log",
            "crash_log",
            "effective_worktree_ttl_ms",
            "listen_address",
            "log_filename_pattern",
            "log_format",
            "log_level",
            "log_retention",
            "logs_dir",
            "memory_enabled",
            "memory_max_bytes",
            "startup_worktree_ttl_ms",
        ]
    );
    assert!(legacy_json.get("providers").is_none());

    let providers = daemon
        .req("GET", "/api/diagnostics/providers", None, &[])
        .await?;
    assert_eq!(providers.status, 200, "{}", providers.text);
    assert_eq!(
        providers
            .headers
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let first = providers.json()?;
    assert_eq!(first["schema_version"], 1);
    let list = first["providers"].as_array().ok_or("providers not array")?;
    assert_eq!(list.len(), 3);
    let names: Vec<&str> = list.iter().filter_map(|p| p["provider"].as_str()).collect();
    assert_eq!(names, vec!["claude", "codex", "gemini"]);
    for provider in list {
        assert!(provider["available"].is_boolean());
        assert!(provider["version"].is_null() || provider["version"].is_string());
        assert!(provider["supported_modes"].is_array());
        let cells = provider["capabilities"]
            .as_array()
            .ok_or("capabilities not array")?;
        assert_eq!(cells.len(), 8);
        for cell in cells {
            assert!(cell["scenario"].is_string());
            assert!(cell["supported"].is_boolean());
            assert!(cell["reason"].is_null() || cell["reason"].is_string());
        }
        assert!(provider["unsupported_reasons"].is_array());
    }
    let text = serde_json::to_string(&first)?;
    assert!(!text.contains("PATH"), "raw env leaked: {text}");
    assert!(!text.contains("C:\\\\"), "raw path leaked: {text}");
    let second = daemon
        .req("GET", "/api/diagnostics/providers", None, &[])
        .await?;
    assert_eq!(second.json()?, first);
    daemon.stop().await?;
    Ok(())
}

async fn process_usage_for(daemon: &Daemon, pid: &str) -> Result<Value, Box<dyn Error>> {
    let resp = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/processes/{pid}/usage", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    if resp.status != 200 {
        return Err(format!("usage {}: {}", resp.status, resp.text).into());
    }
    resp.json()
}

#[tokio::test]
async fn missing_first_turn_records_gap_and_blocks_root_relaunch() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let marker = tmp.path().join("count");
    let src = write_script(
        tmp.path(),
        "missing_first.py",
        r#"import pathlib,sys
p=pathlib.Path(sys.argv[1])
sys.stdin.readline()
with p.open('a') as out: out.write('start\n')
if len(p.read_text().splitlines())==1: sys.exit(1)
"#,
    )?;
    let cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&src),
        posix_path(&marker)
    );
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Missing first turn",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": {"tokens": 50}
        }),
    )
    .await?;
    let pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    for _ in 0..50 {
        if fs::read_to_string(&marker)
            .unwrap_or_default()
            .lines()
            .count()
            >= 2
        {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let launches = fs::read_to_string(&marker)?.lines().count();
    let usage = process_usage_for(&daemon, &pid).await?;
    assert_eq!(usage["missing_tokens"], 1, "{usage}");
    assert_eq!(
        launches, 1,
        "new root received prompt despite missing limited tokens"
    );
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn missing_second_turn_settles_gap_and_blocks_handoff() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let marker = tmp.path().join("count");
    let src = write_script(
        tmp.path(),
        "missing_second.py",
        r#"import json,pathlib,sys
p=pathlib.Path(sys.argv[1]);sys.stdin.readline()
with p.open('a') as out: out.write('start\n')
n=len(p.read_text().splitlines())
if n==1: print(json.dumps({'type':'result','usage':{'total_tokens':9},'cost_minor':2}),flush=True)
elif n==2: sys.exit(1)
"#,
    )?;
    let cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&src),
        posix_path(&marker)
    );
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Missing second turn",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": {"tokens": 50}
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let _ = wait_process_state(&daemon, &gid, &pid, "WAITING_INPUT").await?;
    let (status, text) = send_message(&daemon, &gid, "second").await?;
    assert_eq!(status, 200, "{text}");
    for _ in 0..50 {
        if fs::read_to_string(&marker)
            .unwrap_or_default()
            .lines()
            .count()
            >= 3
        {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let launches = fs::read_to_string(&marker)?.lines().count();
    let usage = process_usage_for(&daemon, &pid).await?;
    assert_eq!(
        (
            usage["requests"].as_i64(),
            usage["missing_tokens"].as_i64(),
            launches
        ),
        (Some(2), Some(1), 2)
    );
    daemon.stop().await?;
    Ok(())
}

async fn goal_processes(daemon: &Daemon, goal_id: &str) -> Result<Vec<Value>, Box<dyn Error>> {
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

#[tokio::test]
async fn later_turn_after_crash_records_gap_and_never_relaunches() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let marker = tmp.path().join("count");
    let src = write_script(
        tmp.path(),
        "later_turn_after_crash.py",
        r#"import json,pathlib,sys,time
p=pathlib.Path(sys.argv[1]); line=sys.stdin.readline()
if not line: sys.exit(2)
with p.open('a') as out: out.write('start\n')
n=len(p.read_text().splitlines())
if n==1:
 print(json.dumps({'type':'usage','tokens':3,'cost_minor':1}),flush=True)
 sys.exit(1)
elif n==2: print(json.dumps({'type':'result','usage':{'total_tokens':9},'cost_minor':2}),flush=True)
elif n==3: sys.exit(1)
else: time.sleep(8)
"#,
    )?;
    let cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&src),
        posix_path(&marker)
    );
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Missing after crash",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": {"tokens": 50}
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let first = goal["root_process_id"]
        .as_str()
        .ok_or("missing pid")?
        .to_owned();
    let mut pid = String::new();
    for _ in 0..120 {
        let procs = goal_processes(&daemon, &gid).await?;
        if let Some(next) = procs
            .iter()
            .find(|p| p["process_id"] != first && p["state"] == "WAITING_INPUT")
        {
            pid = next["process_id"]
                .as_str()
                .ok_or("missing retry pid")?
                .to_owned();
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(!pid.is_empty(), "retry never became idle");
    let before = process_usage_for(&daemon, &pid).await?;
    assert_eq!(before["tokens"], "9", "{before}");
    let (status, text) = send_message(&daemon, &gid, "new user turn").await?;
    assert_eq!(status, 200, "{text}");
    for _ in 0..60 {
        if fs::read_to_string(&marker)?.lines().count() >= 4 {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let launches = fs::read_to_string(&marker)?.lines().count();
    let usage = process_usage_for(&daemon, &pid).await?;
    assert_eq!(
        (
            usage["requests"].as_i64(),
            usage["missing_tokens"].as_i64(),
            launches
        ),
        (Some(2), Some(1), 3),
        "{usage}"
    );
    assert_eq!(goal_processes(&daemon, &gid).await?.len(), 2);
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn metering_persist_failure_fails_goal_without_relaunch() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let marker = tmp.path().join("count");
    let src = write_script(
        tmp.path(),
        "meter_write_fail.py",
        r#"import pathlib,sys,time,sqlite3
p=pathlib.Path(sys.argv[1]); line=sys.stdin.readline()
if not line: sys.exit(2)
if not p.exists():
 repo=pathlib.Path(sys.argv[2]); db=next(repo/s/'blackboard.db' for s in ('.harness','.lockbay') if (repo/s/'blackboard.db').is_file())
 c=sqlite3.connect(db);c.execute("CREATE TRIGGER r2_write_failure BEFORE INSERT ON process_meter_requests BEGIN SELECT RAISE(FAIL,'r2 write failure'); END;");c.commit();c.close()
 p.write_text('insert failure armed\n');sys.exit(1)
with p.open('a') as out: out.write('next\n')
time.sleep(8)
"#,
    )?;
    let cmd = format!(
        "{python} -u \"{}\" \"{}\" \"{}\"",
        posix_path(&src),
        posix_path(&marker),
        posix_path(&repo)
    );
    let daemon = Daemon::start(&repo, &data).await?;
    let goal = create_goal(
        &daemon,
        json!({
            "title": "Missing DB error",
            "prompt": "go",
            "preset_id": "claude",
            "custom_cmd": cmd,
            "permission_mode": "auto",
            "isolation_mode": "shared_read_write",
            "usage_limits": {"tokens": 50}
        }),
    )
    .await?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let failed = wait_goal_state(&daemon, &gid, "FAILED").await?;
    assert_eq!(failed["resume_reason"], "usage_metering_failed", "{failed}");
    assert_eq!(failed["can_resume"], false, "{failed}");
    sleep(Duration::from_millis(300)).await;
    let marker_text = fs::read_to_string(&marker)?;
    assert!(marker_text.starts_with("insert failure armed"));
    assert_eq!(marker_text.lines().count(), 1, "{marker_text:?}");
    assert_eq!(goal_processes(&daemon, &gid).await?.len(), 1);
    daemon.stop().await?;
    Ok(())
}

async fn wait_provider_session(
    python: &str,
    repo: &Path,
    goal_id: &str,
) -> Result<(), Box<dyn Error>> {
    let db = [".harness/blackboard.db", ".lockbay/blackboard.db"]
        .into_iter()
        .map(|rel| repo.join(rel))
        .find(|path| path.is_file())
        .ok_or("board database missing")?;
    let db_str = db.to_string_lossy().into_owned();
    let sql = format!(
        "SELECT COALESCE(provider_session_id,'') FROM agent_session_meta WHERE goal_id='{goal_id}'"
    );
    let code = "import sqlite3,sys\nc=sqlite3.connect(sys.argv[1], timeout=10)\nr=c.execute(sys.argv[2]).fetchone()\nprint('' if r is None or r[0] is None else r[0])";
    for _ in 0..200 {
        let out = Command::new(python)
            .args(["-c", code, db_str.as_str(), sql.as_str()])
            .output()?;
        if out.status.success() && String::from_utf8_lossy(&out.stdout).trim() == "local-root" {
            return Ok(());
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err("provider session did not appear".into())
}

#[tokio::test]
async fn child_metering_persist_failure_fails_goal_without_relaunch() -> TestResult {
    let _serial = SERIAL.lock().await;
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let token_file = tmp.path().join("root_token.txt");
    let root_script = write_script(
        tmp.path(),
        "child_fail_root.py",
        r#"import json, os, pathlib, sys
pathlib.Path(sys.argv[1]).write_text(os.environ.get("LOCKBAY_PROC_TOKEN", ""), encoding="utf-8")
sys.stdin.readline()
print(json.dumps({"type": "system", "subtype": "init", "session_id": "local-root"}), flush=True)
import time
base = pathlib.Path(__file__).parent
with (base / 'starts').open('a') as out:
    out.write('start\n')
while not (base / 'end_root').exists():
    time.sleep(.05)
if len((base / 'starts').read_text().splitlines()) > 1:
    time.sleep(8)
print(json.dumps({'type': 'usage', 'tokens': 1, 'cost_minor': 1}), flush=True)
sys.exit(1)
"#,
    )?;
    let probe_script = write_script(
        tmp.path(),
        "child_fail_probe.py",
        r#"import pathlib, sqlite3, sys
sys.stdin.readline()
base = pathlib.Path(__file__).parent
path = next(base / 'repo' / s / 'blackboard.db' for s in ('.harness', '.lockbay') if (base / 'repo' / s / 'blackboard.db').is_file())
c = sqlite3.connect(path)
c.execute("CREATE TRIGGER child_fail BEFORE INSERT ON process_meter_requests BEGIN SELECT RAISE(FAIL,'child write failure'); END;")
c.commit()
c.close()
(base / 'armed').write_text(str(path))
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
            "usage_limits": {"tokens": 50},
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
    wait_provider_session(&python, &repo, &gid).await?;
    let token = fs::read_to_string(&token_file)?;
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
    let child = wait_process_state(&daemon, &gid, &child_pid, "REAPED").await?;
    assert!(
        child["exit_summary"]
            .as_str()
            .unwrap_or_default()
            .contains("usage_metering_failed"),
        "{child}"
    );
    let failed = goal_state(&daemon, &gid).await?;
    assert_eq!(failed["state"], "FAILED", "{failed}");
    let db = fs::read_to_string(tmp.path().join("armed"))?;
    let drop_trigger = "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('DROP TRIGGER child_fail'); c.commit()";
    assert!(
        Command::new(&python)
            .args(["-c", drop_trigger, db.as_str()])
            .status()?
            .success()
    );
    fs::write(tmp.path().join("end_root"), "exit")?;
    let starts = tmp.path().join("starts");
    for _ in 0..60 {
        if fs::read_to_string(&starts)?.lines().count() > 1 {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let n = fs::read_to_string(&starts)?.lines().count();
    let final_goal = goal_state(&daemon, &gid).await?;
    let processes = goal_processes(&daemon, &gid).await?;
    daemon.stop().await?;
    assert_eq!(n, 1, "root must not be relaunched");
    assert_eq!(processes.len(), 2, "{processes:?}");
    assert_eq!(final_goal["state"], "FAILED", "{final_goal}");
    assert_eq!(
        final_goal["resume_reason"], "usage_metering_failed",
        "{final_goal}"
    );
    Ok(())
}
