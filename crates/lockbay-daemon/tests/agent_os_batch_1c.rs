mod common;

use common::{
    Daemon, TestResult, connect_control, control_snapshot, init_repo, raw_http, recv_control_event,
    ws_connect,
};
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
use tokio_tungstenite::tungstenite::Message;

const ORIGIN: &str = "http://127.0.0.1:5173";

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

fn write_mock_mcp_server(dir: &Path) -> Result<PathBuf, Box<dyn Error>> {
    let script = dir.join("mock_mcp.py");
    fs::write(
        &script,
        r#"import json, os, sys
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    rid = req.get("id")
    method = req.get("method")
    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": "2024-11-05", "capabilities": {}}}
    elif method == "tools/list":
        resp = {
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "tools": [
                    {"name": "ping", "description": "ro ping", "inputSchema": {"type": "object"}},
                    {"name": "mutate", "description": "rw mutate", "inputSchema": {"type": "object"}}
                ]
            }
        }
    elif method == "tools/call":
        params = req.get("params") or {}
        resp = {
            "jsonrpc": "2.0",
            "id": rid,
            "result": {"tool": params.get("name"), "args": params.get("arguments"), "pid": os.getpid()}
        }
    else:
        continue
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
    )?;
    Ok(script)
}

fn write_mock_root_script(dir: &Path) -> Result<PathBuf, Box<dyn Error>> {
    let script = dir.join("mock_root.py");
    fs::write(
        &script,
        r#"import http.client, json, os, sys, urllib.parse

token_out = sys.argv[1]
proc_id = os.environ.get("LOCKBAY_PROCESS_ID", "")
proc_token = os.environ.get("LOCKBAY_PROC_TOKEN", "")
api_url = os.environ.get("LOCKBAY_API_URL", "")
skills_index = os.environ.get("LOCKBAY_SKILLS_INDEX", "")

with open(token_out, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({
        "proc_id": proc_id,
        "token": proc_token,
        "has_desktop_token": "LOCKBAY_TOKEN" in os.environ,
        "skills_index_exists": os.path.isfile(skills_index),
        "model_name": os.environ.get("LOCKBAY_MODEL_NAME"),
        "reasoning_effort": os.environ.get("LOCKBAY_REASONING_EFFORT"),
    }) + "\n")

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def kreq(method, path, body=None):
    parsed = urllib.parse.urlparse(api_url)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {
        "Host": f"{parsed.hostname}:{parsed.port}",
        "X-Lockbay-Client": "agent-kernel",
        "Authorization": f"Bearer {proc_token}",
        "Content-Type": "application/json",
    }
    conn.request(method, path, body=data, headers=headers)
    resp = conn.getresponse()
    raw = resp.read().decode("utf-8")
    conn.close()
    return resp.status, json.loads(raw) if raw else {}

emit({"type": "assistant", "message": {"content": [
    {"type": "thinking", "thinking": "planning"},
    {"type": "text", "text": f"ready:{proc_id}"},
    {"type": "tool_use", "id": "tu-1", "name": "read_file", "input": {"path": "README.md"}}
]}})
emit({"type": "user", "message": {"content": [
    {"type": "tool_result", "tool_use_id": "tu-1", "content": "hello", "is_error": False}
]}})

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    if line == "DO_KERNEL_RPC":
        s1, sk = kreq("GET", f"/api/kernel/processes/{proc_id}/skills/demo.guide")
        s2, tools = kreq("POST", f"/api/kernel/processes/{proc_id}/mcp/list", {"server_id": "mock"})
        s3, res = kreq("POST", f"/api/kernel/processes/{proc_id}/mcp/call", {"server_id": "mock", "tool_name": "ping", "arguments": {"n": 7}})
        emit({"type": "result", "kernel_rpc_ok": (s1 == 200 and s2 == 200 and s3 == 200), "skill_id": sk.get("id"), "tool_count": len(tools), "ping_args": res.get("args")})
    elif line == "TRIGGER_CTX":
        emit({"type": "status", "context_pct": 92, "note": "near limit"})
    elif line == "SELF_REAP":
        s, rv = kreq("POST", f"/api/kernel/processes/{proc_id}/reap", {"exit_summary": "self-reaped", "failed": False})
        emit({"type": "result", "reaped_status": s, "reaped_state": rv.get("state")})
        sys.exit(0)
    elif line == "CRASH_NOW":
        sys.exit(1)
    elif line == "ECHO_FOLLOWUP":
        emit({"type": "assistant", "message": {"content": [{"type": "text", "text": f"followup:{proc_id}"}]}})
"#,
    )?;
    Ok(script)
}

async fn wait_transcript_match(
    ws: &mut common::WsStream,
    pred: impl Fn(&Value) -> bool,
) -> Result<Value, Box<dyn Error>> {
    timeout(Duration::from_secs(15), async {
        while let Some(item) = ws.next().await {
            if let Message::Text(text) = item? {
                let val: Value = serde_json::from_str(text.as_str())?;
                if pred(&val) {
                    return Ok(val);
                }
            }
        }
        Err("transcript ws closed before expected event".into())
    })
    .await?
}

#[tokio::test]
async fn frozen_schemas_expose_agent_os_and_reasoning_effort() -> TestResult {
    let out = Command::new(env!("CARGO_BIN_EXE_lockbayd"))
        .arg("--print-schema")
        .output()?;
    assert!(out.status.success());
    let schemas: Value = serde_json::from_slice(&out.stdout)?;
    for key in [
        "preset",
        "agent_os_preset",
        "goal",
        "create_goal",
        "goal_message",
        "update_permission",
        "process",
        "transcript_event",
        "process_log",
        "process_review",
        "process_usage",
        "skill_index",
        "skill_document",
        "mcp_tool",
        "mcp_list",
        "mcp_call",
        "reap",
        "kernel_notice",
    ] {
        assert!(schemas.get(key).is_some(), "missing schema key: {key}");
    }
    for key in ["agent_os_preset", "goal", "create_goal", "process"] {
        let props = &schemas[key]["properties"];
        assert!(
            props.get("model_name").is_some(),
            "{key}.model_name missing"
        );
        assert!(
            props.get("reasoning_effort").is_some(),
            "{key}.reasoning_effort missing"
        );
    }
    assert!(
        schemas["update_permission"]["properties"]
            .get("reasoning_effort")
            .is_some()
    );
    Ok(())
}

#[tokio::test]
async fn goal_validation_skills_and_no_store_inspection() -> TestResult {
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    let ref_dir = tmp.path().join("readonly_docs");
    let ssh_dir = tmp.path().join(".ssh");
    fs::create_dir_all(&ref_dir)?;
    fs::create_dir_all(&ssh_dir)?;
    init_repo(&repo)?;
    fs::create_dir_all(repo.join(".lockbay/skills/demo.guide"))?;
    fs::write(
        repo.join(".lockbay/skills/demo.guide/SKILL.md"),
        "---\nname: Demo Guide\ndescription: Custom project skill\n---\n# Demo\nFollow repo rules.\n",
    )?;
    let token_log = tmp.path().join("tokens.jsonl");
    let root_script = write_mock_root_script(tmp.path())?;
    let custom_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&root_script),
        posix_path(&token_log)
    );
    let daemon = Daemon::start(&repo, &data).await?;

    // Agent OS presets expose default model_name and reasoning_effort (leaving legacy /api/presets untouched)
    let presets = daemon
        .req("GET", "/api/agent-os/presets", None, &[])
        .await?;
    assert_eq!(presets.status, 200);
    let preset_arr = presets.json()?;
    let claude = preset_arr
        .as_array()
        .and_then(|arr| arr.iter().find(|p| p["preset_id"] == "claude"))
        .ok_or("missing claude preset")?;
    assert_eq!(claude["model_name"], "Claude Opus 4.6");
    assert_eq!(claude["reasoning_effort"], "high");

    // 1) Reject non-isolated full_access
    let bad_full = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Unsafe",
                "prompt": "hi",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "permission_mode": "full_access",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert_eq!(bad_full.status, 400);

    // 2) Reject sensitive reference_dir (.ssh)
    let bad_ref = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "BadRef",
                "prompt": "hi",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write",
                "reference_dirs": [ssh_dir.to_string_lossy()]
            })),
            &[],
        )
        .await?;
    assert_eq!(bad_ref.status, 400);

    // 3) Reject invalid reasoning_effort
    let bad_effort = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "BadEffort",
                "prompt": "hi",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "reasoning_effort": "turbo"
            })),
            &[],
        )
        .await?;
    assert_eq!(bad_effort.status, 400);

    // 4) Create valid goal with model_name, reasoning_effort, and reference_dir
    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Inspect Goal",
                "prompt": "hello",
                "preset_id": "claude",
                "model_name": "Claude Opus 4.6",
                "reasoning_effort": "high",
                "custom_cmd": custom_cmd,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write",
                "reference_dirs": [ref_dir.to_string_lossy()]
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201, "{}", created.text);
    let goal = created.json()?;
    let goal_id = goal["goal_id"]
        .as_str()
        .ok_or("missing goal_id")?
        .to_owned();
    let proc_id = goal["root_process_id"]
        .as_str()
        .ok_or("missing root_process_id")?
        .to_owned();
    assert_eq!(goal["model_name"], "Claude Opus 4.6");
    assert_eq!(goal["reasoning_effort"], "high");

    // PATCH permission + reasoning_effort; reject full_access on non-worktree
    let bad_patch = daemon
        .req(
            "PATCH",
            &format!(
                "/api/workspaces/{}/goals/{goal_id}/permission",
                daemon.ws_id
            ),
            Some(json!({ "permission_mode": "full_access" })),
            &[],
        )
        .await?;
    assert_eq!(bad_patch.status, 400);

    let patched = daemon
        .req(
            "PATCH",
            &format!(
                "/api/workspaces/{}/goals/{goal_id}/permission",
                daemon.ws_id
            ),
            Some(json!({ "permission_mode": "ask", "reasoning_effort": "xhigh" })),
            &[],
        )
        .await?;
    assert_eq!(patched.status, 200);
    assert_eq!(patched.json()?["permission_mode"], "ask");
    assert_eq!(patched.json()?["reasoning_effort"], "xhigh");

    // GET /skills lists builtin + project skill
    let skills = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/skills", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(skills.status, 200);
    let skill_ids: Vec<String> = skills.json()?["skills"]
        .as_array()
        .ok_or("skills not array")?
        .iter()
        .filter_map(|s| s["id"].as_str().map(str::to_owned))
        .collect();
    assert!(skill_ids.iter().any(|s| s == "lockbay.kernel"));
    assert!(skill_ids.iter().any(|s| s == "demo.guide"));

    // GET /processes/{p}/{log,review,usage} all return Cache-Control: no-store
    sleep(Duration::from_millis(300)).await;
    for suffix in ["log", "review", "usage"] {
        let resp = daemon
            .req(
                "GET",
                &format!(
                    "/api/workspaces/{}/processes/{proc_id}/{suffix}",
                    daemon.ws_id
                ),
                None,
                &[],
            )
            .await?;
        assert_eq!(resp.status, 200, "{suffix}: {}", resp.text);
        assert_eq!(
            resp.headers
                .get("cache-control")
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "{suffix} missing Cache-Control: no-store"
        );
    }

    let _ = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{goal_id}/cancel", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn full_dual_track_stream_handoff_kernel_rpc_mcp_and_cancel_loop() -> TestResult {
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    fs::create_dir_all(repo.join(".lockbay/skills/demo.guide"))?;
    fs::write(
        repo.join(".lockbay/skills/demo.guide/SKILL.md"),
        "---\nname: Demo Guide\ndescription: Project skill\n---\nBody text.\n",
    )?;
    let mcp_script = write_mock_mcp_server(tmp.path())?;
    fs::create_dir_all(data.join("mcp.d"))?;
    fs::write(
        data.join("mcp.d/mock.toml"),
        format!(
            "version = 1\nenabled = true\ncommand = \"{python}\"\nargs = [\"-u\", \"{}\"]\nread_only = false\nread_only_tools = [\"ping\"]\n",
            posix_path(&mcp_script)
        ),
    )?;
    let token_log = tmp.path().join("tokens.jsonl");
    let root_script = write_mock_root_script(tmp.path())?;
    let custom_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&root_script),
        posix_path(&token_log)
    );
    let daemon = Daemon::start(&repo, &data).await?;

    // Step 1: Create Goal (Worktree isolated, auto, max_turns=4, context_threshold=80)
    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Full Loop",
                "prompt": "start",
                "preset_id": "claude",
                "model_name": "Claude Opus 4.6",
                "reasoning_effort": "high",
                "custom_cmd": custom_cmd,
                "permission_mode": "auto",
                "isolation_mode": "worktree",
                "max_turns": 4,
                "context_threshold_pct": 80
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201, "{}", created.text);
    let goal = created.json()?;
    let goal_id = goal["goal_id"]
        .as_str()
        .ok_or("missing goal_id")?
        .to_owned();
    let gen1_pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing root_process_id")?
        .to_owned();

    // 控制面事件流从快照 epoch 重新回放，seq 从 1 递增。
    let snap = control_snapshot(&daemon, &daemon.ws_id).await?;
    let epoch = snap["epoch"].as_str().ok_or("missing epoch")?;
    let mut events_ws = connect_control(&daemon, &daemon.ws_id, epoch, "0").await?;
    let ev = recv_control_event(&mut events_ws, "goal_updated").await?;
    assert_eq!(ev["payload"]["goal_id"], goal_id);

    // Step 2: Dual-track WS: /ws/transcript + /ws/terminal concurrently
    let tr_ticket = daemon.ws_ticket().await?;
    let mut tr_ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/transcript/{}/{goal_id}?after_seq=0&ticket={tr_ticket}",
            daemon.ws_id
        )),
        ORIGIN,
    )
    .await?;
    let ready_ev = wait_transcript_match(&mut tr_ws, |v| {
        v["kind"] == "text"
            && v["payload"]["text"]
                .as_str()
                .is_some_and(|s| s.contains(&format!("ready:{gen1_pid}")))
    })
    .await?;
    assert_eq!(ready_ev["process_id"], gen1_pid);
    let ready_seq = ready_ev["seq"].as_i64().ok_or("missing seq")?;

    // Concurrently attach raw PTY terminal channel for the exact same Root process
    let pty_ticket = daemon.ws_ticket().await?;
    let mut pty_ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/terminal/{}/{gen1_pid}?ticket={pty_ticket}",
            daemon.ws_id
        )),
        ORIGIN,
    )
    .await?;
    let pty_frame = timeout(Duration::from_secs(5), pty_ws.next())
        .await?
        .ok_or("pty closed")??;
    assert!(
        matches!(pty_frame, Message::Text(ref t) if t.contains(&gen1_pid)),
        "expected raw stdout snapshot on PTY channel"
    );

    // Step 3: Trigger in-process Kernel RPC (skill read + MCP list + MCP call)
    let msg_res = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{goal_id}/message", daemon.ws_id),
            Some(json!({ "content": "DO_KERNEL_RPC" })),
            &[],
        )
        .await?;
    assert_eq!(msg_res.status, 200, "{}", msg_res.text);
    let rpc_ev = wait_transcript_match(&mut tr_ws, |v| {
        v["kind"] == "status" && v["payload"]["kernel_rpc_ok"] == true
    })
    .await?;
    assert_eq!(rpc_ev["payload"]["skill_id"], "demo.guide");
    assert_eq!(rpc_ev["payload"]["tool_count"], 2);
    assert_eq!(rpc_ev["payload"]["ping_args"], json!({ "n": 7 }));

    // Verify environment isolation & explicit daemon.token rejection on /api/kernel/...
    let log_lines: Vec<Value> = fs::read_to_string(&token_log)?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let gen1_info = log_lines.first().ok_or("missing gen1 env record")?;
    assert_eq!(gen1_info["has_desktop_token"], false);
    assert_eq!(gen1_info["skills_index_exists"], true);
    assert_eq!(gen1_info["model_name"], "Claude Opus 4.6");
    assert_eq!(gen1_info["reasoning_effort"], "high");
    let gen1_token = gen1_info["token"].as_str().ok_or("missing gen1 token")?;

    let desktop_on_kernel = raw_http(
        "GET",
        &format!(
            "{}/api/kernel/processes/{gen1_pid}/skills/demo.guide",
            daemon.origin
        ),
        None,
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {}", daemon.token)),
        ],
    )
    .await?;
    assert_eq!(desktop_on_kernel.status, 403);

    // Step 4: Trigger context_pct >= 80 -> automatic generation 1 -> 2 handoff
    let ctx_res = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{goal_id}/message", daemon.ws_id),
            Some(json!({ "content": "TRIGGER_CTX" })),
            &[],
        )
        .await?;
    assert_eq!(ctx_res.status, 200);
    let handoff_ev = wait_transcript_match(&mut tr_ws, |v| v["kind"] == "handoff").await?;
    assert_eq!(handoff_ev["payload"]["from_generation"], 1);
    assert_eq!(handoff_ev["payload"]["to_generation"], 2);
    let gen2_pid = handoff_ev["process_id"]
        .as_str()
        .ok_or("missing gen2 process_id")?
        .to_owned();
    assert_ne!(gen2_pid, gen1_pid);
    assert!(handoff_ev["seq"].as_i64().unwrap_or(0) > ready_seq);

    // Gen-1 token must now be revoked (401)
    let revoked = raw_http(
        "GET",
        &format!(
            "{}/api/kernel/processes/{gen1_pid}/skills/demo.guide",
            daemon.origin
        ),
        None,
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {gen1_token}")),
        ],
    )
    .await?;
    assert_eq!(revoked.status, 401);

    // Follow-up message seamlessly routes to Gen-2 under same goal_id
    let followup = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{goal_id}/message", daemon.ws_id),
            Some(json!({ "content": "ECHO_FOLLOWUP" })),
            &[],
        )
        .await?;
    assert_eq!(followup.status, 200);
    let gen2_ev = wait_transcript_match(&mut tr_ws, |v| {
        v["kind"] == "text"
            && v["payload"]["text"]
                .as_str()
                .is_some_and(|s| s.contains(&format!("followup:{gen2_pid}")))
    })
    .await?;
    assert_eq!(gen2_ev["process_id"], gen2_pid);

    // REST transcript pagination matches monotonic events
    let rest_tr = daemon
        .req(
            "GET",
            &format!(
                "/api/workspaces/{}/goals/{goal_id}/transcript?after_seq={ready_seq}&limit=50",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?;
    assert_eq!(rest_tr.status, 200);
    let rest_events = rest_tr.json()?;
    let rest_arr = rest_events.as_array().ok_or("rest transcript not array")?;
    assert!(!rest_arr.is_empty());
    let user_seq = rest_arr
        .iter()
        .find(|e| {
            e["payload"]["event"] == "user_message" && e["payload"]["content"] == "ECHO_FOLLOWUP"
        })
        .and_then(|e| e["seq"].as_i64())
        .ok_or("missing ECHO_FOLLOWUP user_message event")?;
    let reply_seq = gen2_ev["seq"].as_i64().ok_or("missing gen2 reply seq")?;
    assert!(
        user_seq < reply_seq,
        "user_message seq ({user_seq}) must precede child reply seq ({reply_seq})"
    );

    // Step 5: Cancel Goal -> kills Gen-2, marks Reaped, revokes Gen-2 token, emits process_reaped
    let cancelled = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{goal_id}/cancel", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(cancelled.status, 200);
    assert_eq!(cancelled.json()?["state"], "CANCELLED");

    let reaped_ev = recv_control_event(&mut events_ws, "process_reaped").await?;
    assert_eq!(reaped_ev["payload"]["state"], "REAPED");

    let procs = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(procs.status, 200);
    let proc_list = procs.json()?;
    let arr = proc_list.as_array().ok_or("processes not array")?;
    assert_eq!(arr.len(), 2);
    assert!(arr.iter().all(|p| p["state"] == "REAPED"));
    assert!(arr.iter().all(|p| {
        p["worktree_path"]
            .as_str()
            .is_some_and(|w| w.replace('\\', "/").contains("/.lockbay/worktrees/"))
    }));

    // Verify Gen-2 token is also revoked after cancel
    let lines_after: Vec<Value> = fs::read_to_string(&token_log)?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    if let Some(gen2_tok) = lines_after.get(1).and_then(|v| v["token"].as_str()) {
        let post_cancel = raw_http(
            "GET",
            &format!(
                "{}/api/kernel/processes/{gen2_pid}/skills/demo.guide",
                daemon.origin
            ),
            None,
            &[
                ("x-lockbay-client", "agent-kernel"),
                ("authorization", &format!("Bearer {gen2_tok}")),
            ],
        )
        .await?;
        assert_eq!(post_cancel.status, 401);
    }

    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn kernel_self_reap_and_unexpected_crash_handoff() -> TestResult {
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let token_log = tmp.path().join("tokens.jsonl");
    let root_script = write_mock_root_script(tmp.path())?;
    let custom_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&root_script),
        posix_path(&token_log)
    );
    let daemon = Daemon::start(&repo, &data).await?;

    // 1) Unexpected crash -> automatic handoff to generation 2
    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Crash Recovery",
                "prompt": "start",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201);
    let goal_id = created.json()?["goal_id"]
        .as_str()
        .ok_or("missing goal_id")?
        .to_owned();
    let ticket = daemon.ws_ticket().await?;
    let mut tr_ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/transcript/{}/{goal_id}?after_seq=0&ticket={ticket}",
            daemon.ws_id
        )),
        ORIGIN,
    )
    .await?;
    let _ = wait_transcript_match(&mut tr_ws, |v| v["kind"] == "text").await?;
    let _ = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{goal_id}/message", daemon.ws_id),
            Some(json!({ "content": "CRASH_NOW" })),
            &[],
        )
        .await?;
    let ho = wait_transcript_match(&mut tr_ws, |v| v["kind"] == "handoff").await?;
    assert_eq!(ho["payload"]["reason"], "unexpected_exit");
    assert_eq!(ho["payload"]["to_generation"], 2);

    // 2) Self-reap via /api/kernel/processes/{proc_id}/reap marks process Reaped
    let _ = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{goal_id}/message", daemon.ws_id),
            Some(json!({ "content": "SELF_REAP" })),
            &[],
        )
        .await?;
    let gen2_pid = ho["process_id"].as_str().ok_or("missing gen2")?.to_owned();
    let mut saw_reaped = false;
    for _ in 0..30 {
        let procs = daemon
            .req(
                "GET",
                &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
                None,
                &[],
            )
            .await?
            .json()?;
        if procs.as_array().is_some_and(|arr| {
            arr.iter().any(|p| {
                p["process_id"] == gen2_pid
                    && p["state"] == "REAPED"
                    && p["exit_summary"] == "self-reaped"
            })
        }) {
            saw_reaped = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(saw_reaped, "gen2 process was not reaped via kernel RPC");

    // 3) Proactive turn_limit handoff when max_turns = 1 and user sends a follow-up message
    let turn_goal = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Turn Limit",
                "prompt": "turn 1",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "isolation_mode": "shared_read_write",
                "max_turns": 1
            })),
            &[],
        )
        .await?;
    assert_eq!(turn_goal.status, 201);
    let tg = turn_goal.json()?;
    let tg_id = tg["goal_id"].as_str().ok_or("missing tg_id")?.to_owned();
    let tg_gen1 = tg["root_process_id"]
        .as_str()
        .ok_or("missing tg_gen1")?
        .to_owned();
    let msg = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{tg_id}/message", daemon.ws_id),
            Some(json!({ "content": "ECHO_FOLLOWUP" })),
            &[],
        )
        .await?;
    assert_eq!(msg.status, 200);
    let updated_tg = msg.json()?;
    assert_eq!(updated_tg["generation"], 2);
    assert_ne!(updated_tg["root_process_id"], tg_gen1);
    let _ = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{tg_id}/cancel", daemon.ws_id),
            None,
            &[],
        )
        .await?;

    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn worktree_isolation_rejects_non_git_workspace_and_never_falls_back_to_repo_root()
-> TestResult {
    let python = find_python()?;
    let tmp = tempdir()?;
    let non_git = tmp.path().join("plain_dir");
    let data = tmp.path().join("data");
    fs::create_dir_all(&non_git)?;
    let token_log = tmp.path().join("tokens.jsonl");
    let root_script = write_mock_root_script(tmp.path())?;
    let custom_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&root_script),
        posix_path(&token_log)
    );
    let daemon = Daemon::start(&non_git, &data).await?;

    // 1) Non-Git workspace requesting full_access + worktree MUST return 400 (never 201 fallback to repo_root)
    let full_resp = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Unsafe FullAccess NonGit",
                "prompt": "hi",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "permission_mode": "full_access",
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?;
    assert_eq!(full_resp.status, 400, "{}", full_resp.text);

    // 2) Non-Git workspace requesting auto + worktree MUST also fail closed with 400
    let auto_resp = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Auto Worktree NonGit",
                "prompt": "hi",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "permission_mode": "auto",
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?;
    assert_eq!(auto_resp.status, 400, "{}", auto_resp.text);
    assert!(!token_log.exists(), "no Root process may spawn on fallback");

    let goals = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(goals.status, 200);
    assert_eq!(goals.json()?, json!([]));

    // 3) Empty Git repository (no HEAD commit so wt.create fails) must also fail closed, never fallback
    let empty_git = tmp.path().join("empty_git");
    let data2 = tmp.path().join("data2");
    fs::create_dir_all(&empty_git)?;
    common::git(&empty_git, &["init", "-b", "main"])?;
    let daemon2 = Daemon::start(&empty_git, &data2).await?;
    let empty_resp = daemon2
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon2.ws_id),
            Some(json!({
                "title": "Empty Git Repo",
                "prompt": "hi",
                "preset_id": "claude",
                "custom_cmd": custom_cmd,
                "permission_mode": "full_access",
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?;
    assert!(
        !matches!(empty_resp.status, 200..=299),
        "empty git repo worktree must fail closed, got {}: {}",
        empty_resp.status,
        empty_resp.text
    );
    assert!(
        !token_log.exists(),
        "empty git repo must not launch Root in repo_root"
    );

    daemon.stop().await?;
    daemon2.stop().await?;
    Ok(())
}

#[tokio::test]
async fn max_auto_handoffs_exhaustion_reaps_processes_and_marks_goal_failed() -> TestResult {
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let crash_script = tmp.path().join("crash_immediately.py");
    fs::write(&crash_script, "import sys\nsys.exit(1)\n")?;
    let crash_cmd = format!("{python} -u \"{}\"", posix_path(&crash_script));
    let token_log = tmp.path().join("tokens.jsonl");
    let root_script = write_mock_root_script(tmp.path())?;
    let interactive_cmd = format!(
        "{python} -u \"{}\" \"{}\"",
        posix_path(&root_script),
        posix_path(&token_log)
    );
    let daemon = Daemon::start(&repo, &data).await?;

    // Path A: crash exhaustion (gen 1..=5 all crash -> finalize_failed_root reaps gen-5, marks Goal FAILED, clears inner.roots)
    let crashed = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Crash Exhaustion",
                "prompt": "boom",
                "preset_id": "claude",
                "custom_cmd": crash_cmd,
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert_eq!(crashed.status, 201, "{}", crashed.text);
    let crash_gid = crashed.json()?["goal_id"]
        .as_str()
        .ok_or("missing crash_gid")?
        .to_owned();

    let mut converged = false;
    for _ in 0..80 {
        let list = daemon
            .req(
                "GET",
                &format!("/api/workspaces/{}/goals", daemon.ws_id),
                None,
                &[],
            )
            .await?
            .json()?;
        if let Some(g) = list
            .as_array()
            .and_then(|arr| arr.iter().find(|g| g["goal_id"] == crash_gid))
            && g["state"] == "FAILED"
        {
            assert!(
                g["root_process_id"].is_null(),
                "FAILED goal must not leak stale root_process_id: {g}"
            );
            converged = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(converged, "crash-exhausted goal did not converge to FAILED");
    let crash_procs = daemon
        .req(
            "GET",
            &format!(
                "/api/workspaces/{}/goals/{crash_gid}/processes",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?
        .json()?;
    let crash_arr = crash_procs.as_array().ok_or("crash_procs not array")?;
    assert_eq!(crash_arr.len(), 5);
    assert!(
        crash_arr.iter().all(|p| p["state"] == "REAPED"),
        "all 5 crash generations must be REAPED: {crash_procs}"
    );

    // Path B: turn_limit exhaustion at generation == MAX_AUTO_HANDOFFS (5)
    let turn_res = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Turn Exhaustion",
                "prompt": "t1",
                "preset_id": "claude",
                "custom_cmd": interactive_cmd,
                "isolation_mode": "shared_read_write",
                "max_turns": 1
            })),
            &[],
        )
        .await?;
    assert_eq!(turn_res.status, 201, "{}", turn_res.text);
    let turn_gid = turn_res.json()?["goal_id"]
        .as_str()
        .ok_or("missing turn_gid")?
        .to_owned();

    for expected_gen in 2..=5 {
        let resp = daemon
            .req(
                "POST",
                &format!("/api/workspaces/{}/goals/{turn_gid}/message", daemon.ws_id),
                Some(json!({ "content": "ECHO_FOLLOWUP" })),
                &[],
            )
            .await?;
        assert_eq!(resp.status, 200, "gen {expected_gen}: {}", resp.text);
        assert_eq!(resp.json()?["generation"], expected_gen);
    }

    // 5th follow-up at gen=5 triggers perform_handoff exhaustion -> must reap gen-5, mark Goal FAILED, and return 409
    let exhausted = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{turn_gid}/message", daemon.ws_id),
            Some(json!({ "content": "ECHO_FOLLOWUP" })),
            &[],
        )
        .await?;
    assert_eq!(exhausted.status, 409, "{}", exhausted.text);

    let goals_after = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            None,
            &[],
        )
        .await?
        .json()?;
    let turn_goal_row = goals_after
        .as_array()
        .and_then(|arr| arr.iter().find(|g| g["goal_id"] == turn_gid))
        .ok_or("missing turn_gid in goals list")?;
    assert_eq!(turn_goal_row["state"], "FAILED");
    assert!(
        turn_goal_row["root_process_id"].is_null(),
        "exhausted goal must clear root_process_id: {turn_goal_row}"
    );
    let turn_procs = daemon
        .req(
            "GET",
            &format!(
                "/api/workspaces/{}/goals/{turn_gid}/processes",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?
        .json()?;
    let turn_arr = turn_procs.as_array().ok_or("turn_procs not array")?;
    assert_eq!(turn_arr.len(), 5);
    assert!(
        turn_arr.iter().all(|p| p["state"] == "REAPED"),
        "all 5 turn-limit generations must be REAPED: {turn_procs}"
    );

    daemon.stop().await?;
    Ok(())
}
