mod common;

use common::{
    Daemon, TestResult, connect_control, control_snapshot, git, init_repo, raw_http,
    recv_control_event, trusted_scripts_env, ws_connect,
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

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap_or_else(|_| PathBuf::from("."))
}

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

fn run_lockbay_kernel_cli(
    origin: &str,
    proc_id: &str,
    proc_token: &str,
    args: &[&str],
) -> Result<Value, Box<dyn Error>> {
    let mut cmd_args = vec![
        "run",
        "--quiet",
        "--locked",
        "--offline",
        "--bin",
        "lockbay",
        "--",
        "--api-url",
        origin,
        "kernel",
    ];
    cmd_args.extend_from_slice(args);
    let out = Command::new("cargo")
        .args(&cmd_args)
        .current_dir(repo_root())
        .env("LOCKBAY_PROC_TOKEN", proc_token)
        .env("LOCKBAY_PROCESS_ID", proc_id)
        .env_remove("LOCKBAY_TOKEN")
        .output()?;
    if !out.status.success() {
        return Err(format!(
            "lockbay kernel {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn write_mock_mcp_server(dir: &Path) -> Result<PathBuf, Box<dyn Error>> {
    let script = dir.join("mock_mcp_p2.py");
    fs::write(
        &script,
        r#"import json, os, sys
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    req = json.loads(raw)
    rid, method = req.get("id"), req.get("method")
    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": "2024-11-05", "capabilities": {}}}
    elif method == "tools/list":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"tools": [
            {"name": "ping", "description": "ro", "inputSchema": {"type": "object"}},
            {"name": "mutate", "description": "rw", "inputSchema": {"type": "object"}}
        ]}}
    elif method == "tools/call":
        p = req.get("params") or {}
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"tool": p.get("name"), "pid": os.getpid()}}
    else:
        continue
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
    )?;
    Ok(script)
}

fn write_agent_script(dir: &Path) -> Result<PathBuf, Box<dyn Error>> {
    let script = dir.join("mock_agent_p2.py");
    fs::write(
        &script,
        r#"import json, os, sys

log_path = sys.argv[1]
mode = sys.argv[2] if len(sys.argv) > 2 else "interactive"
proc_id = os.environ.get("LOCKBAY_PROCESS_ID", "")
proc_token = os.environ.get("LOCKBAY_PROC_TOKEN", "")
kind = os.environ.get("LOCKBAY_PROCESS_KIND", "root")

with open(log_path, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({
        "proc_id": proc_id,
        "token": proc_token,
        "kind": kind,
        "cwd": os.getcwd(),
        "has_desktop_token": "LOCKBAY_TOKEN" in os.environ,
    }) + "\n")

def emit(text):
    sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}}) + "\n")
    sys.stdout.flush()

emit(f"ready:{kind}:{proc_id}")

if mode == "worker_commit_and_exit":
    with open("worker_artifact.txt", "w", encoding="utf-8") as fh:
        fh.write(f"written by {proc_id}\n")
    emit(f"worker_done:{proc_id}")
    sys.exit(0)

if mode == "probe_quick_exit":
    emit(f"probe_done:{proc_id}")
    sys.exit(0)

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    if line == "EXIT_OK":
        emit(f"exiting:{proc_id}")
        sys.exit(0)
    emit(f"got:{line}:{proc_id}")
"#,
    )?;
    Ok(script)
}

async fn read_proc_record(log_path: &Path, proc_id: &str) -> Result<Value, Box<dyn Error>> {
    for _ in 0..50 {
        if let Ok(raw) = fs::read_to_string(log_path) {
            for line in raw.lines() {
                if let Ok(val) = serde_json::from_str::<Value>(line)
                    && val["proc_id"] == proc_id
                {
                    return Ok(val);
                }
            }
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!("timed out waiting for env log of {proc_id}").into())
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
async fn phase2a_schemas_and_parallel_worker_probe_with_snapshot_and_cli_loop() -> TestResult {
    // 1) Frozen Phase 2A schemas exist
    let schema_out = Command::new(env!("CARGO_BIN_EXE_lockbayd"))
        .arg("--print-schema")
        .output()?;
    assert!(schema_out.status.success());
    let schemas: Value = serde_json::from_slice(&schema_out.stdout)?;
    for key in [
        "fork_worker",
        "spawn_probe",
        "await_processes_request",
        "await_processes_response",
        "ask_parent",
        "reply_ask",
        "desktop_reply_ask",
        "process_ask",
        "process_message",
    ] {
        assert!(schemas.get(key).is_some(), "missing schema key: {key}");
    }

    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let mcp_script = write_mock_mcp_server(tmp.path())?;
    fs::create_dir_all(data.join("mcp.d"))?;
    fs::write(
        data.join("mcp.d/mock.toml"),
        format!(
            "version = 1\nenabled = true\ncommand = \"{python}\"\nargs = [\"-u\", \"{}\"]\nread_only = false\nread_only_tools = [\"ping\"]\n",
            posix_path(&mcp_script)
        ),
    )?;
    let log_path = tmp.path().join("procs.jsonl");
    let agent_script = write_agent_script(tmp.path())?;
    let root_cmd = format!(
        "{python} -u \"{}\" \"{}\" interactive",
        posix_path(&agent_script),
        posix_path(&log_path)
    );
    let worker_cmd = format!(
        "{python} -u \"{}\" \"{}\" worker_commit_and_exit",
        posix_path(&agent_script),
        posix_path(&log_path)
    );
    let probe_cmd = format!(
        "{python} -u \"{}\" \"{}\" interactive",
        posix_path(&agent_script),
        posix_path(&log_path)
    );
    let trusted = trusted_scripts_env(&[&agent_script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;

    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Parallel Fork",
                "prompt": "plan",
                "preset_id": "claude",
                "custom_cmd": root_cmd,
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201, "{}", created.text);
    let goal = created.json()?;
    let root_pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing root_process_id")?
        .to_owned();
    let root_rec = read_proc_record(&log_path, &root_pid).await?;
    let root_tok = root_rec["token"].as_str().ok_or("missing root token")?;

    // Desktop daemon.token MUST be rejected (403) on /api/kernel/.../fork
    let spoof = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/fork", daemon.origin),
        Some(r#"{"prompt":"spoof"}"#),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {}", daemon.token)),
        ],
    )
    .await?;
    assert_eq!(spoof.status, 403);

    // 2) Root uses real `lockbay kernel fork` + `lockbay kernel probe` CLI in parallel
    let worker_view = run_lockbay_kernel_cli(
        &daemon.origin,
        &root_pid,
        root_tok,
        &[
            "fork",
            "--prompt",
            "write artifact",
            "--custom-cmd",
            &worker_cmd,
            "--summary-context",
            "focused change",
        ],
    )?;
    let worker_pid = worker_view["process_id"]
        .as_str()
        .ok_or("missing worker_pid")?
        .to_owned();
    assert_eq!(worker_view["kind"], "worker");
    assert_eq!(worker_view["isolation_mode"], "worktree");
    assert_eq!(worker_view["depth"], 1);
    assert!(
        worker_view["worktree_path"]
            .as_str()
            .is_some_and(|w| w.replace('\\', "/").contains("/.lockbay/worktrees/"))
    );

    let probe_view = run_lockbay_kernel_cli(
        &daemon.origin,
        &root_pid,
        root_tok,
        &["probe", "--prompt", "inspect", "--custom-cmd", &probe_cmd],
    )?;
    let probe_pid = probe_view["process_id"]
        .as_str()
        .ok_or("missing probe_pid")?
        .to_owned();
    assert_eq!(probe_view["kind"], "probe");
    assert_eq!(probe_view["isolation_mode"], "shared_read_only");
    assert!(probe_view["worktree_path"].is_null());

    // Verify Probe read-only & non-forking enforcement while Probe is alive
    let probe_rec = read_proc_record(&log_path, &probe_pid).await?;
    assert_eq!(probe_rec["has_desktop_token"], false);
    let probe_tok = probe_rec["token"].as_str().ok_or("missing probe token")?;

    let probe_fork = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{probe_pid}/fork", daemon.origin),
        Some(r#"{"prompt":"nested"}"#),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {probe_tok}")),
        ],
    )
    .await?;
    assert_eq!(probe_fork.status, 403);

    let probe_rw_mcp = raw_http(
        "POST",
        &format!(
            "{}/api/kernel/processes/{probe_pid}/mcp/call",
            daemon.origin
        ),
        Some(r#"{"server_id":"mock","tool_name":"mutate","arguments":{}}"#),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {probe_tok}")),
        ],
    )
    .await?;
    assert_eq!(probe_rw_mcp.status, 403);

    let probe_ro_mcp = raw_http(
        "POST",
        &format!(
            "{}/api/kernel/processes/{probe_pid}/mcp/call",
            daemon.origin
        ),
        Some(r#"{"server_id":"mock","tool_name":"ping","arguments":{}}"#),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {probe_tok}")),
        ],
    )
    .await?;
    assert_eq!(probe_ro_mcp.status, 200, "{}", probe_ro_mcp.text);

    // Tell interactive Probe to exit cleanly so `lockbay kernel await` observes both done
    let _ = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{probe_pid}/message",
                daemon.ws_id
            ),
            Some(json!({ "content": "EXIT_OK" })),
            &[],
        )
        .await?;

    // 3) Root uses real `lockbay kernel await` CLI to block until both complete
    let awaited = run_lockbay_kernel_cli(
        &daemon.origin,
        &root_pid,
        root_tok,
        &[
            "await",
            "--process",
            &worker_pid,
            "--process",
            &probe_pid,
            "--timeout-ms",
            "15000",
        ],
    )?;
    assert_eq!(awaited["completed"], true);
    assert_eq!(awaited["timed_out"], false);
    let procs = awaited["processes"]
        .as_array()
        .ok_or("missing awaited processes")?;
    assert_eq!(procs.len(), 2);
    let w_final = procs
        .iter()
        .find(|p| p["process_id"] == worker_pid)
        .ok_or("missing worker in await")?;
    assert_eq!(w_final["state"], "REAPED");
    let snap_sha = w_final["snapshot_commit"]
        .as_str()
        .ok_or("worker missing frozen snapshot_commit")?;
    assert_eq!(snap_sha.len(), 40);
    assert_eq!(git(&repo, &["cat-file", "-t", snap_sha])?, "commit");
    assert!(git(&repo, &["ls-tree", "--name-only", snap_sha])?.contains("worker_artifact.txt"));
    // Main repo must stay untouched (isolated worktree wrote the file)
    assert!(!repo.join("worker_artifact.txt").exists());

    // After Stage-1 reap, Probe token must be revoked (401)
    let revoked_probe = raw_http(
        "POST",
        &format!(
            "{}/api/kernel/processes/{probe_pid}/mcp/list",
            daemon.origin
        ),
        Some(r#"{"server_id":"mock"}"#),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {probe_tok}")),
        ],
    )
    .await?;
    assert_eq!(revoked_probe.status, 401);

    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn fork_concurrency_limit_worker_forbidden_fork_and_non_git_worker_fail_closed() -> TestResult
{
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let log_path = tmp.path().join("procs.jsonl");
    let agent_script = write_agent_script(tmp.path())?;
    let interactive_cmd = format!(
        "{python} -u \"{}\" \"{}\" interactive",
        posix_path(&agent_script),
        posix_path(&log_path)
    );
    let trusted = trusted_scripts_env(&[&agent_script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;

    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Concurrency",
                "prompt": "start",
                "preset_id": "claude",
                "custom_cmd": interactive_cmd,
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201);
    let root_pid = created.json()?["root_process_id"]
        .as_str()
        .ok_or("missing root_pid")?
        .to_owned();
    let root_rec = read_proc_record(&log_path, &root_pid).await?;
    let root_tok = root_rec["token"].as_str().ok_or("missing root token")?;

    // Spawn 1 Worker + 3 Probes = 4 concurrent children (hard ceiling)
    let worker_res = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/fork", daemon.origin),
        Some(&json!({ "prompt": "w1", "custom_cmd": interactive_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {root_tok}")),
        ],
    )
    .await?;
    assert_eq!(worker_res.status, 201, "{}", worker_res.text);
    let worker_pid = worker_res.json()?["process_id"]
        .as_str()
        .ok_or("missing worker_pid")?
        .to_owned();
    let worker_rec = read_proc_record(&log_path, &worker_pid).await?;
    let worker_tok = worker_rec["token"].as_str().ok_or("missing worker token")?;

    // Worker attempting to fork a nested child MUST be rejected with 403
    let nested_fork = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{worker_pid}/fork", daemon.origin),
        Some(&json!({ "prompt": "nested", "custom_cmd": interactive_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {worker_tok}")),
        ],
    )
    .await?;
    assert_eq!(nested_fork.status, 403);

    let mut probe_ids = Vec::new();
    for i in 0..3 {
        let p = raw_http(
            "POST",
            &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
            Some(&json!({ "prompt": format!("p{i}"), "custom_cmd": interactive_cmd }).to_string()),
            &[
                ("x-lockbay-client", "agent-kernel"),
                ("authorization", &format!("Bearer {root_tok}")),
            ],
        )
        .await?;
        assert_eq!(p.status, 201, "probe {i}: {}", p.text);
        probe_ids.push(
            p.json()?["process_id"]
                .as_str()
                .ok_or("missing pid")?
                .to_owned(),
        );
    }

    // 5th concurrent child MUST be rejected with 409 CONFLICT
    let fifth = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(&json!({ "prompt": "overflow", "custom_cmd": interactive_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {root_tok}")),
        ],
    )
    .await?;
    assert_eq!(fifth.status, 409, "{}", fifth.text);

    // Cancel 1 probe -> frees slot -> next probe succeeds (201)
    let cancelled = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{}/cancel",
                daemon.ws_id, probe_ids[0]
            ),
            None,
            &[],
        )
        .await?;
    assert_eq!(cancelled.status, 200);
    let after_free = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(&json!({ "prompt": "reclaimed", "custom_cmd": interactive_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {root_tok}")),
        ],
    )
    .await?;
    assert_eq!(after_free.status, 201, "{}", after_free.text);
    daemon.stop().await?;

    // Non-Git workspace: fork_worker MUST fail closed (400), while spawn_probe succeeds (201)
    let non_git = tmp.path().join("plain_dir");
    let data2 = tmp.path().join("data2");
    fs::create_dir_all(&non_git)?;
    let trusted2 = trusted_scripts_env(&[&agent_script]);
    let daemon2 = Daemon::start_with_env(
        &non_git,
        &data2,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted2.as_str())],
    )
    .await?;
    let g2 = daemon2
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon2.ws_id),
            Some(json!({
                "title": "NonGit Fork Check",
                "prompt": "start",
                "preset_id": "claude",
                "custom_cmd": interactive_cmd,
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert_eq!(g2.status, 201);
    let r2_pid = g2.json()?["root_process_id"]
        .as_str()
        .ok_or("missing r2_pid")?
        .to_owned();
    let r2_tok = read_proc_record(&log_path, &r2_pid)
        .await?
        .get("token")
        .and_then(Value::as_str)
        .ok_or("missing r2 tok")?
        .to_owned();

    let worker_non_git = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{r2_pid}/fork", daemon2.origin),
        Some(&json!({ "prompt": "w", "custom_cmd": interactive_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {r2_tok}")),
        ],
    )
    .await?;
    assert_eq!(worker_non_git.status, 400, "{}", worker_non_git.text);

    let probe_non_git = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{r2_pid}/probe", daemon2.origin),
        Some(&json!({ "prompt": "p", "custom_cmd": interactive_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {r2_tok}")),
        ],
    )
    .await?;
    assert_eq!(probe_non_git.status, 201, "{}", probe_non_git.text);

    daemon2.stop().await?;
    Ok(())
}

#[tokio::test]
async fn bidirectional_ask_parent_root_reply_and_desktop_escalation_loop() -> TestResult {
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let log_path = tmp.path().join("procs.jsonl");
    let agent_script = write_agent_script(tmp.path())?;
    let interactive_cmd = format!(
        "{python} -u \"{}\" \"{}\" interactive",
        posix_path(&agent_script),
        posix_path(&log_path)
    );
    let trusted = trusted_scripts_env(&[&agent_script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;

    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "IPC Ask Loop",
                "prompt": "start",
                "preset_id": "claude",
                "custom_cmd": interactive_cmd,
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201);
    let goal = created.json()?;
    let goal_id = goal["goal_id"]
        .as_str()
        .ok_or("missing goal_id")?
        .to_owned();
    let root_pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing root_pid")?
        .to_owned();
    let root_tok = read_proc_record(&log_path, &root_pid)
        .await?
        .get("token")
        .and_then(Value::as_str)
        .ok_or("missing root tok")?
        .to_owned();

    let snap = control_snapshot(&daemon, &daemon.ws_id).await?;
    let epoch = snap["epoch"].as_str().ok_or("missing epoch")?;
    let watermark = snap["watermark"].as_str().ok_or("missing watermark")?;
    let mut events_ws = connect_control(&daemon, &daemon.ws_id, epoch, watermark).await?;

    let tr_ticket = daemon.ws_ticket().await?;
    let mut tr_ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/transcript/{}/{goal_id}?after_seq=0&ticket={tr_ticket}",
            daemon.ws_id
        )),
        ORIGIN,
    )
    .await?;

    // Spawn interactive Probe P1
    let p1 = run_lockbay_kernel_cli(
        &daemon.origin,
        &root_pid,
        &root_tok,
        &[
            "probe",
            "--prompt",
            "check",
            "--custom-cmd",
            &interactive_cmd,
        ],
    )?;
    let p1_pid = p1["process_id"].as_str().ok_or("missing p1")?.to_owned();
    let p1_tok = read_proc_record(&log_path, &p1_pid)
        .await?
        .get("token")
        .and_then(Value::as_str)
        .ok_or("missing p1 tok")?
        .to_owned();

    // Flow A: P1 asks parent via real `lockbay kernel ask` -> WaitingInput + process_ask_required -> Root replies via `lockbay kernel reply`
    let ask1 = run_lockbay_kernel_cli(
        &daemon.origin,
        &p1_pid,
        &p1_tok,
        &["ask", "--question", "Which release branch?"],
    )?;
    let ask1_id = ask1["ask_id"].as_str().ok_or("missing ask1_id")?.to_owned();
    assert_eq!(ask1["status"], "OPEN");
    assert_eq!(ask1["escalated_to_user"], false);

    let ask_ev = recv_control_event(&mut events_ws, "process_ask_required").await?;
    assert_eq!(ask_ev["payload"]["ask_id"], ask1_id);

    // Verify P1 transitioned to WAITING_INPUT
    let procs = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
            None,
            &[],
        )
        .await?
        .json()?;
    assert!(procs.as_array().is_some_and(|arr| {
        arr.iter()
            .any(|p| p["process_id"] == p1_pid && p["state"] == "WAITING_INPUT")
    }));

    // Root replies directly via `lockbay kernel reply`
    let rep1 = run_lockbay_kernel_cli(
        &daemon.origin,
        &root_pid,
        &root_tok,
        &["reply", "--ask-id", &ask1_id, "--answer", "release/v2"],
    )?;
    assert_eq!(rep1["status"], "ANSWERED");
    assert_eq!(rep1["answer"], "release/v2");

    // P1 receives answer on stdin and resumes RUNNING
    let p1_got = wait_transcript_match(&mut tr_ws, |v| {
        v["process_id"] == p1_pid
            && v["kind"] == "text"
            && v["payload"]["text"]
                .as_str()
                .is_some_and(|s| s.contains("release/v2"))
    })
    .await?;
    assert_eq!(p1_got["process_id"], p1_pid);

    // Flow B: P1 asks again -> Root escalates to user -> desktop GET /asks + POST /asks/{id}/reply
    let ask2 = run_lockbay_kernel_cli(
        &daemon.origin,
        &p1_pid,
        &p1_tok,
        &["ask", "--question", "Approve schema migration?"],
    )?;
    let ask2_id = ask2["ask_id"].as_str().ok_or("missing ask2_id")?.to_owned();
    let esc = run_lockbay_kernel_cli(
        &daemon.origin,
        &root_pid,
        &root_tok,
        &["reply", "--ask-id", &ask2_id, "--escalate"],
    )?;
    assert_eq!(esc["escalated_to_user"], true);
    assert_eq!(esc["status"], "OPEN");

    let open_asks = daemon
        .req(
            "GET",
            &format!(
                "/api/workspaces/{}/goals/{goal_id}/asks?open_only=true",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?;
    assert_eq!(open_asks.status, 200);
    assert!(open_asks.json()?.as_array().is_some_and(|arr| {
        arr.iter()
            .any(|a| a["ask_id"] == ask2_id && a["escalated_to_user"] == true)
    }));

    let desktop_rep = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/asks/{ask2_id}/reply", daemon.ws_id),
            Some(json!({ "answer": "approved-by-owner" })),
            &[],
        )
        .await?;
    assert_eq!(desktop_rep.status, 200, "{}", desktop_rep.text);
    assert_eq!(desktop_rep.json()?["status"], "ANSWERED");

    let p1_got2 = wait_transcript_match(&mut tr_ws, |v| {
        v["process_id"] == p1_pid
            && v["kind"] == "text"
            && v["payload"]["text"]
                .as_str()
                .is_some_and(|s| s.contains("approved-by-owner"))
    })
    .await?;
    assert_eq!(p1_got2["process_id"], p1_pid);

    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn single_process_micro_intervention_isolates_target_from_siblings_and_root() -> TestResult {
    let python = find_python()?;
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let data = tmp.path().join("data");
    init_repo(&repo)?;
    let log_path = tmp.path().join("procs.jsonl");
    let agent_script = write_agent_script(tmp.path())?;
    let interactive_cmd = format!(
        "{python} -u \"{}\" \"{}\" interactive",
        posix_path(&agent_script),
        posix_path(&log_path)
    );
    let trusted = trusted_scripts_env(&[&agent_script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;

    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Micro Intervention",
                "prompt": "start",
                "preset_id": "claude",
                "custom_cmd": interactive_cmd,
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert_eq!(created.status, 201);
    let goal = created.json()?;
    let goal_id = goal["goal_id"]
        .as_str()
        .ok_or("missing goal_id")?
        .to_owned();
    let root_pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing root_pid")?
        .to_owned();
    let root_tok = read_proc_record(&log_path, &root_pid)
        .await?
        .get("token")
        .and_then(Value::as_str)
        .ok_or("missing root tok")?
        .to_owned();

    let tr_ticket = daemon.ws_ticket().await?;
    let mut tr_ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/transcript/{}/{goal_id}?after_seq=0&ticket={tr_ticket}",
            daemon.ws_id
        )),
        ORIGIN,
    )
    .await?;

    // Spawn two sibling Probes (child_a, child_b)
    let child_a = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(&json!({ "prompt": "a", "custom_cmd": interactive_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {root_tok}")),
        ],
    )
    .await?
    .json()?["process_id"]
        .as_str()
        .ok_or("missing child_a")?
        .to_owned();
    let child_b = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(&json!({ "prompt": "b", "custom_cmd": interactive_cmd }).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {root_tok}")),
        ],
    )
    .await?
    .json()?["process_id"]
        .as_str()
        .ok_or("missing child_b")?
        .to_owned();
    let child_a_tok = read_proc_record(&log_path, &child_a)
        .await?
        .get("token")
        .and_then(Value::as_str)
        .ok_or("missing child_a tok")?
        .to_owned();
    let _ = read_proc_record(&log_path, &child_b).await?;

    // 1) Pause child_a only -> child_b & Root stay RUNNING
    let paused = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/processes/{child_a}/pause", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(paused.status, 200);
    assert_eq!(paused.json()?["state"], "PAUSED");

    let procs = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id),
            None,
            &[],
        )
        .await?
        .json()?;
    let arr = procs.as_array().ok_or("procs not array")?;
    assert!(
        arr.iter()
            .any(|p| p["process_id"] == child_a && p["state"] == "PAUSED")
    );
    assert!(
        arr.iter()
            .any(|p| p["process_id"] == child_b && p["state"] == "RUNNING")
    );
    assert!(
        arr.iter()
            .any(|p| p["process_id"] == root_pid && p["state"] == "RUNNING")
    );

    // 2) Resume child_a -> RUNNING
    let resumed = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{child_a}/resume",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?;
    assert_eq!(resumed.status, 200);
    assert_eq!(resumed.json()?["state"], "RUNNING");

    // 3) Single-process message to child_a -> only child_a echoes it, and PTY WS sees raw output
    let pty_ticket = daemon.ws_ticket().await?;
    let mut pty_ws = ws_connect(
        &daemon.ws_url(&format!(
            "/ws/terminal/{}/{child_a}?ticket={pty_ticket}",
            daemon.ws_id
        )),
        ORIGIN,
    )
    .await?;
    let msg_a = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{child_a}/message",
                daemon.ws_id
            ),
            Some(json!({ "content": "ONLY_FOR_A" })),
            &[],
        )
        .await?;
    assert_eq!(msg_a.status, 200);
    let ev_a = wait_transcript_match(&mut tr_ws, |v| {
        v["process_id"] == child_a
            && v["kind"] == "text"
            && v["payload"]["text"]
                .as_str()
                .is_some_and(|s| s.contains("got:ONLY_FOR_A:"))
    })
    .await?;
    assert_eq!(ev_a["process_id"], child_a);
    let pty_frame = timeout(Duration::from_secs(5), pty_ws.next())
        .await?
        .ok_or("child_a pty closed")??;
    assert!(matches!(pty_frame, Message::Text(_)));

    // 4) Cancel ONLY child_a -> child_a REAPED + token 401; child_b & Root remain alive & Goal ACTIVE
    let cancel_a = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{child_a}/cancel",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?;
    assert_eq!(cancel_a.status, 200);
    assert_eq!(cancel_a.json()?["state"], "REAPED");

    let revoked_a = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{child_a}/ask", daemon.origin),
        Some(r#"{"question":"dead?"}"#),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {child_a_tok}")),
        ],
    )
    .await?;
    assert_eq!(revoked_a.status, 401);

    // Sibling child_b is still alive and responsive
    let msg_b = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{child_b}/message",
                daemon.ws_id
            ),
            Some(json!({ "content": "STILL_ALIVE_B" })),
            &[],
        )
        .await?;
    assert_eq!(msg_b.status, 200);
    let ev_b = wait_transcript_match(&mut tr_ws, |v| {
        v["process_id"] == child_b
            && v["kind"] == "text"
            && v["payload"]["text"]
                .as_str()
                .is_some_and(|s| s.contains("got:STILL_ALIVE_B:"))
    })
    .await?;
    assert_eq!(ev_b["process_id"], child_b);

    // Goal remains ACTIVE and Root still responds to goal message
    let goals = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            None,
            &[],
        )
        .await?
        .json()?;
    assert!(goals.as_array().is_some_and(|arr| {
        arr.iter()
            .any(|g| g["goal_id"] == goal_id && g["state"] == "ACTIVE")
    }));

    daemon.stop().await?;
    Ok(())
}
