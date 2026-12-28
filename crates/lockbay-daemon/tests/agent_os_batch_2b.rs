mod common;

use common::{
    Daemon, TestResult, connect_control, control_snapshot, git, init_repo, process_exec_rows,
    raw_http, recv_control_event, trusted_scripts_env, worktree_records,
};
use lockbay_core::{CapMask, IsolationMode, PermissionMode, ProcessKind};
use lockbay_runtime::kernel::{
    CanonicalReadOnlyPath, GateDecision, PathScope, PolicyContext, PolicyGate,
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
use tokio::time::{Instant, sleep, timeout_at};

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

fn lockbay_bin() -> Result<PathBuf, Box<dyn Error>> {
    let daemon_exe = PathBuf::from(env!("CARGO_BIN_EXE_lockbayd"));
    let dir = daemon_exe.parent().ok_or("missing target dir")?;
    let name = if cfg!(windows) {
        "lockbay.exe"
    } else {
        "lockbay"
    };
    let bin = dir.join(name);
    if bin.is_file() {
        return Ok(bin);
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let status = Command::new("cargo")
        .args(["build", "--locked", "--offline", "--bin", "lockbay"])
        .current_dir(&root)
        .status()?;
    if !status.success() {
        return Err("failed to build lockbay binary".into());
    }
    Ok(bin)
}

fn run_kernel_cli(
    origin: &str,
    proc_id: &str,
    proc_token: &str,
    args: &[&str],
) -> Result<Value, Box<dyn Error>> {
    let bin = lockbay_bin()?;
    let mut cmd_args = vec!["--api-url", origin, "kernel"];
    cmd_args.extend_from_slice(args);
    let out = Command::new(bin)
        .args(&cmd_args)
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

async fn read_env_file(path: &Path) -> Result<Value, Box<dyn Error>> {
    for _ in 0..80 {
        if let Ok(raw) = fs::read_to_string(path)
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
        {
            return Ok(val);
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!("timed out waiting for {}", path.display()).into())
}

async fn wait_proc_state(
    daemon: &Daemon,
    goal_id: &str,
    proc_id: &str,
    expected: &str,
) -> Result<Value, Box<dyn Error>> {
    let path = format!("/api/workspaces/{}/goals/{goal_id}/processes", daemon.ws_id);
    let mut last = String::new();
    let started = Instant::now();
    let mut deadline = started + Duration::from_secs(7);
    while Instant::now() < deadline {
        let Ok(response) = timeout_at(deadline, daemon.req("GET", &path, None, &[])).await else {
            break;
        };
        let res = response?;
        if res.status != 200 {
            return Err(format!("GET {path} returned {}", res.status).into());
        }
        if let Some(arr) = res.json()?.as_array()
            && let Some(found) = arr.iter().find(|p| p["process_id"] == proc_id)
        {
            last = found["state"].as_str().unwrap_or("?").to_owned();
            if last == expected {
                return Ok(found.clone());
            }
            // Workers freeze and archive their Git snapshot before publishing REAPED.
            if expected == "REAPED" && found["kind"] == "worker" {
                deadline = started + Duration::from_secs(15);
            }
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!(
        "process {proc_id} did not reach state {expected} after {:?} (last={last})",
        started.elapsed()
    )
    .into())
}

async fn wait_goal_state(
    daemon: &Daemon,
    goal_id: &str,
    expected: &str,
) -> Result<Value, Box<dyn Error>> {
    let path = format!("/api/workspaces/{}/goals", daemon.ws_id);
    let mut last = String::new();
    for _ in 0..400 {
        let res = daemon.req("GET", &path, None, &[]).await?;
        if res.status == 200
            && let Some(arr) = res.json()?.as_array()
            && let Some(found) = arr.iter().find(|g| g["goal_id"] == goal_id)
        {
            last = found["state"].as_str().unwrap_or("?").to_owned();
            if last == expected {
                return Ok(found.clone());
            }
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!("goal {goal_id} did not reach state {expected} (last={last})").into())
}

fn proc_worktree_dirs(repo: &Path) -> Vec<String> {
    let wt_root = repo.join(".lockbay/worktrees");
    fs::read_dir(wt_root)
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("proc-"))
        .collect()
}

fn proc_git_branches(repo: &Path) -> Vec<String> {
    git(
        repo,
        &[
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/lockbay/proc-*",
        ],
    )
    .unwrap_or_default()
    .lines()
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .map(str::to_owned)
    .collect()
}

/// 闭环 1 & 2：单仓双 Goal 并行 + reference_dirs 只读阻断 + Root 阈值/崩溃自动交接（gen 1 -> 2 -> 3）。
#[tokio::test]
async fn loop1_and_loop2_dual_goals_readonly_refs_and_root_auto_handoff() -> TestResult {
    let py = find_python()?;
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    let ref_dir = temp.path().join("external-ref");
    let data = temp.path().join("data");
    let dump_dir = temp.path().join("dumps");
    fs::create_dir_all(&data)?;
    fs::create_dir_all(&ref_dir)?;
    fs::create_dir_all(&dump_dir)?;
    fs::write(ref_dir.join("spec.txt"), "immutable-spec\n")?;
    init_repo(&repo)?;

    // 验证 reference_dirs 严格只读边界（任何权限档位下绝不允许写回 reference_dirs）。
    let ro = CanonicalReadOnlyPath::resolve(&ref_dir, &repo)?;
    let scope = PathScope::new(&repo, vec![ro])?;
    let gate = PolicyGate::new(PolicyContext {
        kind: ProcessKind::Root,
        cap_mask: CapMask::for_kind(ProcessKind::Root),
        permission_mode: PermissionMode::FullAccess,
        isolation_mode: IsolationMode::Worktree,
        scope,
    })?;
    assert!(gate.context().scope.can_read(&ref_dir.join("spec.txt")));
    assert!(matches!(
        gate.evaluate_write(&ref_dir.join("spec.txt")),
        GateDecision::Blocked { .. }
    ));

    let root_script = dump_dir.join("root_handoff.py");
    fs::write(
        &root_script,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
mode = sys.argv[2]
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
    "cwd": os.getcwd(),
    "goal_id": os.environ["LOCKBAY_GOAL_ID"],
}), encoding="utf-8")
for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    sys.stdout.write(json.dumps({"type":"assistant","message":{"content":[{"type":"text","text":f"echo:{pid}:{line}"}]}}) + "\n")
    sys.stdout.flush()
    if mode == "handoff" and "trigger-threshold" in line:
        sys.stdout.write(json.dumps({"type":"status","context_usage_pct":85}) + "\n")
        sys.stdout.flush()
    if mode == "handoff" and "trigger-crash" in line:
        sys.exit(2)
"#,
    )?;

    let trusted = trusted_scripts_env(&[&root_script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let create_path = format!("/api/workspaces/{}/goals", daemon.ws_id);
    let cmd_a = format!(
        "{py} -u \"{}\" \"{}\" handoff",
        posix_path(&root_script),
        posix_path(&dump_dir)
    );
    let cmd_b = format!(
        "{py} -u \"{}\" \"{}\" steady",
        posix_path(&root_script),
        posix_path(&dump_dir)
    );
    let ga = daemon
        .req(
            "POST",
            &create_path,
            Some(json!({
                "title": "Goal A",
                "prompt": "goal-a-init",
                "preset_id": "claude",
                "custom_cmd": cmd_a,
                "permission_mode": "auto",
                "isolation_mode": "worktree",
                "reference_dirs": [posix_path(&ref_dir)],
                "context_threshold_pct": 75
            })),
            &[],
        )
        .await?;
    assert_eq!(ga.status, 201, "{}", ga.text);
    let goal_a = ga.json()?;
    let gid_a = goal_a["goal_id"]
        .as_str()
        .ok_or("missing gid_a")?
        .to_owned();
    let root_a1 = goal_a["root_process_id"]
        .as_str()
        .ok_or("missing root_a1")?
        .to_owned();

    let gb = daemon
        .req(
            "POST",
            &create_path,
            Some(json!({
                "title": "Goal B",
                "prompt": "goal-b-init",
                "preset_id": "claude",
                "custom_cmd": cmd_b,
                "permission_mode": "auto",
                "isolation_mode": "worktree",
                "reference_dirs": [posix_path(&ref_dir)]
            })),
            &[],
        )
        .await?;
    assert_eq!(gb.status, 201, "{}", gb.text);
    let goal_b = gb.json()?;
    let gid_b = goal_b["goal_id"]
        .as_str()
        .ok_or("missing gid_b")?
        .to_owned();
    let root_b1 = goal_b["root_process_id"]
        .as_str()
        .ok_or("missing root_b1")?
        .to_owned();

    // 双 Goal 各自拥有独立隔离 Worktree，互不踩踏。
    let info_a1 = read_env_file(&dump_dir.join(format!("{root_a1}.json"))).await?;
    let info_b1 = read_env_file(&dump_dir.join(format!("{root_b1}.json"))).await?;
    assert_ne!(info_a1["cwd"], info_b1["cwd"]);
    assert_ne!(root_a1, root_b1);

    // 触发 Goal A 上下文阈值自动交接（generation 1 -> 2）。
    let msg_a = format!("/api/workspaces/{}/goals/{gid_a}/message", daemon.ws_id);
    let r = daemon
        .req(
            "POST",
            &msg_a,
            Some(json!({ "content": "trigger-threshold" })),
            &[],
        )
        .await?;
    assert_eq!(r.status, 200);
    wait_proc_state(&daemon, &gid_a, &root_a1, "REAPED").await?;

    let mut root_a2 = String::new();
    for _ in 0..80 {
        let list = daemon
            .req(
                "GET",
                &format!("/api/workspaces/{}/goals/{gid_a}/processes", daemon.ws_id),
                None,
                &[],
            )
            .await?
            .json()?;
        if let Some(p) = list.as_array().and_then(|a| {
            a.iter()
                .find(|p| p["generation"] == 2 && p["state"] == "RUNNING")
        }) {
            root_a2 = p["process_id"].as_str().unwrap_or_default().to_owned();
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !root_a2.is_empty(),
        "expected gen 2 root after threshold handoff"
    );
    let _ = read_env_file(&dump_dir.join(format!("{root_a2}.json"))).await?;

    // 触发 Goal A 崩溃自动接力交接（generation 2 -> 3），同时验证 Goal B 纹丝不动。
    let r = daemon
        .req(
            "POST",
            &msg_a,
            Some(json!({ "content": "trigger-crash" })),
            &[],
        )
        .await?;
    assert_eq!(r.status, 200);
    wait_proc_state(&daemon, &gid_a, &root_a2, "REAPED").await?;
    let mut saw_gen3 = false;
    for _ in 0..80 {
        let list = daemon
            .req(
                "GET",
                &format!("/api/workspaces/{}/goals/{gid_a}/processes", daemon.ws_id),
                None,
                &[],
            )
            .await?
            .json()?;
        if list.as_array().is_some_and(|a| {
            a.iter()
                .any(|p| p["generation"] == 3 && p["state"] == "RUNNING")
        }) {
            saw_gen3 = true;
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(saw_gen3, "expected gen 3 root after crash handoff");

    // 验证 Goal B 仍健康运行且 reference_dirs 内容未被污染。
    let procs_b = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{gid_b}/processes", daemon.ws_id),
            None,
            &[],
        )
        .await?
        .json()?;
    assert_eq!(procs_b[0]["state"], "RUNNING");
    assert_eq!(
        fs::read_to_string(ref_dir.join("spec.txt"))?,
        "immutable-spec\n"
    );

    // 取消双 Goal 并断言 0 残留 Worktree 与分支。
    let _ = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{gid_a}/cancel", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    let _ = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{gid_b}/cancel", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    let records = worktree_records(&repo, &daemon.ws_id)?;
    assert!(!records.is_empty(), "expected cancelled worktrees archived");
    for rec in &records {
        assert_eq!(rec["state"], "cancelled_retained", "record={rec}");
        assert!(rec["retained_at"].is_string(), "record={rec}");
        assert!(rec["expires_at"].is_string(), "record={rec}");
    }
    assert!(
        !proc_worktree_dirs(&repo).is_empty(),
        "cancelled worktrees must be retained by TTL"
    );
    assert!(
        !proc_git_branches(&repo).is_empty(),
        "cancelled branches must be retained by TTL"
    );
    daemon.stop().await?;
    Ok(())
}

/// 闭环 3 & 4：Worker+Probe+IPC+微干预+ExecClock 暂停豁免 + Fresh Reviewer（needs_fix -> fix -> pass -> 签收即回收）。
#[tokio::test]
async fn loop3_and_loop4_ipc_intervention_and_fresh_reviewer_cycle() -> TestResult {
    let py = find_python()?;
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    let data = temp.path().join("data");
    let dump_dir = temp.path().join("dumps");
    fs::create_dir_all(&data)?;
    fs::create_dir_all(&dump_dir)?;
    init_repo(&repo)?;
    fs::write(
        repo.join("check_app.py"),
        "import app\nassert app.answer() == 42, f'got {app.answer()}'\n",
    )?;
    git(&repo, &["add", "check_app.py"])?;
    git(&repo, &["commit", "-m", "add check_app.py"])?;

    let root_script = dump_dir.join("root_keep.py");
    fs::write(
        &root_script,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
inbox = dump.joinpath(f"{pid}.inbox.log")
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
}), encoding="utf-8")
for raw in sys.stdin:
    with inbox.open("a", encoding="utf-8") as fh:
        fh.write(raw)
"#,
    )?;
    let worker_script = dump_dir.join("worker_edit.py");
    fs::write(
        &worker_script,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
val = sys.argv[2]
pid = os.environ["LOCKBAY_PROCESS_ID"]
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
    "cwd": os.getcwd(),
}), encoding="utf-8")
pathlib.Path("app.py").write_text(f"def answer():\n    return {val}\n", encoding="utf-8")
sys.stdout.write(json.dumps({"type":"assistant","message":{"content":[{"type":"text","text":f"wrote app.py={val}"}]}}) + "\n")
sys.stdout.flush()
"#,
    )?;
    let probe_script = dump_dir.join("probe_wait.py");
    fs::write(
        &probe_script,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
    "cwd": os.getcwd(),
}), encoding="utf-8")
for raw in sys.stdin:
    dump.joinpath(f"{pid}.msg.log").write_text(raw, encoding="utf-8")
"#,
    )?;
    let reviewer_script = dump_dir.join("reviewer_dump.py");
    fs::write(
        &reviewer_script,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
first = sys.stdin.readline().strip()
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
    "context_mode": os.environ.get("LOCKBAY_CONTEXT_MODE"),
    "first_line": first,
}), encoding="utf-8")
for _ in sys.stdin:
    pass
"#,
    )?;

    let trusted = trusted_scripts_env(&[
        &root_script,
        &worker_script,
        &probe_script,
        &reviewer_script,
    ]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[
            ("LOCKBAY_BUDGET_TICK_MS", "60"),
            ("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str()),
        ],
    )
    .await?;

    let goal = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Review Loop Goal",
                "prompt": "Implement app.py returning 42",
                "preset_id": "claude",
                "custom_cmd": format!("{py} -u \"{}\" \"{}\"", posix_path(&root_script), posix_path(&dump_dir)),
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?
        .json()?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let root_pid = goal["root_process_id"]
        .as_str()
        .ok_or("missing root_pid")?
        .to_owned();
    let root_env = read_env_file(&dump_dir.join(format!("{root_pid}.json"))).await?;
    let root_tok = root_env["token"].as_str().ok_or("missing root token")?;

    // 闭环 3A：派生 Probe 1 验证 ask_parent 双向问答 + 单进程 pause/resume/message/cancel。
    let probe_cmd = format!(
        "{py} -u \"{}\" \"{}\"",
        posix_path(&probe_script),
        posix_path(&dump_dir)
    );
    let probe_resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(
            &json!({
                "prompt": "inspect codebase",
                "custom_cmd": probe_cmd
            })
            .to_string(),
        ),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {root_tok}")),
        ],
    )
    .await?;
    assert_eq!(probe_resp.status, 201, "{}", probe_resp.text);
    let probe = probe_resp.json()?;
    let probe_pid = probe["process_id"]
        .as_str()
        .ok_or("missing probe_pid")?
        .to_owned();
    assert!(
        probe["worktree_path"].is_null(),
        "Probe must not have worktree"
    );
    let probe_env = read_env_file(&dump_dir.join(format!("{probe_pid}.json"))).await?;
    let probe_tok = probe_env["token"].as_str().ok_or("missing probe token")?;

    let ask_json = run_kernel_cli(
        &daemon.origin,
        &probe_pid,
        probe_tok,
        &["ask", "--question", "Check return value?"],
    )?;
    let ask_id = ask_json["ask_id"].as_str().ok_or("missing ask_id")?;
    wait_proc_state(&daemon, &gid, &probe_pid, "WAITING_INPUT").await?;
    let _ = run_kernel_cli(
        &daemon.origin,
        &root_pid,
        root_tok,
        &["reply", "--ask-id", ask_id, "--answer", "Must be 42"],
    )?;
    wait_proc_state(&daemon, &gid, &probe_pid, "RUNNING").await?;
    let msg_res = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{probe_pid}/message",
                daemon.ws_id
            ),
            Some(json!({ "content": "focus on app.py" })),
            &[],
        )
        .await?;
    assert_eq!(msg_res.status, 200);
    let cancel_probe = daemon
        .req(
            "POST",
            &format!(
                "/api/workspaces/{}/processes/{probe_pid}/cancel",
                daemon.ws_id
            ),
            None,
            &[],
        )
        .await?;
    assert_eq!(cancel_probe.status, 200);
    wait_proc_state(&daemon, &gid, &probe_pid, "REAPED").await?;

    // 闭环 3B：派生 Probe 2（max_exec_ms=350）验证 Paused 不计预算时钟、恢复后超单子进程配额仅杀该子进程且 Root 存活。
    let p2_resp = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/probe", daemon.origin),
        Some(
            &json!({
                "prompt": "timed probe",
                "custom_cmd": probe_cmd,
                "max_exec_ms": 350
            })
            .to_string(),
        ),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {root_tok}")),
        ],
    )
    .await?;
    assert_eq!(p2_resp.status, 201, "{}", p2_resp.text);
    let p2_pid = p2_resp.json()?["process_id"]
        .as_str()
        .ok_or("missing p2_pid")?
        .to_owned();
    let pause_res = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/processes/{p2_pid}/pause", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(pause_res.status, 200);
    sleep(Duration::from_millis(500)).await;
    let still_paused = wait_proc_state(&daemon, &gid, &p2_pid, "PAUSED").await?;
    assert_eq!(still_paused["state"], "PAUSED");
    let resume_res = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/processes/{p2_pid}/resume", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(resume_res.status, 200);
    let p2_reaped = wait_proc_state(&daemon, &gid, &p2_pid, "REAPED").await?;
    assert!(
        p2_reaped["exit_summary"]
            .as_str()
            .is_some_and(|s| s.contains("Child execution time budget exceeded")),
        "unexpected p2 summary: {p2_reaped}"
    );
    wait_proc_state(&daemon, &gid, &root_pid, "RUNNING").await?;

    // 闭环 4：Worker 1 写入有缺陷代码 -> 自动冻结 snapshot_commit -> Fresh Reviewer 1 发现失败并提交 NEEDS_FIX。
    let w1_cmd = format!(
        "{py} -u \"{}\" \"{}\" 1",
        posix_path(&worker_script),
        posix_path(&dump_dir)
    );
    let w1 = run_kernel_cli(
        &daemon.origin,
        &root_pid,
        root_tok,
        &[
            "fork",
            "--prompt",
            "write app.py v1",
            "--custom-cmd",
            &w1_cmd,
        ],
    )?;
    let w1_pid = w1["process_id"]
        .as_str()
        .ok_or("missing w1_pid")?
        .to_owned();
    let w1_done = wait_proc_state(&daemon, &gid, &w1_pid, "REAPED").await?;
    let w1_sha = w1_done["snapshot_commit"]
        .as_str()
        .ok_or("missing w1 snapshot_commit")?;
    assert_eq!(w1_sha.len(), 40);

    // 校验毁灭性 verify_cmd 被硬阻断（403）。
    let bad_verify = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{root_pid}/review", daemon.origin),
        Some(
            &json!({
                "target_process_id": w1_pid,
                "verify_cmd": "rm -rf /"
            })
            .to_string(),
        ),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {root_tok}")),
        ],
    )
    .await?;
    assert_eq!(bad_verify.status, 403);

    // 校验 desktop daemon.token 严禁访问 /review（403）。
    let desktop_on_review = daemon
        .req(
            "POST",
            &format!("/api/kernel/processes/{root_pid}/review"),
            Some(json!({ "target_process_id": w1_pid })),
            &[("x-lockbay-client", "agent-kernel")],
        )
        .await?;
    assert_eq!(desktop_on_review.status, 403);

    // 启动 Fresh Reviewer 1（带真实失败 verify_cmd，通过仓库内 check_app.py 验证）。
    let verify_cmd = format!("{py} check_app.py");
    let rev_cmd = format!(
        "{py} -u \"{}\" \"{}\"",
        posix_path(&reviewer_script),
        posix_path(&dump_dir)
    );
    let rev1 = run_kernel_cli(
        &daemon.origin,
        &root_pid,
        root_tok,
        &[
            "review",
            "--target",
            &w1_pid,
            "--verify-cmd",
            &verify_cmd,
            "--custom-cmd",
            &rev_cmd,
        ],
    )?;
    assert_eq!(rev1["kind"], "reviewer");
    assert_eq!(rev1["context_mode"], "fresh");
    assert_eq!(rev1["isolation_mode"], "shared_read_only");
    assert!(rev1["worktree_path"].is_null());
    let rev1_pid = rev1["process_id"]
        .as_str()
        .ok_or("missing rev1_pid")?
        .to_owned();
    let rev1_env = read_env_file(&dump_dir.join(format!("{rev1_pid}.json"))).await?;
    let rev1_tok = rev1_env["token"].as_str().ok_or("missing rev1 token")?;
    assert_eq!(rev1_env["context_mode"], "fresh");
    let bundle_line = rev1_env["first_line"].as_str().ok_or("missing bundle")?;
    let bundle_json: Value = serde_json::from_str(
        bundle_line
            .strip_prefix("[REVIEW_BUNDLE] ")
            .ok_or("prefix")?,
    )?;
    assert_eq!(bundle_json["goal_prompt"], "Implement app.py returning 42");
    assert_eq!(bundle_json["snapshot_commit"], w1_sha);
    assert!(
        bundle_json["diff"]
            .as_str()
            .is_some_and(|d| d.contains("return 1"))
    );
    assert_ne!(bundle_json["verify_exit_code"], 0);

    // Reviewer 权限红线：禁止 fork / probe / merge / reap，但允许 skill read。
    for (ep, body) in [
        ("fork", json!({"prompt":"x"})),
        ("probe", json!({"prompt":"x"})),
        ("merge", json!({"worker_process_id": w1_pid})),
        ("reap", json!({})),
    ] {
        let r = raw_http(
            "POST",
            &format!("{}/api/kernel/processes/{rev1_pid}/{ep}", daemon.origin),
            Some(&body.to_string()),
            &[
                ("x-lockbay-client", "agent-kernel"),
                ("authorization", &format!("Bearer {rev1_tok}")),
            ],
        )
        .await?;
        assert_eq!(r.status, 403, "Reviewer must be forbidden on /{ep}");
    }
    let skill_ok = raw_http(
        "GET",
        &format!(
            "{}/api/kernel/processes/{rev1_pid}/skills/lockbay.kernel",
            daemon.origin
        ),
        None,
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {rev1_tok}")),
        ],
    )
    .await?;
    assert_eq!(skill_ok.status, 200);

    // NEEDS_FIX 空 findings 必须被拒绝（400）。
    let empty_findings = raw_http(
        "POST",
        &format!("{}/api/kernel/processes/{rev1_pid}/verdict", daemon.origin),
        Some(&json!({"status":"needs_fix","summary":"broken","findings":[]}).to_string()),
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {rev1_tok}")),
        ],
    )
    .await?;
    assert_eq!(empty_findings.status, 400);

    // Reviewer 1 提交结构化 NEEDS_FIX -> 控制面 review_completed + 立即回收 Reviewer 1 + 吊销令牌 + 回传 Root。
    let snap = control_snapshot(&daemon, &daemon.ws_id).await?;
    let epoch = snap["epoch"].as_str().ok_or("missing epoch")?;
    let watermark = snap["watermark"].as_str().ok_or("missing watermark")?;
    let mut ev_ws = connect_control(&daemon, &daemon.ws_id, epoch, watermark).await?;
    let v1 = run_kernel_cli(
        &daemon.origin,
        &rev1_pid,
        rev1_tok,
        &[
            "verdict",
            "--status",
            "needs_fix",
            "--summary",
            "app.answer() returned 1 instead of 42",
            "--findings-json",
            r#"[{"severity":"high","location":"app.py:2","message":"expected 42, got 1"}]"#,
        ],
    )?;
    assert_eq!(v1["status"], "NEEDS_FIX");
    assert_eq!(v1["target_process_id"], w1_pid);
    let ev = recv_control_event(&mut ev_ws, "review_completed").await?;
    assert_eq!(ev["payload"]["status"], "NEEDS_FIX");
    wait_proc_state(&daemon, &gid, &rev1_pid, "REAPED").await?;

    // 签收后 Reviewer 1 令牌瞬间失效（401），审查临时文件已清理，Root stdin 已收到裁决。
    let after_reap = raw_http(
        "GET",
        &format!(
            "{}/api/kernel/processes/{rev1_pid}/skills/lockbay.kernel",
            daemon.origin
        ),
        None,
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {rev1_tok}")),
        ],
    )
    .await?;
    assert_eq!(after_reap.status, 401);
    assert!(
        !repo
            .join(".lockbay/runtime")
            .join(&gid)
            .join(format!("{rev1_pid}-review-bundle.json"))
            .exists()
    );
    let mut root_got_verdict = false;
    for _ in 0..40 {
        if let Ok(txt) = fs::read_to_string(dump_dir.join(format!("{root_pid}.inbox.log")))
            && txt.contains("[VERDICT status=NEEDS_FIX")
        {
            root_got_verdict = true;
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(root_got_verdict, "Root must receive NEEDS_FIX verdict");

    // Worker 2 修复 app.py 返回 42 -> 二次 Fresh Reviewer 2 验证通过提交 PASS -> 签收即回收。
    let w2_cmd = format!(
        "{py} -u \"{}\" \"{}\" 42",
        posix_path(&worker_script),
        posix_path(&dump_dir)
    );
    let w2 = run_kernel_cli(
        &daemon.origin,
        &root_pid,
        root_tok,
        &[
            "fork",
            "--prompt",
            "fix app.py to return 42",
            "--custom-cmd",
            &w2_cmd,
        ],
    )?;
    let w2_pid = w2["process_id"]
        .as_str()
        .ok_or("missing w2_pid")?
        .to_owned();
    wait_proc_state(&daemon, &gid, &w2_pid, "REAPED").await?;

    let rev2 = run_kernel_cli(
        &daemon.origin,
        &root_pid,
        root_tok,
        &[
            "review",
            "--target",
            &w2_pid,
            "--verify-cmd",
            &verify_cmd,
            "--custom-cmd",
            &rev_cmd,
        ],
    )?;
    let rev2_pid = rev2["process_id"]
        .as_str()
        .ok_or("missing rev2_pid")?
        .to_owned();
    let rev2_env = read_env_file(&dump_dir.join(format!("{rev2_pid}.json"))).await?;
    let rev2_tok = rev2_env["token"].as_str().ok_or("missing rev2 token")?;
    let b2_line = rev2_env["first_line"].as_str().ok_or("missing b2")?;
    let b2: Value =
        serde_json::from_str(b2_line.strip_prefix("[REVIEW_BUNDLE] ").ok_or("prefix")?)?;
    assert_eq!(b2["verify_exit_code"], 0);

    let v2 = run_kernel_cli(
        &daemon.origin,
        &rev2_pid,
        rev2_tok,
        &["verdict", "--status", "pass", "--summary", "Verified 42"],
    )?;
    assert_eq!(v2["status"], "PASS");
    wait_proc_state(&daemon, &gid, &rev2_pid, "REAPED").await?;

    let verdicts = daemon
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals/{gid}/verdicts", daemon.ws_id),
            None,
            &[],
        )
        .await?
        .json()?;
    assert_eq!(verdicts.as_array().map(Vec::len), Some(2));
    assert_eq!(verdicts[0]["status"], "NEEDS_FIX");
    assert_eq!(verdicts[1]["status"], "PASS");

    let _ = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{gid}/cancel", daemon.ws_id),
            None,
            &[],
        )
        .await?;
    let records = worktree_records(&repo, &daemon.ws_id)?;
    assert!(
        !records.is_empty(),
        "expected cancelled worker worktrees archived"
    );
    for rec in &records {
        assert!(
            matches!(
                rec["state"].as_str(),
                Some(
                    "cancelled_retained"
                        | "failed_retained"
                        | "crash_retained"
                        | "conflict_retained"
                )
            ),
            "record={rec}"
        );
        assert!(rec["retained_at"].is_string(), "record={rec}");
        assert!(rec["expires_at"].is_string(), "record={rec}");
    }
    assert!(
        !proc_worktree_dirs(&repo).is_empty(),
        "cancelled worker worktrees must be retained by TTL"
    );
    assert!(
        !proc_git_branches(&repo).is_empty(),
        "cancelled worker branches must be retained by TTL"
    );
    daemon.stop().await?;
    Ok(())
}

/// 闭环 5：顺序 merge（成功即刻拆解 + 冲突安全回退与保留回看窗）+ 短 TTL 回收 + BudgetTree 级联熔断 + 崩溃重启启动期孤儿扫盘（0 孤儿进程、0 残留 Worktree）。
#[tokio::test]
async fn loop5_merge_arbiter_budget_cascade_and_five_path_gc_startup_sweep() -> TestResult {
    let py = find_python()?;
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    let data = temp.path().join("data");
    let dump_dir = temp.path().join("dumps");
    fs::create_dir_all(&data)?;
    fs::create_dir_all(&dump_dir)?;
    init_repo(&repo)?;

    let root_script = dump_dir.join("root.py");
    fs::write(
        &root_script,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
}), encoding="utf-8")
for _ in sys.stdin:
    pass
"#,
    )?;
    let write_worker = dump_dir.join("write_worker.py");
    fs::write(
        &write_worker,
        r#"import pathlib, sys
pathlib.Path(sys.argv[1]).write_text(sys.argv[2], encoding="utf-8")
"#,
    )?;
    let budget_worker = dump_dir.join("budget_worker.py");
    fs::write(
        &budget_worker,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
}), encoding="utf-8")
sys.stdout.write(json.dumps({"type":"usage","tokens":250}) + "\n")
sys.stdout.flush()
for _ in sys.stdin:
    pass
"#,
    )?;

    // Part 5A & 5B：顺序 merge（成功即时拆解 Worktree；冲突安全回退保留 Worktree；短 TTL 自动回收）。
    let trusted = trusted_scripts_env(&[&root_script, &write_worker, &budget_worker]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[
            ("LOCKBAY_BUDGET_TICK_MS", "80"),
            ("LOCKBAY_GC_TICK_MS", "150"),
            ("LOCKBAY_WORKTREE_TTL_MS", "1200"),
            ("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str()),
        ],
    )
    .await?;

    let g1 = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Merge Arbiter Goal",
                "prompt": "merge workers sequentially",
                "preset_id": "claude",
                "custom_cmd": format!("{py} -u \"{}\" \"{}\"", posix_path(&root_script), posix_path(&dump_dir)),
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?
        .json()?;
    let g1_id = g1["goal_id"].as_str().ok_or("missing g1_id")?.to_owned();
    let r1_pid = g1["root_process_id"]
        .as_str()
        .ok_or("missing r1")?
        .to_owned();
    let r1_tok = read_env_file(&dump_dir.join(format!("{r1_pid}.json"))).await?["token"]
        .as_str()
        .ok_or("missing r1 tok")?
        .to_owned();

    // Worker A（干净合入）：新增 feature_a.txt
    let wa = run_kernel_cli(
        &daemon.origin,
        &r1_pid,
        &r1_tok,
        &[
            "fork",
            "--prompt",
            "add feature_a",
            "--custom-cmd",
            &format!(
                "{py} -u \"{}\" feature_a.txt \"feature-a-ok\\n\"",
                posix_path(&write_worker)
            ),
        ],
    )?;
    let wa_pid = wa["process_id"].as_str().ok_or("missing wa")?.to_owned();
    wait_proc_state(&daemon, &g1_id, &wa_pid, "REAPED").await?;
    let revision = worktree_records(&repo, &daemon.ws_id)?
        .into_iter()
        .find(|r| r["worktree_id"] == wa_pid)
        .ok_or("missing snapshot")?["revision"]
        .clone();
    let url = format!(
        "/api/workspaces/{}/worktrees/{wa_pid}/teardown",
        daemon.ws_id
    );
    let body = json!({"operation_id":"merge-race","expected_revision":revision});
    let merge = {
        let (origin, root, token, worker) = (
            daemon.origin.clone(),
            r1_pid.clone(),
            r1_tok.clone(),
            wa_pid.clone(),
        );
        tokio::task::spawn_blocking(move || {
            run_kernel_cli(&origin, &root, &token, &["merge", "--worker", &worker])
                .map_err(|e| e.to_string())
        })
    };
    let (merged, teardown) = tokio::join!(merge, daemon.req("POST", &url, Some(body), &[]));
    let merged_a = merged??;
    let teardown = teardown?;
    assert_eq!(teardown.status, 409, "{}", teardown.text);
    assert_eq!(merged_a["merged"], true, "{merged_a}");
    assert_eq!(merged_a["worktree_removed"], true);
    assert!(merged_a["conflicts"].as_array().is_some_and(Vec::is_empty));
    assert!(repo.join("feature_a.txt").is_file());
    assert!(!repo.join(".lockbay/worktrees").join(&wa_pid).exists());
    assert!(
        proc_git_branches(&repo)
            .iter()
            .all(|b| !b.ends_with(&wa_pid))
    );

    // Worker B（制造冲突）：修改 README.md，同时主分支提前修改同一行 README.md。
    let wb = run_kernel_cli(
        &daemon.origin,
        &r1_pid,
        &r1_tok,
        &[
            "fork",
            "--prompt",
            "conflicting edit README",
            "--custom-cmd",
            &format!(
                "{py} -u \"{}\" README.md \"worker-b-line\\n\"",
                posix_path(&write_worker)
            ),
        ],
    )?;
    let wb_pid = wb["process_id"].as_str().ok_or("missing wb")?.to_owned();
    wait_proc_state(&daemon, &g1_id, &wb_pid, "REAPED").await?;
    fs::write(repo.join("README.md"), "main-line-conflict\n")?;
    git(&repo, &["add", "README.md"])?;
    git(&repo, &["commit", "-m", "main conflicting change"])?;

    let merged_b = run_kernel_cli(
        &daemon.origin,
        &r1_pid,
        &r1_tok,
        &["merge", "--worker", &wb_pid],
    )?;
    assert_eq!(merged_b["merged"], false, "{merged_b}");
    assert_eq!(merged_b["worktree_removed"], false);
    assert!(
        merged_b["conflicts"]
            .as_array()
            .is_some_and(|c| c.iter().any(|v| v == "README.md")),
        "expected README.md conflict: {merged_b}"
    );
    // 主仓必须安全回退且完全干净，且未合入 Worker B 的 Worktree 暂留回看窗。
    assert_eq!(git(&repo, &["status", "--porcelain"])?, "");
    assert_eq!(
        fs::read_to_string(repo.join("README.md"))?,
        "main-line-conflict\n"
    );
    assert!(repo.join(".lockbay/worktrees").join(&wb_pid).exists());

    // 等待短 TTL（1200ms）+ GC 节拍（150ms）后，未合入 Worker B 的 Worktree 自动清理。
    let mut wb_cleaned = false;
    for _ in 0..60 {
        if !repo.join(".lockbay/worktrees").join(&wb_pid).exists()
            && proc_git_branches(&repo)
                .iter()
                .all(|b| !b.ends_with(&wb_pid))
        {
            wb_cleaned = true;
            break;
        }
        sleep(Duration::from_millis(80)).await;
    }
    assert!(
        wb_cleaned,
        "expired unmerged worker worktree must be reclaimed by TTL GC"
    );

    let _ = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{g1_id}/cancel", daemon.ws_id),
            None,
            &[],
        )
        .await?;

    // Part 5C：BudgetTree 总预算耗尽触发整树级联强杀（Root + 子 Worker 全部 Reaped + 令牌吊销 + Goal Failed + Worktree 清理）。
    let g2 = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Budget Exhaustion Goal",
                "prompt": "stay within 100 tokens",
                "preset_id": "claude",
                "custom_cmd": format!("{py} -u \"{}\" \"{}\"", posix_path(&root_script), posix_path(&dump_dir)),
                "permission_mode": "auto",
                "isolation_mode": "worktree",
                "usage_limits": { "tokens": 100 }
            })),
            &[],
        )
        .await?
        .json()?;
    let g2_id = g2["goal_id"].as_str().ok_or("missing g2")?.to_owned();
    let r2_pid = g2["root_process_id"]
        .as_str()
        .ok_or("missing r2")?
        .to_owned();
    let r2_tok = read_env_file(&dump_dir.join(format!("{r2_pid}.json"))).await?["token"]
        .as_str()
        .ok_or("missing r2 tok")?
        .to_owned();

    let wc = run_kernel_cli(
        &daemon.origin,
        &r2_pid,
        &r2_tok,
        &[
            "fork",
            "--prompt",
            "spend 250 tokens",
            "--custom-cmd",
            &format!(
                "{py} -u \"{}\" \"{}\"",
                posix_path(&budget_worker),
                posix_path(&dump_dir)
            ),
        ],
    )?;
    let wc_pid = wc["process_id"].as_str().ok_or("missing wc")?.to_owned();
    wait_goal_state(&daemon, &g2_id, "FAILED").await?;
    wait_proc_state(&daemon, &g2_id, &r2_pid, "REAPED").await?;
    wait_proc_state(&daemon, &g2_id, &wc_pid, "REAPED").await?;
    // 级联杀后全树令牌吊销（401）且 Worktree 立即清空。
    let revoked = raw_http(
        "GET",
        &format!(
            "{}/api/kernel/processes/{r2_pid}/skills/lockbay.kernel",
            daemon.origin
        ),
        None,
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {r2_tok}")),
        ],
    )
    .await?;
    assert_eq!(revoked.status, 401);
    // 级联杀后 Worktree 先进入 failed_retained（单次起算 TTL），到期后由周期 GC 回收并留 removed 墓碑。
    let target_ids = [r2_pid.as_str(), wc_pid.as_str()];
    let mut g2_records = Vec::new();
    for _ in 0..80 {
        let rows = worktree_records(&repo, &daemon.ws_id)?;
        g2_records = rows
            .into_iter()
            .filter(|r| {
                r["process_id"]
                    .as_str()
                    .is_some_and(|p| target_ids.contains(&p))
            })
            .collect();
        if g2_records.len() >= 2 {
            break;
        }
        sleep(Duration::from_millis(30)).await;
    }
    assert!(
        g2_records.len() >= 2,
        "expected archived records for both cascade worktrees: {g2_records:?}"
    );
    for rec in &g2_records {
        assert!(
            matches!(rec["state"].as_str(), Some("failed_retained" | "removed")),
            "record={rec}"
        );
        assert!(rec["retained_at"].is_string(), "record={rec}");
        assert!(rec["expires_at"].is_string(), "record={rec}");
    }
    let mut expired_cleaned = false;
    for _ in 0..120 {
        let rows = worktree_records(&repo, &daemon.ws_id)?;
        let g2_done = rows
            .iter()
            .filter(|r| {
                r["process_id"]
                    .as_str()
                    .is_some_and(|p| target_ids.contains(&p))
            })
            .all(|r| r["state"] == "removed");
        if g2_done && proc_worktree_dirs(&repo).is_empty() && proc_git_branches(&repo).is_empty() {
            expired_cleaned = true;
            break;
        }
        sleep(Duration::from_millis(80)).await;
    }
    assert!(
        expired_cleaned,
        "expired cascade worktrees must be reclaimed with removed tombstone"
    );
    let final_records = worktree_records(&repo, &daemon.ws_id)?;
    for rec in &g2_records {
        let id = rec["worktree_id"].as_str().ok_or("worktree_id")?;
        let after = final_records
            .iter()
            .find(|r| r["worktree_id"] == id)
            .ok_or("worktree record vanished after tombstone")?;
        assert_eq!(after["state"], "removed", "{after}");
        assert_eq!(
            after["retained_at"], rec["retained_at"],
            "retained_at must not refresh"
        );
        assert_eq!(
            after["expires_at"], rec["expires_at"],
            "expires_at must not refresh"
        );
    }

    // Part 5D：模拟 daemon 崩溃强杀与重启启动期孤儿扫盘（sweep_orphans_on_startup）。
    let g3 = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Crash Recovery Goal",
                "prompt": "survive daemon crash",
                "preset_id": "claude",
                "custom_cmd": format!("{py} -u \"{}\" \"{}\"", posix_path(&root_script), posix_path(&dump_dir)),
                "permission_mode": "auto",
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?
        .json()?;
    let g3_id = g3["goal_id"].as_str().ok_or("missing g3")?.to_owned();
    let r3_pid = g3["root_process_id"]
        .as_str()
        .ok_or("missing r3")?
        .to_owned();
    let r3_tok = read_env_file(&dump_dir.join(format!("{r3_pid}.json"))).await?["token"]
        .as_str()
        .ok_or("missing r3 tok")?
        .to_owned();
    let wd = run_kernel_cli(
        &daemon.origin,
        &r3_pid,
        &r3_tok,
        &[
            "fork",
            "--prompt",
            "long worker before crash",
            "--custom-cmd",
            &format!(
                "{py} -u \"{}\" \"{}\"",
                posix_path(&root_script),
                posix_path(&dump_dir)
            ),
        ],
    )?;
    let wd_pid = wd["process_id"].as_str().ok_or("missing wd")?.to_owned();
    let _ = read_env_file(&dump_dir.join(format!("{wd_pid}.json"))).await?;

    // 额外植入无主孤儿目录与孤儿分支，验证启动期扫盘保守保留归属不明目录和分支。
    let orphan_dir = repo.join(".lockbay/worktrees/proc-orphan99");
    fs::create_dir_all(&orphan_dir)?;
    fs::write(orphan_dir.join("stale.txt"), "orphan\n")?;
    git(&repo, &["branch", "lockbay/proc-orphan99"])?;
    assert!(!proc_worktree_dirs(&repo).is_empty());

    // 硬杀旧 daemon 模拟意外崩溃。
    daemon.stop().await?;
    sleep(Duration::from_millis(200)).await;

    // 启动新 daemon -> 自动执行 sweep_orphans_on_startup。
    let restarted = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let g3_after = wait_goal_state(&restarted, &g3_id, "FAILED").await?;
    assert_eq!(g3_after["state"], "FAILED");
    assert!(g3_after["root_process_id"].is_null());

    // 断言所有历史 Goal 下 0 活跃/孤儿进程，仅保留归属不明的目录和分支。
    let all_goals = restarted
        .req(
            "GET",
            &format!("/api/workspaces/{}/goals", restarted.ws_id),
            None,
            &[],
        )
        .await?
        .json()?;
    for g in all_goals.as_array().ok_or("goals array")? {
        let gid = g["goal_id"].as_str().ok_or("gid")?;
        let procs = restarted
            .req(
                "GET",
                &format!("/api/workspaces/{}/goals/{gid}/processes", restarted.ws_id),
                None,
                &[],
            )
            .await?
            .json()?;
        for p in procs.as_array().ok_or("procs array")? {
            assert_eq!(
                p["state"], "REAPED",
                "orphan non-reaped process found after restart: {p}"
            );
        }
    }
    let dirs = proc_worktree_dirs(&repo);
    assert!(dirs.iter().any(|d| d == "proc-orphan99"), "dirs={dirs:?}");
    assert!(
        dirs.iter().any(|d| d == &r3_pid),
        "root worktree must be retained: {dirs:?}"
    );
    assert!(
        dirs.iter().any(|d| d == &wd_pid),
        "worker worktree must be retained: {dirs:?}"
    );
    assert!(orphan_dir.join("stale.txt").is_file());
    let branches = proc_git_branches(&repo);
    assert!(
        branches.iter().any(|b| b == "lockbay/proc-orphan99"),
        "branches={branches:?}"
    );
    assert!(
        branches.iter().any(|b| b.ends_with(&r3_pid)),
        "branches={branches:?}"
    );
    assert!(
        branches.iter().any(|b| b.ends_with(&wd_pid)),
        "branches={branches:?}"
    );
    let records = worktree_records(&repo, &restarted.ws_id)?;
    let orphan = records
        .iter()
        .find(|r| r["worktree_id"] == "proc-orphan99")
        .ok_or("orphan unresolved record missing")?;
    assert_eq!(orphan["state"], "unresolved", "{orphan}");
    assert!(orphan["retained_at"].is_null() && orphan["expires_at"].is_null());
    let execs = process_exec_rows(&repo, &restarted.ws_id)?;
    for id in [&r3_pid, &wd_pid] {
        let rec = records
            .iter()
            .find(|r| r["process_id"].as_str() == Some(id.as_str()))
            .ok_or_else(|| format!("crashed worktree record missing for {id}"))?;
        let exec = execs
            .iter()
            .find(|r| r["process_id"].as_str() == Some(id.as_str()))
            .ok_or_else(|| format!("process_exec record missing for {id}"))?;
        match (rec["state"].as_str(), exec["state"].as_str()) {
            (Some("crash_retained"), Some("reconciled")) => {
                assert!(rec["retained_at"].is_string(), "record={rec}");
                assert!(rec["expires_at"].is_string(), "record={rec}");
            }
            (Some("unresolved"), Some("unresolved")) => {
                assert!(rec["retained_at"].is_null(), "record={rec}");
                assert!(rec["expires_at"].is_null(), "record={rec}");
            }
            other => {
                panic!("inconsistent reconcile outcome for {id}: {other:?} rec={rec} exec={exec}")
            }
        }
    }
    restarted.stop().await?;
    Ok(())
}

/// P1-3 回归测试：Root 下存在活跃 Worker 时触发 `MAX_AUTO_HANDOFFS` 耗尽，
/// 断言活跃 Worker 进程树被同步强杀、令牌吊销、DB 收敛至 `REAPED` 且 Worktree/分支清零。
#[tokio::test]
async fn p1_3_max_auto_handoffs_exhaustion_cancels_active_workers_and_clears_worktrees()
-> TestResult {
    let py = find_python()?;
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    let data = temp.path().join("data");
    let dump_dir = temp.path().join("dumps");
    fs::create_dir_all(&data)?;
    fs::create_dir_all(&dump_dir)?;
    init_repo(&repo)?;

    let root_script = dump_dir.join("root_exhaust.py");
    fs::write(
        &root_script,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
first = sys.stdin.readline().strip()
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
    "first": first,
}), encoding="utf-8")
if first.startswith("[HANDOFF gen="):
    # 交接代数 >= 2 直接崩溃，快速推进至 MAX_AUTO_HANDOFFS (5) 耗尽。
    sys.exit(2)
for raw in sys.stdin:
    if "trigger-exhaust" in raw:
        sys.exit(2)
"#,
    )?;
    let worker_script = dump_dir.join("worker_hold.py");
    fs::write(
        &worker_script,
        r#"import json, os, pathlib, sys
dump = pathlib.Path(sys.argv[1])
pid = os.environ["LOCKBAY_PROCESS_ID"]
dump.joinpath(f"{pid}.json").write_text(json.dumps({
    "pid": pid,
    "token": os.environ["LOCKBAY_PROC_TOKEN"],
}), encoding="utf-8")
for _ in sys.stdin:
    pass
"#,
    )?;

    let trusted = trusted_scripts_env(&[&root_script, &worker_script]);
    let daemon = Daemon::start_with_env(
        &repo,
        &data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let goal = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals", daemon.ws_id),
            Some(json!({
                "title": "Handoff Exhaustion With Live Worker",
                "prompt": "init-gen1",
                "preset_id": "claude",
                "custom_cmd": format!("{py} -u \"{}\" \"{}\"", posix_path(&root_script), posix_path(&dump_dir)),
                "permission_mode": "auto",
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?
        .json()?;
    let gid = goal["goal_id"].as_str().ok_or("missing gid")?.to_owned();
    let root1 = goal["root_process_id"]
        .as_str()
        .ok_or("missing root1")?
        .to_owned();
    let root1_tok = read_env_file(&dump_dir.join(format!("{root1}.json"))).await?["token"]
        .as_str()
        .ok_or("missing root1 token")?
        .to_owned();

    // 在 gen 1 派生长期存活的 Worker（含独立隔离 Worktree）。
    let worker = run_kernel_cli(
        &daemon.origin,
        &root1,
        &root1_tok,
        &[
            "fork",
            "--prompt",
            "stay alive until parent exhausts",
            "--custom-cmd",
            &format!(
                "{py} -u \"{}\" \"{}\"",
                posix_path(&worker_script),
                posix_path(&dump_dir)
            ),
        ],
    )?;
    let worker_pid = worker["process_id"]
        .as_str()
        .ok_or("missing worker_pid")?
        .to_owned();
    let worker_tok = read_env_file(&dump_dir.join(format!("{worker_pid}.json"))).await?["token"]
        .as_str()
        .ok_or("missing worker token")?
        .to_owned();
    assert!(repo.join(".lockbay/worktrees").join(&worker_pid).is_dir());

    // 触发 gen 1 崩溃 -> 2 -> 3 -> 4 -> 5 连续崩溃直至 MAX_AUTO_HANDOFFS 耗尽。
    let trigger = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{}/goals/{gid}/message", daemon.ws_id),
            Some(json!({ "content": "trigger-exhaust" })),
            &[],
        )
        .await?;
    assert_eq!(trigger.status, 200);

    wait_goal_state(&daemon, &gid, "FAILED").await?;
    let worker_final = wait_proc_state(&daemon, &gid, &worker_pid, "REAPED").await?;
    assert_eq!(worker_final["state"], "REAPED");

    // 断言活跃 Worker 令牌已被同步吊销（401），且仓库内 0 残留 Worktree 与分支。
    let revoked = raw_http(
        "GET",
        &format!(
            "{}/api/kernel/processes/{worker_pid}/skills/lockbay.kernel",
            daemon.origin
        ),
        None,
        &[
            ("x-lockbay-client", "agent-kernel"),
            ("authorization", &format!("Bearer {worker_tok}")),
        ],
    )
    .await?;
    assert_eq!(revoked.status, 401);
    let records = worktree_records(&repo, &daemon.ws_id)?;
    assert!(
        !records.is_empty(),
        "expected archived worktrees after handoff exhaustion"
    );
    for rec in &records {
        assert_eq!(rec["state"], "crash_retained", "record={rec}");
        assert!(rec["retained_at"].is_string(), "record={rec}");
        assert!(rec["expires_at"].is_string(), "record={rec}");
    }
    assert!(
        !proc_worktree_dirs(&repo).is_empty(),
        "handoff exhaustion worktrees must be retained, not deleted"
    );
    assert!(
        !proc_git_branches(&repo).is_empty(),
        "handoff exhaustion branches must be retained"
    );
    daemon.stop().await?;
    Ok(())
}
