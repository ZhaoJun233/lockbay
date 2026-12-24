use super::{
    child_monitor::{ChildMeta, ChildMonitorSpec, spawn_child_monitors},
    child_prep::{
        ChildLaunchRequest, SpawnRollback, allocate_process_id, build_child_env, compose_prompt,
        ensure_skills_index, prepare_child_cwd, resolve_child_spec, rollback_child_spawn,
        rollback_error,
    },
    child_proc::{ExecClock, LiveChild},
    drivers::{AgentDriver, LaunchInput},
    exec_launch::{LaunchArgs, PreparedExec, prepare_launch},
    exec_lifecycle::{ExecRecordGuard, fail_and_rollback},
    fork::{MAX_CONCURRENT_CHILDREN_PER_GOAL, validate_fork_limits},
    input_queue::{InputQueue, StartupGate},
    provider,
    rpc_wire::KernelNotice,
    runner::{ExecStreams, ExecutionRunner, RunningExec},
    service::KernelInner,
    token::ProcessClaims,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{CapMask, ExecKey, IsolationMode, ProcessId, ProcessKind, ProcessState};
use lockbay_store::{NewProcess, ProcessStatePatch};
use std::{
    path::Path,
    sync::{Arc, Mutex, atomic::AtomicBool},
};

pub(super) use super::child_preauth::{
    ChildSpawnInput, PreauthRequest, load_goal_parent, precheck_child_spawn_locked,
};

pub(super) fn spawn_child(
    inner: &Arc<KernelInner>,
    claims: &ProcessClaims,
    repo_root: &Path,
    terminals: Terminals,
    input: ChildSpawnInput,
) -> Result<ProcessView> {
    let lock = inner.coord.goal_lock(&claims.goal_id);
    let _guard = lock
        .lock()
        .map_err(|_| E::Conflict("goal lock poisoned".into()))?;
    spawn_child_locked(inner, claims, repo_root, terminals, input)
}

fn launch_child_registered(
    inner: &Arc<KernelInner>,
    runner: &dyn ExecutionRunner,
    driver: Arc<dyn AgentDriver>,
    args: LaunchArgs<'_>,
    build_live: impl FnOnce(Box<dyn RunningExec>, ExecRecordGuard) -> LiveChild,
) -> Result<(Arc<Mutex<LiveChild>>, ExecStreams, ExecKey)> {
    let process_id = args.process_id.clone();
    let prepared = prepare_launch(inner, runner, driver, args, |_| Ok(()))?;
    let PreparedExec {
        exec,
        identity,
        exec_key,
        target,
        ..
    } = prepared;
    tracing::debug!(
        pid = identity.pid,
        "child execution identity registered before activation"
    );
    let guard = ExecRecordGuard::new(inner, target.clone());
    let live = Arc::new(Mutex::new(build_live(exec, guard)));
    inner.children.insert(process_id.clone(), Arc::clone(&live));
    let streams = {
        let mut child = live.lock().unwrap_or_else(|e| e.into_inner());
        match child.handle.activate() {
            Ok(streams) => streams,
            Err(err) => {
                let err = fail_and_rollback(inner, &target, child.handle.as_mut(), err);
                drop(child);
                inner.children.remove(&process_id);
                return Err(err);
            }
        }
    };
    Ok((live, streams, exec_key))
}

#[rustfmt::skip]
pub(super) fn spawn_child_locked(
    inner: &Arc<KernelInner>,
    claims: &ProcessClaims,
    repo_root: &Path,
    terminals: Terminals,
    input: ChildSpawnInput,
) -> Result<ProcessView> {
    if inner.is_shutting_down() { return Err(E::Conflict("Daemon is shutting down".into())); }
    inner.ensure_reconciled(&claims.workspace_id)?;
    let prompt = input.prompt.trim().to_owned();
    if prompt.is_empty() { return Err(E::Invalid("child prompt must be non-empty".into())); }
    provider::validate_extra_env(&input.extra_env)?;
    let live_ids = inner.children.live_ids_for_goal(&claims.goal_id);
    let next_depth = validate_fork_limits(claims.depth, live_ids.len())?;
    let db = db_path(repo_root)?;
    let (goal, parent) = load_goal_parent(claims, repo_root)?;
    provider::authorize_spawn(input.kind, input.preset_id.as_deref(), input.custom_cmd.as_deref(), &parent, &goal)?;
    super::child_preauth::ensure_budget_allows_child(claims, repo_root)?;
    let isolation_mode = if input.kind == ProcessKind::Worker { IsolationMode::Worktree } else { IsolationMode::SharedReadOnly };
    let spec = resolve_child_spec(repo_root, &parent, ChildLaunchRequest {
        preset_override: input.preset_id.clone(), model_name: input.model_name.clone(),
        reasoning_effort: input.reasoning_effort.clone(), custom_cmd: input.custom_cmd.as_deref(),
    })?;
    let proc_id: ProcessId = allocate_process_id()?;
    let live_now = inner.children.live_ids_for_goal(&claims.goal_id);
    let _spawn_guard = inner.spawning.try_reserve_child(proc_id.clone(), claims.goal_id.clone(), &live_now, MAX_CONCURRENT_CHILDREN_PER_GOAL)?;
    let reservation = (input.kind == ProcessKind::Worker).then(|| inner.lock_worktree_arbiter()).transpose()?;
    let (cwd, worktree_path, created_wt) = prepare_child_cwd(input.kind, repo_root, &proc_id)?;
    let cap_mask = CapMask::for_kind(input.kind);
    let rollback = |err: E| {
        let target = SpawnRollback { db: &db, ws_id: &claims.workspace_id, goal_id: &claims.goal_id, proc_id: &proc_id, wt: created_wt.as_ref() };
        rollback_error(err, rollback_child_spawn(inner, target))
    };
    inner.coord.register_process(&proc_id, &claims.goal_id);
    let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
    super::control_events::create_process(inner, &mut board, &claims.workspace_id, &NewProcess {
        process_id: proc_id.clone(), goal_id: claims.goal_id.clone(), parent_id: Some(claims.process_id.clone()),
        kind: input.kind, isolation_mode, context_mode: input.context_mode, cap_mask, depth: next_depth, generation: 1,
        preset_id: spec.preset_id.clone(), model_name: spec.model_name.clone(),
        reasoning_effort: spec.reasoning_effort.clone(), worktree_path: worktree_path.clone(),
    })?;
    let running = super::control_events::update_process_state(inner, &mut board, &claims.workspace_id, &proc_id, &ProcessStatePatch {
        next_state: ProcessState::Running, worktree_path: None, snapshot_commit: input.snapshot_commit, exit_summary: None,
    })?;
    drop(board);
    let skills_index = ensure_skills_index(inner, repo_root, claims.goal_id.as_str());
    if let Err(err) = terminals.open_process_channel(proc_id.as_safe_id()) { return Err(rollback(err)); }
    let env = build_child_env(inner, claims, &proc_id, (input.kind, &spec, &skills_index));
    if input.kind == ProcessKind::Worker { super::worktree_archive::record_worker_spawned(&db, &claims.workspace_id, claims.goal_id.as_str(), proc_id.as_str(), &cwd).map_err(&rollback)?; }
    drop(reservation);
    let driver = super::drivers::driver_for(&spec.preset_id).map_err(&rollback)?;
    let cancel = Arc::new(AtomicBool::new(false));
    let launch_args = LaunchArgs {
        input: LaunchInput {
            preset_id: spec.preset_id.clone(), repo_root: repo_root.to_path_buf(),
            model_name: spec.model_name.clone(), reasoning_effort: spec.reasoning_effort.clone(),
            custom_cmd: input.custom_cmd.clone(), permission: goal.permission_mode, role: input.kind,
            isolation: isolation_mode, session_id: None, extra_env: input.extra_env.clone(),
        },
        goal_id: &claims.goal_id, process_id: &proc_id, cwd: &cwd, generation: 1, exec_seq: 1,
        depth: next_depth, env,
        workspace_id: &claims.workspace_id, db_path: &db,
    };
    let (live_arc, streams, exec_key) = launch_child_registered(inner, inner.runner.as_ref(), Arc::clone(&driver), launch_args, |exec, record| LiveChild {
        process_id: proc_id.clone(), goal_id: claims.goal_id.clone(), workspace_id: claims.workspace_id.clone(),
        db_path: db.clone(), cancel: Arc::clone(&cancel), clock: ExecClock::start_running(),
        max_exec_ms: input.max_exec_ms, stdin: None, handle: exec, record,
    }).map_err(&rollback)?;
    let Some(stdin) = streams.stdin else {
        let err = E::Io(std::io::Error::other("missing child stdin pipe"));
        if let Some(arc) = inner.children.remove(&proc_id) {
            arc.lock().unwrap_or_else(|e| e.into_inner()).kill_tree();
        }
        return Err(rollback(err));
    };
    let gate = StartupGate::new();
    live_arc.lock().unwrap_or_else(|e| e.into_inner()).stdin = Some(InputQueue::start(stdin));
    spawn_child_monitors(inner, ChildMonitorSpec {
        meta: ChildMeta {
            workspace_id: claims.workspace_id.clone(), goal_id: claims.goal_id.clone(), proc_id: proc_id.clone(),
            kind: input.kind, repo_root: repo_root.to_path_buf(), db_path: db.clone(),
            terminals, cancel, gate: gate.clone(),
        },
        driver, exec_key, stdout: streams.stdout, stderr: streams.stderr,
    });
    let initial = compose_prompt(&prompt, input.summary_context.as_deref());
    let sent = live_arc.lock().unwrap_or_else(|e| e.into_inner()).send_line(&initial);
    if let Err(err) = sent {
        let exited = live_arc.lock().unwrap_or_else(|e| e.into_inner()).handle.try_wait().is_ok_and(|facts| facts.is_some());
        if !exited {
            gate.abort();
            if let Some(arc) = inner.children.remove(&proc_id) { arc.lock().unwrap_or_else(|e| e.into_inner()).kill_tree(); }
            return Err(rollback(err));
        }
    }
    gate.commit();
    let view = ProcessView::from(running);
    inner.emit(KernelNotice::ProcessUpdated { workspace_id: claims.workspace_id.clone(), payload: view.clone() });
    Ok(view)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        drivers::{AgentDriver, LaunchInput},
        runner::{
            ExecIdentity, ExecStreams, ExecutionRunner, ExitFacts, OsIdentityToken,
            PlatformFingerprint, RunningExec, SpawnSpec,
            in_memory::{InMemoryRunner, MockDriver},
        },
        service::{AgentOsKernel, KernelInner},
    };
    use lockbay_core::{GoalId, IsolationMode, PermissionMode, ProcessKind};
    use std::{
        io::{Cursor, Write},
        path::PathBuf,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tempfile::tempdir;

    type LaunchResult = Result<(Arc<Mutex<LiveChild>>, ExecStreams, ExecKey)>;

    struct NullWriter;

    impl Write for NullWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    struct ProbeRunner {
        fail_activate: bool,
        observed: Arc<Mutex<Vec<bool>>>,
        terminated: Arc<AtomicUsize>,
        kernel: Arc<KernelInner>,
        proc_id: ProcessId,
    }

    impl ExecutionRunner for ProbeRunner {
        fn spawn(&self, _spec: SpawnSpec) -> Result<Box<dyn RunningExec>> {
            Ok(Box::new(ProbeExec {
                fail: self.fail_activate,
                observed: Arc::clone(&self.observed),
                terminated: Arc::clone(&self.terminated),
                kernel: Arc::clone(&self.kernel),
                proc_id: self.proc_id.clone(),
                done: false,
            }))
        }
    }

    struct ProbeExec {
        fail: bool,
        observed: Arc<Mutex<Vec<bool>>>,
        terminated: Arc<AtomicUsize>,
        kernel: Arc<KernelInner>,
        proc_id: ProcessId,
        done: bool,
    }

    impl RunningExec for ProbeExec {
        fn identity(&self) -> Result<ExecIdentity> {
            Ok(ExecIdentity { pid: 4242 })
        }

        fn identity_token(&self) -> Result<Option<OsIdentityToken>> {
            let fp = if cfg!(windows) {
                PlatformFingerprint::Windows {
                    creation_time_ticks: "133000000000000000".into(),
                }
            } else {
                PlatformFingerprint::Linux {
                    boot_id: "boot-test".into(),
                    pid_ns: "pid:[4026531836]".into(),
                    start_time_ticks: "42".into(),
                }
            };
            Ok(Some(OsIdentityToken::new(4242, fp)))
        }

        fn activate(&mut self) -> Result<ExecStreams> {
            let present = self.kernel.children.get(&self.proc_id).is_some();
            self.observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(present);
            if self.fail {
                return Err(E::Conflict("activate failed".into()));
            }
            Ok(ExecStreams {
                stdin: Some(Box::new(NullWriter)),
                stdout: Box::new(Cursor::new(Vec::new())),
                stderr: Box::new(Cursor::new(Vec::new())),
            })
        }

        fn try_wait(&mut self) -> Result<Option<ExitFacts>> {
            Ok(None)
        }

        fn terminate_and_wait(&mut self) -> Result<ExitFacts> {
            if !self.done {
                self.done = true;
                self.terminated.fetch_add(1, Ordering::SeqCst);
            }
            Ok(ExitFacts {
                exit_code: None,
                success: false,
            })
        }
    }

    struct LaunchFixture {
        _temp: tempfile::TempDir,
        kernel: AgentOsKernel,
        process_id: ProcessId,
        observed: Arc<Mutex<Vec<bool>>>,
        terminated: Arc<AtomicUsize>,
    }

    fn run_launch(fail_activate: bool) -> (LaunchResult, LaunchFixture) {
        let temp = tempdir().unwrap_or_else(|e| panic!("{e}"));
        let db = temp.path().join("board.db");
        drop(lockbay_store::Blackboard::new(&db).unwrap_or_else(|e| panic!("create board: {e}")));
        let kernel = AgentOsKernel::new(temp.path().join("data"), 0, None);
        kernel.inner.force_reconciled_for_test("ws-0123456789ab", 1);
        let goal_id: GoalId = "goal-childreg".parse().unwrap_or_else(|e| panic!("{e}"));
        let process_id: ProcessId = "proc-childreg".parse().unwrap_or_else(|e| panic!("{e}"));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let terminated = Arc::new(AtomicUsize::new(0));
        let runner = ProbeRunner {
            fail_activate,
            observed: Arc::clone(&observed),
            terminated: Arc::clone(&terminated),
            kernel: Arc::clone(&kernel.inner),
            proc_id: process_id.clone(),
        };
        let driver: Arc<dyn AgentDriver> = Arc::new(MockDriver::new());
        let args = LaunchArgs {
            input: LaunchInput {
                preset_id: "claude".into(),
                repo_root: PathBuf::from("."),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: None,
                permission: PermissionMode::Auto,
                role: ProcessKind::Worker,
                isolation: IsolationMode::SharedReadOnly,
                session_id: None,
                extra_env: Vec::new(),
            },
            goal_id: &goal_id,
            process_id: &process_id,
            cwd: Path::new("."),
            generation: 1,
            exec_seq: 1,
            depth: 1,
            env: Vec::new(),
            workspace_id: "ws-0123456789ab",
            db_path: &db,
        };
        let build_goal = goal_id.clone();
        let build_proc = process_id.clone();
        let build_db = db.clone();
        let result =
            launch_child_registered(&kernel.inner, &runner, driver, args, move |exec, record| {
                LiveChild {
                    process_id: build_proc,
                    goal_id: build_goal,
                    workspace_id: "ws-0123456789ab".into(),
                    db_path: build_db,
                    cancel: Arc::new(AtomicBool::new(false)),
                    clock: ExecClock::start_running(),
                    max_exec_ms: None,
                    stdin: None,
                    handle: exec,
                    record,
                }
            });
        (
            result,
            LaunchFixture {
                _temp: temp,
                kernel,
                process_id,
                observed,
                terminated,
            },
        )
    }

    #[test]
    fn child_is_registered_in_runtime_table_before_activation() {
        let (result, fixture) = run_launch(false);
        let (live, _streams, exec_key) = result.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(exec_key.generation, 1);
        assert_eq!(exec_key.exec_seq, 1);
        let observed = fixture
            .observed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(observed, vec![true], "child must exist before activate");
        assert!(
            fixture
                .kernel
                .inner
                .children
                .get(&fixture.process_id)
                .is_some()
        );
        assert_eq!(fixture.terminated.load(Ordering::SeqCst), 0);
        let _ = fixture.kernel.inner.children.remove(&fixture.process_id);
        drop(live);
    }

    #[test]
    fn child_activation_failure_rolls_back_registry_and_terminates_process() {
        let (result, fixture) = run_launch(true);
        let error = result.err().unwrap_or_else(|| panic!("expected failure"));
        assert!(error.to_string().contains("activate failed"), "{error}");
        let observed = fixture
            .observed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(observed, vec![true], "registration precedes activation");
        assert!(
            fixture
                .kernel
                .inner
                .children
                .get(&fixture.process_id)
                .is_none(),
            "failed activation must remove runtime entry"
        );
        assert_eq!(fixture.terminated.load(Ordering::SeqCst), 1);
    }

    struct TrustedScriptEnv(Option<std::ffi::OsString>);

    impl TrustedScriptEnv {
        fn set(value: &Path) -> Self {
            let old = std::env::var_os("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS");
            // SAFETY: spawn tests run single-threaded and restore the env on drop.
            unsafe {
                std::env::set_var("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", value.as_os_str());
            }
            Self(old)
        }
    }

    impl Drop for TrustedScriptEnv {
        fn drop(&mut self) {
            match self.0.take() {
                Some(old) => unsafe {
                    std::env::set_var("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", old);
                },
                None => unsafe {
                    std::env::remove_var("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS");
                },
            }
        }
    }

    #[test]
    fn worker_spawn_fails_and_rolls_back_when_ledger_record_write_fails()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        let data = root.join("data");
        std::fs::create_dir_all(&data)?;
        let git = |args: &[&str]| -> std::result::Result<(), Box<dyn std::error::Error>> {
            let out = std::process::Command::new("git")
                .current_dir(&root)
                .args(args)
                .output()?;
            if !out.status.success() {
                return Err(
                    format!("git {args:?}: {}", String::from_utf8_lossy(&out.stderr)).into(),
                );
            }
            Ok(())
        };
        git(&["init", "-b", "main"])?;
        git(&["config", "user.name", "Test"])?;
        git(&["config", "user.email", "t@local"])?;
        git(&["commit", "--allow-empty", "-m", "base"])?;
        let db = root.join(".harness/blackboard.db");
        let ws = lockbay_core::WorkspaceId::for_resolved_root(&root.to_string_lossy()).to_string();
        let gid: GoalId = "goal-ledger-fail".parse()?;
        let parent_id: ProcessId = "proc-root1".parse()?;
        {
            let mut board = lockbay_store::Blackboard::new(&db)?;
            board.create_goal(&lockbay_store::NewGoal {
                goal_id: gid.clone(),
                workspace_id: ws.clone(),
                title: "T".into(),
                prompt: "P".into(),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::Worktree,
                model_name: None,
                reasoning_effort: None,
                reference_dirs: vec![],
                usage_limits: lockbay_store::usage::Limits::default(),
            })?;
            board.create_process(&lockbay_store::NewProcess {
                process_id: parent_id.clone(),
                goal_id: gid.clone(),
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::Worktree,
                context_mode: lockbay_core::ContextMode::Persistent,
                cap_mask: CapMask::for_kind(ProcessKind::Root),
                depth: 0,
                generation: 1,
                preset_id: "custom".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: None,
            })?;
            board.update_process_state(
                &parent_id,
                &lockbay_store::ProcessStatePatch {
                    next_state: ProcessState::Running,
                    worktree_path: None,
                    snapshot_commit: None,
                    exit_summary: None,
                },
            )?;
        }
        let conn = rusqlite::Connection::open(&db)?;
        conn.execute_batch(
            "CREATE TRIGGER fail_wt_insert BEFORE INSERT ON worktree_records \
             BEGIN SELECT RAISE(ABORT,'injected worktree record failure'); END;",
        )?;
        drop(conn);
        let script = root.join("worker-fixture.sh");
        std::fs::write(&script, "#!/bin/sh\nexit 0\n")?;
        let canonical_script = dunce::canonicalize(&script)?;
        let _env = TrustedScriptEnv::set(&canonical_script);
        let custom_cmd = format!(
            "\"{}\"",
            canonical_script.to_string_lossy().replace('\\', "/")
        );
        let kernel = AgentOsKernel::new(data, 0, None);
        kernel.inner.force_reconciled_for_test(&ws, 1);
        let claims = ProcessClaims {
            workspace_id: ws,
            goal_id: gid.clone(),
            process_id: parent_id.clone(),
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            depth: 0,
            generation: 1,
            exec_seq: 1,
            issued_at: chrono::Utc::now(),
        };
        let result = spawn_child_locked(
            &kernel.inner,
            &claims,
            &root,
            Default::default(),
            ChildSpawnInput {
                kind: ProcessKind::Worker,
                context_mode: lockbay_core::ContextMode::Inherit,
                prompt: "work".into(),
                preset_id: Some("custom".into()),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: Some(custom_cmd),
                summary_context: None,
                max_exec_ms: None,
                snapshot_commit: None,
                extra_env: vec![],
            },
        );
        let error = result
            .err()
            .ok_or("worker spawn must fail on ledger write")?;
        assert!(
            error
                .to_string()
                .contains("injected worktree record failure"),
            "{error}"
        );
        let conn = rusqlite::Connection::open(&db)?;
        let child_row: (String, String, Option<String>) = conn.query_row(
            "SELECT process_id, state, worktree_path FROM processes \
             WHERE goal_id = ?1 AND process_id <> ?2",
            rusqlite::params![gid.as_str(), parent_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        let child_pid = child_row.0;
        assert_eq!(child_row.1, "REAPED");
        let path = child_row.2.ok_or("child worktree path missing")?;
        assert!(!Path::new(&path).exists(), "empty worktree must be removed");
        let records: i64 = conn.query_row(
            "SELECT count(*) FROM worktree_records WHERE worktree_id = ?1",
            rusqlite::params![child_pid.as_str()],
            |row| row.get(0),
        )?;
        assert_eq!(records, 0, "failed ledger insert must leave no record");
        let branch = format!("refs/heads/lockbay/{child_pid}");
        let branch_status = std::process::Command::new("git")
            .current_dir(&root)
            .args(["show-ref", "--verify", "--quiet", &branch])
            .status()?;
        assert!(!branch_status.success(), "worktree branch must be cleaned");
        let child_id: ProcessId = child_pid.parse().map_err(|_| "invalid child pid")?;
        assert!(kernel.inner.children.get(&child_id).is_none());
        Ok(())
    }

    #[test]
    fn worker_probe_and_reviewer_spawn_and_reclaim_through_execution_runner()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use crate::kernel::{
            phase2_wire::{ForkWorkerRequest, SpawnProbeRequest},
            phase2b_wire::SpawnReviewRequest,
        };
        use lockbay_store::{Blackboard, NewGoal, NewProcess, ProcessStatePatch};

        let temp = tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        let data = root.join("data");
        std::fs::create_dir_all(&data)?;
        let git = |args: &[&str]| -> std::result::Result<(), Box<dyn std::error::Error>> {
            let out = std::process::Command::new("git")
                .current_dir(&root)
                .args(args)
                .output()?;
            if !out.status.success() {
                return Err(
                    format!("git {args:?}: {}", String::from_utf8_lossy(&out.stderr)).into(),
                );
            }
            Ok(())
        };
        git(&["init", "-b", "main"])?;
        git(&["config", "user.name", "Test"])?;
        git(&["config", "user.email", "t@local"])?;
        git(&["commit", "--allow-empty", "-m", "base"])?;
        let db = root.join(".harness/blackboard.db");
        let ws = lockbay_core::WorkspaceId::for_resolved_root(&root.to_string_lossy()).to_string();
        let gid: GoalId = "goal-childrun1".parse()?;
        let parent_id: ProcessId = "proc-parentrun1".parse()?;
        {
            let mut board = Blackboard::new(&db)?;
            board.create_goal(&NewGoal {
                goal_id: gid.clone(),
                workspace_id: ws.clone(),
                title: "T".into(),
                prompt: "P".into(),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::Worktree,
                model_name: None,
                reasoning_effort: None,
                reference_dirs: vec![],
                usage_limits: lockbay_store::usage::Limits::default(),
            })?;
            board.create_process(&NewProcess {
                process_id: parent_id.clone(),
                goal_id: gid.clone(),
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::Worktree,
                context_mode: lockbay_core::ContextMode::Persistent,
                cap_mask: CapMask::for_kind(ProcessKind::Root),
                depth: 0,
                generation: 1,
                preset_id: "custom".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: None,
            })?;
            board.update_process_state(
                &parent_id,
                &ProcessStatePatch {
                    next_state: ProcessState::Running,
                    worktree_path: None,
                    snapshot_commit: None,
                    exit_summary: None,
                },
            )?;
        }
        let mut kernel = AgentOsKernel::new(data, 0, None);
        kernel.inner.force_reconciled_for_test(&ws, 1);
        let runner = Arc::new(InMemoryRunner::blocking());
        Arc::get_mut(&mut kernel.inner)
            .ok_or("kernel inner not unique")?
            .runner = runner.clone();
        let exe = dunce::canonicalize(std::env::current_exe()?)?;
        let _env = TrustedScriptEnv::set(&exe);
        let custom_cmd = format!("\"{}\"", exe.to_string_lossy().replace('\\', "/"));
        let claims = ProcessClaims {
            workspace_id: ws.clone(),
            goal_id: gid.clone(),
            process_id: parent_id.clone(),
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            depth: 0,
            generation: 1,
            exec_seq: 1,
            issued_at: chrono::Utc::now(),
        };

        let worker = kernel.fork_worker(
            &claims,
            &root,
            Terminals::default(),
            ForkWorkerRequest {
                prompt: "work".into(),
                preset_id: Some("custom".into()),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: Some(custom_cmd.clone()),
                summary_context: None,
                max_exec_ms: None,
            },
        )?;
        assert_eq!(worker.kind, "worker");
        assert_eq!(runner.spawned_count(), 1);
        assert_eq!(runner.active_count(), 1);
        reclaim_child(&kernel, &runner, &worker.process_id.parse()?, 1)?;

        let probe = kernel.spawn_probe(
            &claims,
            &root,
            Terminals::default(),
            SpawnProbeRequest {
                prompt: "probe".into(),
                preset_id: Some("custom".into()),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: Some(custom_cmd.clone()),
                summary_context: None,
                max_exec_ms: None,
            },
        )?;
        assert_eq!(probe.kind, "probe");
        assert_eq!(runner.spawned_count(), 2);
        assert_eq!(runner.active_count(), 1);
        reclaim_child(&kernel, &runner, &probe.process_id.parse()?, 2)?;

        let reviewer = kernel.spawn_review(
            &claims,
            &root,
            Terminals::default(),
            SpawnReviewRequest {
                target_process_id: None,
                verify_cmd: None,
                preset_id: Some("custom".into()),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: Some(custom_cmd),
            },
        )?;
        assert_eq!(reviewer.kind, "reviewer");
        assert_eq!(runner.spawned_count(), 3);
        assert_eq!(runner.active_count(), 1);
        reclaim_child(&kernel, &runner, &reviewer.process_id.parse()?, 3)?;
        assert_eq!(runner.active_count(), 0);
        Ok(())
    }

    fn reclaim_child(
        kernel: &AgentOsKernel,
        runner: &InMemoryRunner,
        pid: &ProcessId,
        expected_terminated: usize,
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let arc = kernel
            .inner
            .children
            .remove(pid)
            .ok_or("child missing from registry")?;
        {
            let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
            live.kill_tree();
        }
        assert_eq!(runner.terminated_count(), expected_terminated);
        assert_eq!(runner.active_count(), 0);
        Ok(())
    }
}
