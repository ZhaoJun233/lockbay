use super::{
    child_monitor::{ChildMeta, ChildMonitorSpec, spawn_child_monitors},
    child_prep::{
        ChildLaunchRequest, SpawnRollback, allocate_process_id, build_child_env, cleanup_worktree,
        compose_prompt, ensure_skills_index, prepare_child_cwd, resolve_child_spec,
        rollback_child_spawn, rollback_error,
    },
    child_proc::{ExecClock, LiveChild},
    drivers::{AgentDriver, LaunchInput},
    exec_launch::LaunchArgs,
    fork::{MAX_CONCURRENT_CHILDREN_PER_GOAL, validate_fork_limits},
    input_queue::{InputQueue, StartupGate},
    provider,
    rpc_wire::KernelNotice,
    runner::{ExecStreams, ExecutionRunner, RunningExec, SpawnSpec},
    service::KernelInner,
    token::{NewTokenClaims, ProcessClaims},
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
    build_live: impl FnOnce(Box<dyn RunningExec>) -> LiveChild,
) -> Result<(Arc<Mutex<LiveChild>>, ExecStreams, ExecKey)> {
    let LaunchArgs {
        input,
        goal_id,
        process_id,
        cwd,
        generation,
        exec_seq,
        proc_token,
        env,
    } = args;
    let plan = driver.plan(&input)?;
    let mut spawn =
        SpawnSpec::from_plan(&plan, cwd.to_path_buf(), proc_token, process_id.to_string());
    spawn.env = env;
    spawn.same_package_dir = provider::same_package_dir();
    let mut exec = runner.spawn(spawn)?;
    let identity = match exec.identity() {
        Ok(identity) => identity,
        Err(err) => return Err(super::exec_launch::abort_exec(&mut exec, err)),
    };
    tracing::debug!(
        pid = identity.pid,
        "child execution identity registered before activation"
    );
    let live = Arc::new(Mutex::new(build_live(exec)));
    inner.children.insert(process_id.clone(), Arc::clone(&live));
    let streams = {
        let mut child = live.lock().unwrap_or_else(|e| e.into_inner());
        match child.handle.activate() {
            Ok(streams) => streams,
            Err(err) => {
                let err = super::exec_launch::abort_exec(&mut child.handle, err);
                drop(child);
                inner.children.remove(process_id);
                return Err(err);
            }
        }
    };
    Ok((
        live,
        streams,
        ExecKey::new(goal_id.clone(), process_id.clone(), generation, exec_seq),
    ))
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
    let (cwd, worktree_path, created_wt) = prepare_child_cwd(input.kind, repo_root, &proc_id)?;
    let cap_mask = CapMask::for_kind(input.kind);
    let rollback = |err: E| {
        let target = SpawnRollback { db: &db, ws_id: &claims.workspace_id, goal_id: &claims.goal_id, proc_id: &proc_id, wt: created_wt.as_ref() };
        rollback_error(err, rollback_child_spawn(inner, target))
    };
    let token = inner.tokens.issue(NewTokenClaims {
        workspace_id: claims.workspace_id.clone(), goal_id: claims.goal_id.clone(), process_id: proc_id.clone(),
        kind: input.kind, cap_mask, depth: next_depth,
    }).map_err(|err| rollback_error(E::Invalid(err.to_string()), cleanup_worktree(created_wt.as_ref())))?;
    inner.coord.register_process(&proc_id, &claims.goal_id);
    let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
    board.create_process(&NewProcess {
        process_id: proc_id.clone(), goal_id: claims.goal_id.clone(), parent_id: Some(claims.process_id.clone()),
        kind: input.kind, isolation_mode, context_mode: input.context_mode, cap_mask, depth: next_depth, generation: 1,
        preset_id: spec.preset_id.clone(), model_name: spec.model_name.clone(),
        reasoning_effort: spec.reasoning_effort.clone(), worktree_path: worktree_path.clone(),
    }).map_err(map_board_err)?;
    let running = board.update_process_state(&proc_id, &ProcessStatePatch {
        next_state: ProcessState::Running, worktree_path: None, snapshot_commit: input.snapshot_commit, exit_summary: None,
    }).map_err(map_board_err)?;
    drop(board);
    let skills_index = ensure_skills_index(inner, repo_root, claims.goal_id.as_str());
    if let Err(err) = terminals.open_process_channel(proc_id.as_safe_id()) { return Err(rollback(err)); }
    let env = build_child_env(inner, claims, &proc_id, (input.kind, &spec, &skills_index));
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
        proc_token: Some(token.expose().clone()), env,
    };
    let (live_arc, streams, exec_key) = launch_child_registered(inner, inner.runner.as_ref(), Arc::clone(&driver), launch_args, |exec| LiveChild {
        process_id: proc_id.clone(), goal_id: claims.goal_id.clone(), workspace_id: claims.workspace_id.clone(),
        db_path: db.clone(), cancel: Arc::clone(&cancel), clock: ExecClock::start_running(),
        max_exec_ms: input.max_exec_ms, stdin: None, handle: exec,
    }).map_err(&rollback)?;
    let Some(stdin) = streams.stdin else {
        let err = E::Io(std::io::Error::other("missing child stdin pipe"));
        let err = if let Some(arc) = inner.children.remove(&proc_id) {
            let mut child = arc.lock().unwrap_or_else(|e| e.into_inner());
            super::exec_launch::abort_exec(&mut child.handle, err)
        } else { err };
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
        gate.abort();
        if let Some(arc) = inner.children.remove(&proc_id) { arc.lock().unwrap_or_else(|e| e.into_inner()).kill_tree(); }
        return Err(rollback(err));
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
            ExecIdentity, ExecStreams, ExecutionRunner, ExitFacts, RunningExec, SpawnSpec,
            in_memory::MockDriver,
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
        let kernel = AgentOsKernel::new(temp.path().join("data"), 0, None);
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
            proc_token: Some("lbp_test".into()),
            env: Vec::new(),
        };
        let build_goal = goal_id.clone();
        let build_proc = process_id.clone();
        let result = launch_child_registered(&kernel.inner, &runner, driver, args, move |exec| {
            LiveChild {
                process_id: build_proc,
                goal_id: build_goal,
                workspace_id: "ws-0123456789ab".into(),
                db_path: PathBuf::from("board.db"),
                cancel: Arc::new(AtomicBool::new(false)),
                clock: ExecClock::start_running(),
                max_exec_ms: None,
                stdin: None,
                handle: exec,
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
}
