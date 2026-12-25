use super::{ChildSpawnInput, launch_child_registered, load_goal_parent, send_initial_input};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::{
        child_monitor::{ChildMeta, ChildMonitorSpec, spawn_child_monitors},
        child_preauth,
        child_prep::{
            ChildLaunchRequest, SpawnRollback, allocate_process_id, build_child_env,
            compose_prompt, ensure_skills_index, prepare_child_cwd, resolve_child_spec,
            rollback_child_spawn, rollback_error,
        },
        child_proc::{ExecClock, LiveChild},
        control_events,
        drivers::{self, LaunchInput},
        exec_launch::LaunchArgs,
        fork::{MAX_CONCURRENT_CHILDREN_PER_GOAL, validate_fork_limits},
        input_queue::{InputQueue, StartupGate},
        provider,
        rpc_wire::KernelNotice,
        service::KernelInner,
        token::ProcessClaims,
        wire::ProcessView,
        worktree_archive,
    },
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{CapMask, IsolationMode, ProcessId, ProcessKind, ProcessState};
use lockbay_store::{NewProcess, ProcessStatePatch};
use std::{
    path::Path,
    sync::{Arc, atomic::AtomicBool},
};

pub(in crate::kernel) fn spawn_child_locked(
    inner: &Arc<KernelInner>,
    claims: &ProcessClaims,
    repo_root: &Path,
    terminals: Terminals,
    input: ChildSpawnInput,
) -> Result<ProcessView> {
    if inner.is_shutting_down() {
        return Err(E::Conflict("Daemon is shutting down".into()));
    }
    inner.ensure_reconciled(&claims.workspace_id)?;
    let prompt = input.prompt.trim().to_owned();
    if prompt.is_empty() {
        return Err(E::Invalid("child prompt must be non-empty".into()));
    }
    provider::validate_extra_env(&input.extra_env)?;
    let live_ids = inner.children.live_ids_for_goal(&claims.goal_id);
    let next_depth = validate_fork_limits(claims.depth, live_ids.len())?;
    let db = db_path(repo_root)?;
    let (goal, parent) = load_goal_parent(claims, repo_root)?;
    provider::authorize_spawn(
        input.kind,
        input.preset_id.as_deref(),
        input.custom_cmd.as_deref(),
        &parent,
        &goal,
    )?;
    child_preauth::ensure_budget_allows_child(claims, repo_root)?;
    let isolation_mode = if input.kind == ProcessKind::Worker {
        IsolationMode::Worktree
    } else {
        IsolationMode::SharedReadOnly
    };
    let spec = resolve_child_spec(
        repo_root,
        &parent,
        ChildLaunchRequest {
            preset_override: input.preset_id.clone(),
            model_name: input.model_name.clone(),
            reasoning_effort: input.reasoning_effort.clone(),
            custom_cmd: input.custom_cmd.as_deref(),
        },
    )?;
    let proc_id: ProcessId = allocate_process_id()?;
    let live_now = inner.children.live_ids_for_goal(&claims.goal_id);
    let _spawn_guard = inner.spawning.try_reserve_child(
        proc_id.clone(),
        claims.goal_id.clone(),
        &live_now,
        MAX_CONCURRENT_CHILDREN_PER_GOAL,
    )?;
    let reservation = (input.kind == ProcessKind::Worker)
        .then(|| inner.lock_worktree_arbiter())
        .transpose()?;
    let (cwd, worktree_path, created_wt) = prepare_child_cwd(input.kind, repo_root, &proc_id)?;
    let cap_mask = CapMask::for_kind(input.kind);
    let rollback = |err: E| {
        let target = SpawnRollback {
            db: &db,
            ws_id: &claims.workspace_id,
            goal_id: &claims.goal_id,
            proc_id: &proc_id,
            wt: created_wt.as_ref(),
        };
        rollback_error(err, rollback_child_spawn(inner, target))
    };
    inner.coord.register_process(&proc_id, &claims.goal_id);
    let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
    control_events::create_process(
        inner,
        &mut board,
        &claims.workspace_id,
        &NewProcess {
            process_id: proc_id.clone(),
            goal_id: claims.goal_id.clone(),
            parent_id: Some(claims.process_id.clone()),
            kind: input.kind,
            isolation_mode,
            context_mode: input.context_mode,
            cap_mask,
            depth: next_depth,
            generation: 1,
            preset_id: spec.preset_id.clone(),
            model_name: spec.model_name.clone(),
            reasoning_effort: spec.reasoning_effort.clone(),
            worktree_path: worktree_path.clone(),
        },
    )?;
    let running = control_events::update_process_state(
        inner,
        &mut board,
        &claims.workspace_id,
        &proc_id,
        &ProcessStatePatch {
            next_state: ProcessState::Running,
            worktree_path: None,
            snapshot_commit: input.snapshot_commit,
            exit_summary: None,
        },
    )?;
    drop(board);
    let skills_index = ensure_skills_index(inner, repo_root, claims.goal_id.as_str());
    if let Err(err) = terminals.open_process_channel(proc_id.as_safe_id()) {
        return Err(rollback(err));
    }
    let env = build_child_env(inner, claims, &proc_id, (input.kind, &spec, &skills_index));
    if input.kind == ProcessKind::Worker {
        worktree_archive::record_worker_spawned(
            &db,
            &claims.workspace_id,
            claims.goal_id.as_str(),
            proc_id.as_str(),
            &cwd,
        )
        .map_err(&rollback)?;
    }
    drop(reservation);
    let driver = drivers::driver_for(&spec.preset_id).map_err(&rollback)?;
    let cancel = Arc::new(AtomicBool::new(false));
    let launch_args = LaunchArgs {
        input: LaunchInput {
            preset_id: spec.preset_id.clone(),
            repo_root: repo_root.to_path_buf(),
            model_name: spec.model_name.clone(),
            reasoning_effort: spec.reasoning_effort.clone(),
            custom_cmd: input.custom_cmd.clone(),
            permission: goal.permission_mode,
            role: input.kind,
            isolation: isolation_mode,
            session_id: None,
            extra_env: input.extra_env.clone(),
        },
        goal_id: &claims.goal_id,
        process_id: &proc_id,
        cwd: &cwd,
        generation: 1,
        exec_seq: 1,
        depth: next_depth,
        env,
        workspace_id: &claims.workspace_id,
        db_path: &db,
    };
    let (live_arc, streams, exec_key) = launch_child_registered(
        inner,
        inner.runner.as_ref(),
        Arc::clone(&driver),
        launch_args,
        |exec, record| LiveChild {
            process_id: proc_id.clone(),
            goal_id: claims.goal_id.clone(),
            workspace_id: claims.workspace_id.clone(),
            db_path: db.clone(),
            cancel: Arc::clone(&cancel),
            clock: ExecClock::start_running(),
            max_exec_ms: input.max_exec_ms,
            stdin: None,
            handle: exec,
            record,
        },
    )
    .map_err(&rollback)?;
    let Some(stdin) = streams.stdin else {
        let err = E::Io(std::io::Error::other("missing child stdin pipe"));
        if let Some(arc) = inner.children.remove(&proc_id) {
            arc.lock().unwrap_or_else(|e| e.into_inner()).kill_tree();
        }
        return Err(rollback(err));
    };
    let gate = StartupGate::new();
    live_arc.lock().unwrap_or_else(|e| e.into_inner()).stdin = Some(InputQueue::start(stdin));
    spawn_child_monitors(
        inner,
        ChildMonitorSpec {
            meta: ChildMeta {
                workspace_id: claims.workspace_id.clone(),
                goal_id: claims.goal_id.clone(),
                proc_id: proc_id.clone(),
                kind: input.kind,
                repo_root: repo_root.to_path_buf(),
                db_path: db.clone(),
                terminals,
                cancel,
                gate: gate.clone(),
            },
            driver,
            exec_key,
            stdout: streams.stdout,
            stderr: streams.stderr,
        },
    );
    let initial = compose_prompt(&prompt, input.summary_context.as_deref());
    send_initial_input(inner, &proc_id, &live_arc, &gate, &initial).map_err(rollback)?;
    let view = ProcessView::from(running);
    inner.emit(KernelNotice::ProcessUpdated {
        workspace_id: claims.workspace_id.clone(),
        payload: view.clone(),
    });
    Ok(view)
}
