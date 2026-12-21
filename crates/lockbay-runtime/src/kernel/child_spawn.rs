use super::{
    child_monitor::{ChildMeta, ChildMonitorSpec, spawn_child_monitors},
    child_prep::{
        ChildLaunchRequest, SpawnRollback, allocate_process_id, build_child_env, cleanup_worktree,
        compose_prompt, ensure_skills_index, prepare_child_cwd, resolve_child_spec,
        rollback_child_spawn, rollback_error,
    },
    child_proc::{ExecClock, LiveChild},
    fork::{MAX_CONCURRENT_CHILDREN_PER_GOAL, validate_fork_limits},
    input_queue::{InputQueue, StartupGate},
    provider,
    rpc_wire::KernelNotice,
    service::KernelInner,
    token::{NewTokenClaims, ProcessClaims},
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    git_exec::tree,
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{CapMask, IsolationMode, ProcessId, ProcessKind, ProcessState};
use lockbay_store::{NewProcess, ProcessStatePatch};
use std::{
    path::Path,
    process::{Command, Stdio},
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
    provider::authorize_spawn(
        input.kind,
        input.preset_id.as_deref(),
        input.custom_cmd.as_deref(),
        &parent,
        &goal,
    )?;
    let spec = resolve_child_spec(
        repo_root,
        &parent,
        ChildLaunchRequest {
            preset_override: input.preset_id.clone(),
            model_name: input.model_name.clone(),
            reasoning_effort: input.reasoning_effort.clone(),
            custom_cmd: input.custom_cmd.as_deref(),
            permission: goal.permission_mode,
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
    let (cwd, worktree_path, created_wt) = prepare_child_cwd(input.kind, repo_root, &proc_id)?;
    let isolation_mode = if input.kind == ProcessKind::Worker {
        IsolationMode::Worktree
    } else {
        IsolationMode::SharedReadOnly
    };
    let cap_mask = CapMask::for_kind(input.kind);
    let rollback = |err: E| {
        let target = SpawnRollback { db: &db, ws_id: &claims.workspace_id, goal_id: &claims.goal_id, proc_id: &proc_id, wt: created_wt.as_ref() };
        rollback_error(err, rollback_child_spawn(inner, target))
    };
    let token = inner
        .tokens
        .issue(NewTokenClaims {
            workspace_id: claims.workspace_id.clone(),
            goal_id: claims.goal_id.clone(),
            process_id: proc_id.clone(),
            kind: input.kind,
            cap_mask,
            depth: next_depth,
        })
        .map_err(|err| {
            let original = E::Invalid(err.to_string());
            rollback_error(original, cleanup_worktree(created_wt.as_ref()))
        })?;
    inner.coord.register_process(&proc_id, &claims.goal_id);
    let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
    board
        .create_process(&NewProcess {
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
        })
        .map_err(map_board_err)?;
    let running = board
        .update_process_state(
            &proc_id,
            &ProcessStatePatch {
                next_state: ProcessState::Running,
                worktree_path: None,
                snapshot_commit: input.snapshot_commit,
                exit_summary: None,
            },
        )
        .map_err(map_board_err)?;
    drop(board);
    let skills_index = ensure_skills_index(inner, repo_root, claims.goal_id.as_str());
    if let Err(err) = terminals.open_process_channel(proc_id.as_safe_id()) {
        return Err(rollback(err));
    }
    let mut env = build_child_env(
        inner,
        claims,
        &proc_id,
        (input.kind, &spec, &skills_index),
        &token,
    );
    provider::apply_extra_env(&mut env, &input.extra_env);
    let mut cmd = Command::new(&spec.launch.program);
    spec.launch.apply_to(&mut cmd);
    cmd.current_dir(&cwd)
        .env_clear()
        .envs(env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    tree::prepare(&mut cmd);
    let mut child = cmd.spawn().map_err(|err| rollback(E::Io(err)))?;
    let mut guard = tree::attach(&child);
    let (Some(stdin), Some(stdout), Some(stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        tree::kill(&mut child, &mut guard);
        return Err(rollback(E::Io(std::io::Error::other("missing child stdio pipes"))));
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let gate = StartupGate::new();
    let live = LiveChild {
        process_id: proc_id.clone(),
        goal_id: claims.goal_id.clone(),
        workspace_id: claims.workspace_id.clone(),
        db_path: db.clone(),
        cancel: Arc::clone(&cancel),
        clock: ExecClock::start_running(),
        max_exec_ms: input.max_exec_ms,
        stdin: Some(InputQueue::start(stdin)),
        child,
        guard,
    };
    let live_arc = Arc::new(Mutex::new(live));
    inner.children.insert(proc_id.clone(), Arc::clone(&live_arc));
    spawn_child_monitors(
        inner,
        ChildMonitorSpec {
            meta: ChildMeta {
                workspace_id: claims.workspace_id.clone(),
                goal_id: claims.goal_id.clone(),
                proc_id: proc_id.clone(),
                kind: input.kind,
                preset_id: spec.preset_id,
                repo_root: repo_root.to_path_buf(),
                db_path: db.clone(),
                terminals,
                cancel,
                gate: gate.clone(),
            },
            stdout,
            stderr,
        },
    );
    let initial = compose_prompt(&prompt, input.summary_context.as_deref()); let sent = live_arc.lock().unwrap_or_else(|e| e.into_inner()).send_line(&initial);
    if let Err(err) = sent {
        gate.abort();
        if let Some(arc) = inner.children.remove(&proc_id) { arc.lock().unwrap_or_else(|e| e.into_inner()).kill_tree(); }
        return Err(rollback(err));
    }
    gate.commit();
    let view = ProcessView::from(running);
    inner.emit(KernelNotice::ProcessUpdated {
        workspace_id: claims.workspace_id.clone(),
        payload: view.clone(),
    });
    Ok(view)
}
