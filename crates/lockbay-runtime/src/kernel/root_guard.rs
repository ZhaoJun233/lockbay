pub(super) use super::exec_handle::LiveRoot;
use super::{
    child_monitor::{ExecBlueprint, spawn_exec_child},
    child_prep::{cleanup_worktree, rollback_error, rollback_failed_spawn},
    child_proc::ExecClock,
    exec_handle::{
        RootState, RunningHook, TurnLauncher, TurnRequest, TurnStart, update_running_state,
    },
    handoff::state_only,
    model::prepare_cwd,
    policy_gate::PolicyGate,
    provider::{self, RootPolicy},
    rpc_wire::KernelNotice,
    service::KernelInner,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    tasks::map_board_err,
};
use lockbay_core::{
    CapMask, ContextMode, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind,
    ProcessState,
};
use lockbay_store::NewProcess;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Clone)]
pub(super) struct RootConfig {
    pub workspace_id: String,
    pub repo_root: PathBuf,
    pub db_path: PathBuf,
    pub goal_id: GoalId,
    pub prompt: String,
    pub preset_id: String,
    pub model_name: Option<String>,
    pub reasoning_effort: Option<String>,
    pub custom_cmd: Option<String>,
    pub isolation_mode: IsolationMode,
    pub permission_mode: PermissionMode,
    pub skills_index_path: PathBuf,
    pub max_turns: u32,
    pub context_threshold_pct: u8,
    pub terminals: Terminals,
    pub policy_gate: PolicyGate,
    pub max_exec_ms: Option<u64>,
}

fn authorize_cfg(cfg: &RootConfig) -> Result<()> {
    provider::authorize_root(&RootPolicy {
        provider: &cfg.preset_id,
        role: ProcessKind::Root,
        isolation: cfg.isolation_mode,
        permission: cfg.permission_mode,
        custom_script: cfg
            .custom_cmd
            .as_deref()
            .is_some_and(|cmd| !cmd.trim().is_empty()),
        trusted_custom_script: true,
        has_reference_dirs: !cfg.policy_gate.context().scope.reference_dirs().is_empty(),
    })
}

fn running_hook(inner: &Arc<KernelInner>) -> Arc<RunningHook> {
    let weak = Arc::downgrade(inner);
    Arc::new(move |cfg, proc_id| {
        if let Some(inner) = weak.upgrade()
            && !inner.is_shutting_down()
        {
            update_running_state(&inner, cfg, proc_id);
        }
    })
}

fn turn_launcher(inner: &Arc<KernelInner>) -> Arc<TurnLauncher> {
    let weak = Arc::downgrade(inner);
    Arc::new(move |req: &TurnRequest<'_>| {
        let Some(inner) = weak.upgrade() else {
            return Err(E::Conflict("Kernel is shutting down".into()));
        };
        authorize_cfg(req.cfg)?;
        let reservation = inner
            .spawning
            .reserve_root(req.proc_id.clone(), req.cfg.goal_id.clone())?;
        let started = spawn_exec_child(&ExecBlueprint {
            inner: &inner,
            cfg: req.cfg,
            proc_id: req.proc_id,
            cwd: req.cwd,
            generation: req.generation,
            exec_seq: req.exec_seq,
            initial: req.input,
        });
        let started = match started {
            Ok(started) => started,
            Err(err) => {
                drop(reservation);
                return Err(err);
            }
        };
        Ok(TurnStart {
            started,
            reservation,
        })
    })
}

#[rustfmt::skip]
pub(super) fn spawn_root(
    inner: &Arc<KernelInner>,
    cfg: RootConfig,
    generation: u32,
    initial_input: &str,
    preserved_worktree: Option<&Path>,
) -> Result<(Arc<Mutex<LiveRoot>>, ProcessView)> {
    if inner.is_shutting_down() { return Err(E::Conflict("Daemon is shutting down".into())); }
    let proc_id: ProcessId = format!("proc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
        .parse()
        .map_err(|_| E::Invalid("failed to allocate process_id".into()))?;
    let _spawn_guard = inner
        .spawning
        .reserve_root(proc_id.clone(), cfg.goal_id.clone())?;
    authorize_cfg(&cfg)?;
    let (cwd, worktree_path, created_wt) =
        if let Some(existing) = preserved_worktree.filter(|p| p.is_dir()) {
            (
                existing.to_path_buf(),
                Some(existing.display().to_string()),
                None,
            )
        } else {
            prepare_cwd(&cfg, &proc_id)?
        };
    let mut board = match crate::kernel::board_pool::checkout(&cfg.db_path) {
        Ok(board) => board,
        Err(err) => {
            return Err(rollback_error(
                map_board_err(err),
                cleanup_worktree(created_wt.as_ref()),
            ));
        }
    };
    if let Err(err) = board.create_process(&NewProcess {
        process_id: proc_id.clone(),
        goal_id: cfg.goal_id.clone(),
        parent_id: None,
        kind: ProcessKind::Root,
        isolation_mode: cfg.isolation_mode,
        context_mode: ContextMode::Persistent,
        cap_mask: CapMask::for_kind(ProcessKind::Root),
        depth: 0,
        generation,
        preset_id: cfg.preset_id.clone(),
        model_name: cfg.model_name.clone(),
        reasoning_effort: cfg.reasoning_effort.clone(),
        worktree_path,
    }) {
        drop(board);
        return Err(rollback_error(
            map_board_err(err),
            cleanup_worktree(created_wt.as_ref()),
        ));
    }
    let running = match board.update_process_state(&proc_id, &state_only(ProcessState::Running)) {
        Ok(record) => record,
        Err(err) => {
            drop(board);
            let rollback =
                rollback_failed_spawn(inner, &cfg, &proc_id, created_wt.as_ref(), "spawn failed");
            return Err(rollback_error(map_board_err(err), rollback));
        }
    };
    drop(board);
    inner.coord.register_process(&proc_id, &cfg.goal_id);
    if let Err(err) =
        super::session_meta::ensure_creation_meta(&cfg.db_path, &cfg.goal_id, &proc_id, &cfg)
    {
        let rollback =
            rollback_failed_spawn(inner, &cfg, &proc_id, created_wt.as_ref(), "session meta");
        return Err(rollback_error(err, rollback));
    }
    if let Err(err) = cfg.terminals.open_process_channel(proc_id.as_safe_id()) {
        let rollback = rollback_failed_spawn(
            inner,
            &cfg,
            &proc_id,
            created_wt.as_ref(),
            &err.to_string(),
        );
        return Err(rollback_error(err, rollback));
    }
    let exec_seq = 1u64;
    let started = match spawn_exec_child(&ExecBlueprint {
        inner,
        cfg: &cfg,
        proc_id: &proc_id,
        cwd: &cwd,
        generation,
        exec_seq,
        initial: initial_input,
    }) {
        Ok(started) => started,
        Err(err) => {
            let rollback = rollback_failed_spawn(
                inner,
                &cfg,
                &proc_id,
                created_wt.as_ref(),
                &err.to_string(),
            );
            return Err(rollback_error(err, rollback));
        }
    };
    let live = LiveRoot {
        process_id: proc_id.clone(),
        generation,
        turns: 1,
        config: cfg.clone(),
        cancel: Arc::clone(&started.cancel),
        clock: ExecClock::start_running(),
        stdin: Some(Arc::new(started.stdin)),
        state: RootState::Running,
        exec_seq,
        cwd,
        single_turn: false,
        launcher: Some(turn_launcher(inner)),
        on_running: Some(running_hook(inner)),
        exec: Some(started.exec),
    };
    let live_arc = Arc::new(Mutex::new(live));
    inner
        .roots
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(cfg.goal_id.clone(), Arc::clone(&live_arc));
    started.gate.commit();
    let view = ProcessView::from(running);
    inner.emit(KernelNotice::ProcessUpdated {
        workspace_id: cfg.workspace_id,
        payload: view.clone(),
    });
    Ok((live_arc, view))
}
