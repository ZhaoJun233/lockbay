pub(super) use super::exec_handle::LiveRoot;
use super::{
    child_monitor::{ExecBlueprint, spawn_exec_child},
    child_prep::{cleanup_worktree, rollback_error, rollback_failed_spawn},
    child_proc::ExecClock,
    exec_handle::RootState,
    handoff::state_only,
    model::{authorize_root_cfg, prepare_cwd, record_root_worktree},
    policy_gate::PolicyGate,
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

pub(super) fn allocate_root_id() -> Result<ProcessId> {
    format!("proc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
        .parse()
        .map_err(|_| E::Invalid("failed to allocate process_id".into()))
}

#[rustfmt::skip]
pub(super) fn spawn_root(
    inner: &Arc<KernelInner>,
    cfg: RootConfig,
    (generation, proc_id): (u32, ProcessId),
    initial_input: &str,
    preserved_worktree: Option<&Path>,
) -> Result<(Arc<Mutex<LiveRoot>>, ProcessView)> {
    if inner.is_shutting_down() { return Err(E::Conflict("Daemon is shutting down".into())); }
    inner.ensure_reconciled(&cfg.workspace_id)?;
    let _spawn_guard = inner
        .spawning
        .reserve_root(proc_id.clone(), cfg.goal_id.clone())?;
    authorize_root_cfg(&cfg)?;
    let reservation = (cfg.isolation_mode == IsolationMode::Worktree).then(|| inner.lock_worktree_arbiter()).transpose()?;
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
    let base = if let Some(tree) = &created_wt {
        let head = super::worktree_archive::head_oid(tree.planned_path())
            .and_then(|oid| oid.ok_or_else(|| E::Conflict("root worktree HEAD missing".into())))
            .map_err(|err| rollback_error(err, cleanup_worktree(created_wt.as_ref())))?;
        Some(head)
    } else { None };
    let mut board = match crate::kernel::board_pool::checkout(&cfg.db_path) {
        Ok(board) => board,
        Err(err) => {
            return Err(rollback_error(
                map_board_err(err),
                cleanup_worktree(created_wt.as_ref()),
            ));
        }
    };
    if let Err(err) = super::control_events::create_process(
        inner,
        &mut board,
        &cfg.workspace_id,
        &NewProcess {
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
        },
    ) {
        drop(board);
        return Err(rollback_error(
            err,
            cleanup_worktree(created_wt.as_ref()),
        ));
    }
    let running = match super::control_events::update_process_state(
        inner,
        &mut board,
        &cfg.workspace_id,
        &proc_id,
        &state_only(ProcessState::Running),
    ) {
        Ok(record) => record,
        Err(err) => {
            drop(board);
            let rollback =
                rollback_failed_spawn(inner, &cfg, &proc_id, created_wt.as_ref(), "spawn failed");
            return Err(rollback_error(err, rollback));
        }
    };
    if let Some(base) = base
        && let Err(err) = record_root_worktree(&board, &cfg, &proc_id, generation, &base)
    {
        drop(board);
        let rollback =
            rollback_failed_spawn(inner, &cfg, &proc_id, created_wt.as_ref(), "worktree record");
        return Err(rollback_error(err, rollback));
    }
    drop(board);
    drop(reservation);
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
        launcher: Some(super::root_hooks::turn_launcher(inner)),
        on_running: Some(super::root_hooks::running_hook(inner)),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        exit_merge::TerminalFrameOutcome,
        runner::in_memory::InMemoryRunner,
        service::AgentOsKernel,
        wire::{CreateGoalRequest, GoalMessageRequest},
    };
    use std::sync::Arc;

    fn custom_cmd() -> String {
        let exe = dunce::canonicalize(
            std::env::current_exe().unwrap_or_else(|e| panic!("current exe: {e}")),
        )
        .unwrap_or_else(|e| panic!("canonicalize exe: {e}"));
        format!("\"{}\"", exe.display())
    }

    fn create_root(
        max_turns: u32,
    ) -> (
        tempfile::TempDir,
        AgentOsKernel,
        Arc<InMemoryRunner>,
        GoalId,
        ProcessId,
    ) {
        let temp = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
        let repo = dunce::canonicalize(temp.path()).unwrap_or_else(|e| panic!("{e}"));
        let data = repo.join("data");
        std::fs::create_dir_all(&data).unwrap_or_else(|e| panic!("{e}"));
        let ws = lockbay_core::WorkspaceId::for_resolved_root(
            repo.to_str().unwrap_or_else(|| panic!("non-utf8 repo")),
        )
        .to_string();
        let mut kernel = AgentOsKernel::new(data, 0, None);
        kernel.inner.force_reconciled_for_test(&ws, 1);
        let runner = Arc::new(InMemoryRunner::blocking());
        Arc::get_mut(&mut kernel.inner)
            .unwrap_or_else(|| panic!("kernel inner not unique"))
            .runner = runner.clone();
        let view = kernel
            .create_goal(
                &ws,
                &repo,
                Terminals::default(),
                CreateGoalRequest {
                    title: "root-runner".into(),
                    prompt: "initial".into(),
                    preset_id: "custom".into(),
                    model_name: None,
                    reasoning_effort: None,
                    custom_cmd: Some(custom_cmd()),
                    permission_mode: "auto".into(),
                    isolation_mode: "shared_read_write".into(),
                    reference_dirs: Vec::new(),
                    usage_limits: None,
                    max_turns: Some(max_turns),
                    context_threshold_pct: None,
                    max_exec_ms: None,
                },
            )
            .unwrap_or_else(|e| panic!("create goal failed: {e}"));
        let goal_id: GoalId = view.goal_id.parse().unwrap_or_else(|e| panic!("{e}"));
        let process_id: ProcessId = view
            .root_process_id
            .as_deref()
            .unwrap_or_else(|| panic!("missing root pid"))
            .parse()
            .unwrap_or_else(|e| panic!("{e}"));
        (temp, kernel, runner, goal_id, process_id)
    }

    fn root_arc(kernel: &AgentOsKernel, goal_id: &GoalId) -> Arc<Mutex<LiveRoot>> {
        kernel
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(goal_id)
            .cloned()
            .unwrap_or_else(|| panic!("missing live root"))
    }

    #[test]
    fn idle_for_turn_restart_launches_and_reclaims_through_execution_runner() {
        let (temp, kernel, runner, goal_id, process_id) = create_root(4);
        let repo = dunce::canonicalize(temp.path()).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(runner.spawned_count(), 1);
        assert_eq!(runner.active_count(), 1);
        assert_eq!(runner.terminated_count(), 0);
        let arc = root_arc(&kernel, &goal_id);
        let (cfg, pid) = {
            let live = arc.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(live.process_id, process_id);
            assert_eq!(live.exec_seq, 1);
            (live.config.clone(), live.process_id.clone())
        };
        super::super::exec_handle::enter_idle_for_turn_checked(
            &kernel.inner,
            &cfg,
            &pid,
            1,
            TerminalFrameOutcome::Success,
        )
        .unwrap_or_else(|e| panic!("enter idle failed: {e}"));
        assert_eq!(
            runner.terminated_count(),
            1,
            "old turn exec must be reclaimed"
        );
        assert_eq!(runner.active_count(), 0);
        assert_eq!(
            arc.lock().unwrap_or_else(|e| e.into_inner()).state,
            RootState::IdleForTurn
        );

        kernel
            .send_goal_message(
                &repo,
                &goal_id,
                GoalMessageRequest {
                    content: "second turn".into(),
                },
            )
            .unwrap_or_else(|e| panic!("send message failed: {e}"));
        assert_eq!(
            runner.spawned_count(),
            2,
            "restart must spawn through runner"
        );
        assert_eq!(runner.active_count(), 1);
        assert_eq!(runner.terminated_count(), 1);
        {
            let live = arc.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(live.state, RootState::Running);
            assert_eq!(live.exec_seq, 2);
            assert_eq!(live.turns, 2);
        }

        {
            let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
            live.kill_tree();
        }
        assert_eq!(runner.terminated_count(), 2);
        assert_eq!(runner.active_count(), 0);
    }
}
