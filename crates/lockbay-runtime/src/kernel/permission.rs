use super::{
    handoff::{PERMISSION_HANDOFF_REASON, perform_handoff_locked},
    provider::{self, RootPolicy},
    rpc_wire::KernelNotice,
    service::AgentOsKernel,
    wire::{GoalView, UpdatePermissionRequest},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{GoalId, IsolationMode, PermissionMode, ProcessKind};
use lockbay_store::GoalRecord;

impl AgentOsKernel {
    pub fn update_goal_permission(
        &self,
        repo_root: &std::path::Path,
        goal_id: &GoalId,
        req: UpdatePermissionRequest,
    ) -> Result<GoalView> {
        let mode: PermissionMode = req
            .permission_mode
            .parse()
            .map_err(|err: lockbay_core::InvalidAgentOsValue| E::Invalid(err.to_string()))?;
        let effort = match req.reasoning_effort.as_deref() {
            Some(raw) => Some(provider::normalized_effort(raw)?),
            None => None,
        };
        let lock = self.inner.coord.goal_lock(goal_id);
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let db = db_path(repo_root)?;
        let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let existing = board
            .get_goal(goal_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Goal not found: {goal_id}")))?;
        if existing.state.is_terminal() {
            return Err(E::Conflict(format!("Goal {goal_id} is terminal")));
        }
        if mode == PermissionMode::FullAccess && existing.isolation_mode != IsolationMode::Worktree
        {
            return Err(E::Invalid("full_access requires worktree isolation".into()));
        }
        let existing_reference_dirs = !existing.reference_dirs.is_empty();
        let target_effort = effort.clone().or_else(|| existing.reasoning_effort.clone());
        let live_arc = self
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(goal_id)
            .cloned();
        let (provider_id, custom_script, old_mode, old_effort, live_pid) = match &live_arc {
            Some(arc) => {
                let live = arc.lock().unwrap_or_else(|e| e.into_inner());
                (
                    live.config.preset_id.clone(),
                    live.config
                        .custom_cmd
                        .as_deref()
                        .is_some_and(|cmd| !cmd.trim().is_empty()),
                    live.config.permission_mode,
                    live.config.reasoning_effort.clone(),
                    Some(live.process_id.clone()),
                )
            }
            None => {
                let latest = board
                    .list_processes(goal_id)
                    .map_err(map_board_err)?
                    .into_iter()
                    .filter(|p| p.kind == ProcessKind::Root)
                    .max_by_key(|p| p.generation);
                let preset = latest
                    .map(|p| p.preset_id)
                    .unwrap_or_else(|| super::drivers::default_preset_id().to_owned());
                let custom = super::drivers::driver_for(&preset)
                    .is_ok_and(|driver| driver.meta().custom_preset);
                (
                    preset,
                    custom,
                    existing.permission_mode,
                    existing.reasoning_effort.clone(),
                    None,
                )
            }
        };
        // Full capability-matrix authorization BEFORE any SQLite mutation.
        provider::authorize_root(&RootPolicy {
            provider: &provider_id,
            role: ProcessKind::Root,
            isolation: existing.isolation_mode,
            permission: mode,
            custom_script,
            trusted_custom_script: true,
            has_reference_dirs: existing_reference_dirs,
        })?;
        if live_arc.is_some()
            && super::budget_guard::budget_blocked(&board, &db, goal_id, live_pid.as_ref())?
        {
            return Err(E::Conflict(format!(
                "Goal {goal_id} usage budget exhausted or settlement pending"
            )));
        }
        let updated = super::control_events::update_goal_permission_config(
            &self.inner,
            &mut board,
            goal_id,
            (mode, effort.as_deref()),
            live_pid.as_ref().map(|pid| pid.to_string()),
        )?;
        drop(board);
        let changed = old_mode != mode || old_effort != target_effort;
        let rebuilt = if changed && live_arc.is_some() {
            Some(self.rebuild_for_permission(goal_id, mode, &target_effort)?)
        } else {
            None
        };
        let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let final_rec = board
            .get_goal(goal_id)
            .map_err(map_board_err)?
            .unwrap_or(updated);
        let root_pid = match rebuilt {
            Some(view) => Some(view.process_id),
            None => live_pid.map(|pid| pid.to_string()),
        };
        let view = super::session_meta::goal_view_with_meta(&board, final_rec, root_pid)?;
        self.inner.emit(KernelNotice::GoalUpdated {
            workspace_id: existing.workspace_id,
            payload: view.clone(),
        });
        Ok(view)
    }

    fn rebuild_for_permission(
        &self,
        goal_id: &GoalId,
        mode: PermissionMode,
        effort: &Option<String>,
    ) -> Result<super::wire::ProcessView> {
        let live_arc = self
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(goal_id)
            .cloned()
            .ok_or_else(|| E::Conflict("No active root process to rebuild".into()))?;
        let (old_pid, cfg) = {
            let mut live = live_arc.lock().unwrap_or_else(|e| e.into_inner());
            live.config.permission_mode = mode;
            live.config.reasoning_effort = effort.clone();
            (live.process_id.clone(), live.config.clone())
        };
        // Advance permission epoch, revoke all old tokens, stop every descendant of the old mode.
        self.inner.coord.bump_epoch(goal_id);
        self.inner.tokens.revoke_goal(goal_id);
        self.inner.children.cancel_goal_children_reason(
            &self.inner,
            goal_id,
            lockbay_core::ProcessState::Cancelled,
            "Permission changed; old descendants stopped",
        )?;
        match perform_handoff_locked(&self.inner, goal_id, &old_pid, PERMISSION_HANDOFF_REASON) {
            Ok(Some(view)) => Ok(view),
            Ok(None) => Err(E::Conflict("Root changed during permission rebuild".into())),
            Err(err) => {
                let _ = self.mark_failed_after_rebuild(goal_id, &cfg);
                Err(err)
            }
        }
    }

    fn mark_failed_after_rebuild(
        &self,
        goal_id: &GoalId,
        cfg: &super::root_guard::RootConfig,
    ) -> Result<()> {
        let mut board = crate::kernel::board_pool::checkout(&cfg.db_path).map_err(map_board_err)?;
        let failed: GoalRecord = super::control_events::fail_goal_with_session_meta(
            &self.inner,
            &mut board,
            goal_id,
            "permission_failed",
            false,
        )?;
        drop(board);
        let view = match crate::kernel::board_pool::checkout(&cfg.db_path) {
            Ok(board) => super::session_meta::goal_view_with_meta(&board, failed, None)?,
            Err(_) => GoalView::from_record(failed, None),
        };
        self.inner.emit(KernelNotice::GoalUpdated {
            workspace_id: cfg.workspace_id.clone(),
            payload: view,
        });
        Ok(())
    }
}
