use super::{
    handoff::reap_in_db,
    review_bundle::cleanup_review_bundle,
    service::AgentOsKernel,
    wire::ProcessView,
    worktree_archive::{RetainRequest, effective_ttl_ms, now_utc_rfc3339, retain_worktree_once},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{ProcessId, ProcessKind, ProcessState};
use lockbay_store::WorktreeRecordState;
use std::{path::Path, sync::Arc};

impl AgentOsKernel {
    pub fn cancel_process(&self, repo_root: &Path, proc_id: &ProcessId) -> Result<ProcessView> {
        let db = db_path(repo_root)?;
        let mut board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let existing = board
            .get_process(proc_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Process not found: {proc_id}")))?;
        let ws = board
            .get_goal(&existing.goal_id)
            .map_err(map_board_err)?
            .map(|g| g.workspace_id)
            .unwrap_or_default();

        if let Some(child_arc) = self.inner.children.remove(proc_id) {
            let mut c = child_arc.lock().unwrap_or_else(|e| e.into_inner());
            self.inner
                .budgets
                .add_retired_ms(&existing.goal_id, c.clock.elapsed_ms());
            c.kill_tree();
        } else {
            let candidate = self
                .inner
                .roots
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&existing.goal_id)
                .cloned();
            let root_arc = match candidate {
                Some(arc) if arc.lock().ok().is_some_and(|r| r.process_id == *proc_id) => {
                    let mut roots = self.inner.roots.lock().unwrap_or_else(|e| e.into_inner());
                    match roots.get(&existing.goal_id) {
                        Some(cur) if Arc::ptr_eq(cur, &arc) => roots.remove(&existing.goal_id),
                        _ => None,
                    }
                }
                _ => None,
            };
            if let Some(arc) = root_arc {
                let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
                live.kill_tree();
                let terminals = live.config.terminals.clone();
                drop(live);
                terminals.mark_process_channel_ended(proc_id.as_safe_id());
            }
        }
        self.inner.tokens.revoke_process(proc_id);
        self.inner.coord.forget_process(proc_id);
        if let Err(error) =
            super::control_events::cancel_open_asks(&self.inner, &mut board, &ws, proc_id)
        {
            tracing::error!(%error, "cancel process ask failed");
        }
        reap_in_db(
            &self.inner,
            &mut board,
            &ws,
            proc_id,
            (
                ProcessState::Cancelled,
                "Cancelled via single-process intervention".into(),
            ),
        )?;
        if existing.kind == ProcessKind::Reviewer {
            cleanup_review_bundle(repo_root, &existing.goal_id, proc_id)?;
        }
        if existing.worktree_path.is_some() {
            let now = now_utc_rfc3339()?;
            let request = RetainRequest {
                workspace_id: &ws,
                worktree_id: proc_id.as_str(),
                state: WorktreeRecordState::CancelledRetained,
                now_rfc3339: &now,
                ttl_ms: effective_ttl_ms()?,
                reason: "Cancelled via single-process intervention",
                last_error: None,
            };
            retain_worktree_once(&board, &request)?;
        }
        self.inner.children.notify_changed();
        let updated = board
            .get_process(proc_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Process not found: {proc_id}")))?;
        Ok(ProcessView::from(updated))
    }
}
