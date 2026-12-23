use super::{
    child_monitor::ChildMeta, gc_worktree::cleanup_process_worktree,
    review_bundle::remove_review_bundle, rpc_wire::KernelNotice, service::KernelInner,
    wire::ProcessView,
};
use lockbay_core::{ProcessKind, ProcessState};
use lockbay_store::ProcessStatePatch;
use std::sync::Arc;
pub(super) fn finish_child(
    inner: &Arc<KernelInner>,
    meta: &ChildMeta,
    next_state: ProcessState,
    summary: String,
    snapshot_commit: Option<String>,
) {
    let result = inner.with_board(&meta.db_path, |board| {
        use crate::tasks::map_board_err;
        let rec = board
            .get_process(&meta.proc_id)
            .map_err(map_board_err)?
            .ok_or_else(|| crate::artifacts::ArtifactError::Missing(meta.proc_id.to_string()))?;
        if !rec.state.is_live() {
            return Ok(None);
        }
        super::control_events::cancel_open_asks(inner, board, &meta.workspace_id, &meta.proc_id)?;
        let patch = ProcessStatePatch {
            next_state,
            worktree_path: None,
            snapshot_commit,
            exit_summary: Some(summary),
        };
        super::control_events::update_process_state(
            inner,
            board,
            &meta.workspace_id,
            &meta.proc_id,
            &patch,
        )?;
        super::control_events::reap_process_state(
            inner,
            board,
            &meta.workspace_id,
            &meta.proc_id,
            &super::handoff::state_only(ProcessState::Reaped),
        )
        .map(Some)
    });
    match result {
        Ok(Some(reaped)) => {
            inner.emit(KernelNotice::ProcessReaped {
                workspace_id: meta.workspace_id.clone(),
                payload: ProcessView::from(reaped),
            });
            if meta.kind == ProcessKind::Reviewer {
                remove_review_bundle(&meta.repo_root, &meta.goal_id, &meta.proc_id);
                if let Err(error) = cleanup_process_worktree(&meta.repo_root, &meta.proc_id) {
                    tracing::error!(%error,"worktree retained");
                }
            }
        }
        Ok(None) => (),
        Err(error) => tracing::error!(%error,"child settlement failed; artifacts retained"),
    }
    inner.children.notify_changed();
}
