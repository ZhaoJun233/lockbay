use crate::kernel::{
    child_monitor::ChildMeta, gc_worktree::cleanup_goal_worktrees, handoff::reap_in_db,
    rpc_wire::KernelNotice, service::KernelInner, session_meta::goal_view_with_meta_db,
};
use lockbay_core::{ProcessId, ProcessState};
use std::sync::Arc;

/// Child 计量失败后冻结所属 Goal：终止 Root 与其余 Child、落库 Goal 失败并阻止自动交接。
pub(super) fn freeze_goal_after_child_metering_failure(inner: &Arc<KernelInner>, meta: &ChildMeta) {
    let lock = inner.coord.cleanup_lock(&meta.goal_id);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let root_pid = terminate_goal_root(inner, meta);
    if let Err(error) = inner.children.cancel_goal_children_reason(
        inner,
        &meta.goal_id,
        ProcessState::Failed,
        "usage_metering_failed",
    ) {
        tracing::error!(%error, "child metering failure child cancellation failed");
    }
    inner.tokens.revoke_goal(&meta.goal_id);
    let result = inner.with_board(&meta.db_path, |board| {
        if let Some(pid) = &root_pid {
            super::super::control_events::cancel_open_asks(inner, board, &meta.workspace_id, pid)?;
            reap_in_db(
                inner,
                board,
                &meta.workspace_id,
                pid,
                (ProcessState::Failed, "usage_metering_failed".into()),
            )?;
        }
        super::super::control_events::fail_goal_with_session_meta(
            inner,
            board,
            &meta.goal_id,
            "usage_metering_failed",
            false,
        )
    });
    match result {
        Ok(goal) => {
            if let Ok(view) = goal_view_with_meta_db(&meta.db_path, goal, None) {
                inner.emit(KernelNotice::GoalUpdated {
                    workspace_id: meta.workspace_id.clone(),
                    payload: view,
                });
            }
            if let Err(error) = cleanup_goal_worktrees(&meta.repo_root, &meta.goal_id) {
                tracing::error!(%error, "metering failure worktree cleanup failed");
            }
            inner.budgets.clear_goal(&meta.goal_id);
            inner.prune_transcript_if_idle(&meta.goal_id);
        }
        Err(error) => tracing::error!(%error, "child metering failure goal settlement failed"),
    }
    inner.children.notify_changed();
}

fn terminate_goal_root(inner: &Arc<KernelInner>, meta: &ChildMeta) -> Option<ProcessId> {
    let arc = inner
        .roots
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&meta.goal_id)
        .cloned()?;
    let (pid, elapsed) = {
        let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
        let elapsed = live.clock.elapsed_ms();
        let pid = live.process_id.clone();
        live.kill_tree();
        (pid, elapsed)
    };
    inner.budgets.add_retired_ms(&meta.goal_id, elapsed);
    {
        let mut roots = inner.roots.lock().unwrap_or_else(|e| e.into_inner());
        if roots
            .get(&meta.goal_id)
            .is_some_and(|cur| Arc::ptr_eq(cur, &arc))
        {
            roots.remove(&meta.goal_id);
        }
    }
    inner.tokens.revoke_process(&pid);
    inner.coord.forget_process(&pid);
    meta.terminals.mark_process_channel_ended(pid.as_safe_id());
    Some(pid)
}
