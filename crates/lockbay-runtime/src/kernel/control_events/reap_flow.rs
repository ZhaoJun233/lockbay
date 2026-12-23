use super::{cancel_open_asks, reap_process_state, update_process_state};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::{
        budget_children::retain_reaped_worktree, budget_tracker::flush_usage_state,
        rpc_wire::ReapRequest, service::AgentOsKernel, wire::ProcessView,
    },
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::ProcessState;
use lockbay_store::ProcessStatePatch;
use std::{path::Path, sync::Arc};

/// 单进程回收：原子落库取消 Ask、终态与 REAPED 事件并清理句柄/令牌/预算。
pub(in crate::kernel) fn reap_process(
    kernel: &AgentOsKernel,
    repo_root: &Path,
    process_id: &lockbay_core::ProcessId,
    req: ReapRequest,
) -> Result<ProcessView> {
    let db = db_path(repo_root)?;
    let mut board = kernel.inner.boards.checkout(&db).map_err(map_board_err)?;
    let existing = board
        .get_process(process_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("Process not found: {process_id}")))?;
    let workspace_id = board
        .get_goal(&existing.goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("Goal not found: {}", existing.goal_id)))?
        .workspace_id;
    if let Some(child_arc) = kernel.inner.children.remove(process_id) {
        let mut c = child_arc.lock().unwrap_or_else(|e| e.into_inner());
        kernel
            .inner
            .budgets
            .add_retired_ms(&existing.goal_id, c.clock.elapsed_ms());
        c.kill_tree();
    }
    let live_opt = {
        let candidate = kernel
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&existing.goal_id)
            .cloned();
        match candidate {
            Some(arc) if arc.lock().ok().is_some_and(|l| l.process_id == *process_id) => {
                let mut roots = kernel.inner.roots.lock().unwrap_or_else(|e| e.into_inner());
                match roots.get(&existing.goal_id) {
                    Some(cur) if Arc::ptr_eq(cur, &arc) => roots.remove(&existing.goal_id),
                    _ => None,
                }
            }
            _ => None,
        }
    };
    if let Some(arc) = live_opt {
        let mut r = arc.lock().unwrap_or_else(|e| e.into_inner());
        kernel
            .inner
            .budgets
            .add_retired_ms(&existing.goal_id, r.clock.elapsed_ms());
        r.kill_tree();
        let terminals = r.config.terminals.clone();
        drop(r);
        terminals.mark_process_channel_ended(process_id.as_safe_id());
    }
    kernel.inner.tokens.revoke_process(process_id);
    kernel.inner.coord.forget_process(process_id);
    flush_usage_state(&db, &existing.goal_id, process_id)?;
    cancel_open_asks(&kernel.inner, &mut board, &workspace_id, process_id)?;
    kernel.inner.children.notify_changed();

    if existing.state == ProcessState::Reaped {
        return Ok(ProcessView::from(existing));
    }
    if existing.state.is_live() {
        let terminal = if req.failed {
            ProcessState::Failed
        } else {
            ProcessState::Completed
        };
        let patch = ProcessStatePatch {
            next_state: terminal,
            worktree_path: None,
            snapshot_commit: None,
            exit_summary: req
                .exit_summary
                .map(|s| super::super::redaction::redact_text(&s))
                .or_else(|| Some("Reaped via kernel".into())),
        };
        if let Err(error) =
            update_process_state(&kernel.inner, &mut board, &workspace_id, process_id, &patch)
        {
            tracing::error!(%error, "reap terminal state update failed");
        }
    }
    let reaped_patch = ProcessStatePatch {
        next_state: ProcessState::Reaped,
        worktree_path: None,
        snapshot_commit: None,
        exit_summary: None,
    };
    let reaped = reap_process_state(
        &kernel.inner,
        &mut board,
        &workspace_id,
        process_id,
        &reaped_patch,
    )?;
    retain_reaped_worktree(
        &board,
        &workspace_id,
        process_id,
        existing.state,
        "reaped_via_kernel",
    )?;
    let view = ProcessView::from(reaped);
    kernel
        .inner
        .emit(super::super::rpc_wire::KernelNotice::ProcessReaped {
            workspace_id,
            payload: view.clone(),
        });
    Ok(view)
}
