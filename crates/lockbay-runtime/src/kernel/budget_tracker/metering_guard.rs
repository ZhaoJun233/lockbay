use super::usage_session::{flush_pending_usage, usage_metering_failed};
use crate::{
    kernel::{
        child_monitor::ChildMeta,
        child_settlement::finish_child,
        exec_events::finish_pipeline,
        exec_output::OutputPipeline,
        gc_worktree::cleanup_goal_worktrees,
        handoff::reap_in_db,
        monitor_io::{OutputContext, flush_process_usage},
        root_guard::RootConfig,
        rpc_wire::KernelNotice,
        service::KernelInner,
        session_meta::goal_view_with_meta_db,
    },
    tasks::map_board_err,
};
use lockbay_core::{EndReason, ProcessId, ProcessState};
use std::sync::{Arc, atomic::Ordering};

/// 冲刷暂存用量并检查进程是否记录过计量失败；返回 false 表示收尾必须按失败收敛。
pub(crate) fn flush_usage_checked(inner: &Arc<KernelInner>, ctx: &OutputContext) -> bool {
    match flush_pending_usage(&ctx.db_path, &ctx.goal_id, &ctx.proc_id) {
        Ok(_) => {
            flush_process_usage(inner, ctx);
            true
        }
        Err(error) => {
            tracing::error!(%error, "usage flush failed");
            false
        }
    }
}

/// Root 收尾刷新：健康返回 true；失败直接终止并标记 Goal，绝不触发交接。
pub(crate) fn flush_guarded(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    ctx: &OutputContext,
) -> bool {
    if flush_usage_checked(inner, ctx) && !usage_metering_failed(&ctx.db_path, &ctx.proc_id) {
        return true;
    }
    fail_root_metering(inner, cfg, &ctx.proc_id);
    false
}

/// Root 管线收尾：合并 finish 与冲刷，任何错误或已记录的计量失败均阻止自动交接。
pub(crate) fn finish_pipeline_guarded(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    reason: EndReason,
) -> bool {
    let mut failed = false;
    if let Err(error) = finish_pipeline(inner, ctx, pipeline, reason) {
        tracing::error!(%error, "root pipeline finish failed");
        failed = true;
    }
    if !flush_usage_checked(inner, ctx) {
        failed = true;
    }
    if failed || usage_metering_failed(&ctx.db_path, &ctx.proc_id) {
        fail_root_metering(inner, cfg, &ctx.proc_id);
        return false;
    }
    true
}

/// Child 收尾刷新：健康返回 true；计量持久化失败时终止句柄并按失败收敛。
pub(crate) fn flush_child_guarded(
    inner: &Arc<KernelInner>,
    meta: &ChildMeta,
    ctx: &OutputContext,
) -> bool {
    if flush_usage_checked(inner, ctx) && !usage_metering_failed(&ctx.db_path, &ctx.proc_id) {
        return true;
    }
    fail_child_metering(inner, meta);
    false
}

/// Child 管线收尾：计量/落库失败时终止句柄并标记失败，绝不当作正常完成。
pub(crate) fn finish_child_pipeline(
    inner: &Arc<KernelInner>,
    meta: &ChildMeta,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    reason: EndReason,
) -> bool {
    let mut failed = false;
    if let Err(error) = finish_pipeline(inner, ctx, pipeline, reason) {
        tracing::error!(%error, "child pipeline finish failed");
        failed = true;
    }
    if !flush_usage_checked(inner, ctx) {
        failed = true;
    }
    if failed || usage_metering_failed(&ctx.db_path, &ctx.proc_id) {
        fail_child_metering(inner, meta);
        return false;
    }
    true
}

/// 计量/缺报落库失败：终止 Root 句柄、冻结 Goal 为不可恢复失败，禁止自动交接重启。
pub(crate) fn fail_root_metering(inner: &Arc<KernelInner>, cfg: &RootConfig, proc_id: &ProcessId) {
    let lock = inner.coord.cleanup_lock(&cfg.goal_id);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let current = inner
        .roots
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&cfg.goal_id)
        .cloned();
    if let Some(arc) = current {
        let matched = {
            let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
            if live.process_id == *proc_id {
                inner
                    .budgets
                    .add_retired_ms(&cfg.goal_id, live.clock.elapsed_ms());
                live.kill_tree();
                true
            } else {
                false
            }
        };
        if matched {
            let mut roots = inner.roots.lock().unwrap_or_else(|e| e.into_inner());
            if roots
                .get(&cfg.goal_id)
                .is_some_and(|cur| Arc::ptr_eq(cur, &arc))
            {
                roots.remove(&cfg.goal_id);
            }
        }
    }
    inner.tokens.revoke_process(proc_id);
    inner.coord.forget_process(proc_id);
    cfg.terminals
        .mark_process_channel_ended(proc_id.as_safe_id());
    let result = inner.with_board(&cfg.db_path, |board| {
        board.cancel_open_asks(proc_id).map_err(map_board_err)?;
        reap_in_db(
            inner,
            board,
            &cfg.workspace_id,
            proc_id,
            (ProcessState::Failed, "usage_metering_failed".into()),
        )?;
        let goal = board
            .fail_goal_with_session_meta(&cfg.goal_id, "usage_metering_failed", false)
            .map_err(map_board_err)?;
        Ok(goal)
    });
    match result {
        Ok(goal) => {
            if let Ok(view) = goal_view_with_meta_db(&cfg.db_path, goal, None) {
                inner.emit(KernelNotice::GoalUpdated {
                    workspace_id: cfg.workspace_id.clone(),
                    payload: view,
                });
            }
            if let Err(error) = cleanup_goal_worktrees(&cfg.repo_root, &cfg.goal_id) {
                tracing::error!(%error, "metering failure worktree cleanup failed");
            }
            inner.budgets.clear_goal(&cfg.goal_id);
            inner.prune_transcript_if_idle(&cfg.goal_id);
        }
        Err(error) => tracing::error!(%error, "metering failure settlement failed"),
    }
    inner.children.notify_changed();
}

/// Child 计量/落库失败：终止并回收句柄，标记失败，绝不当作成功完成。
pub(crate) fn fail_child_metering(inner: &Arc<KernelInner>, meta: &ChildMeta) {
    meta.cancel.store(true, Ordering::Release);
    if let Some(arc) = inner.children.remove(&meta.proc_id) {
        let elapsed = arc
            .lock()
            .map(|mut child| {
                let elapsed = child.clock.elapsed_ms();
                child.kill_tree();
                elapsed
            })
            .unwrap_or(0);
        inner.budgets.add_retired_ms(&meta.goal_id, elapsed);
    }
    inner.tokens.revoke_process(&meta.proc_id);
    inner.coord.forget_process(&meta.proc_id);
    super::metering_freeze::freeze_goal_after_child_metering_failure(inner, meta);
    finish_child(
        inner,
        meta,
        ProcessState::Failed,
        "usage_metering_failed: child usage persistence failure".into(),
        None,
    );
}
