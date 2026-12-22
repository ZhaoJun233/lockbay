use super::{
    budget_tracker::{aggregate_exhausted_with_pending, flush_usage_state, pending_tokens},
    budget_tree::cascade_kill_goal,
    handoff::record_status_event,
    root_guard::RootConfig,
    service::KernelInner,
};
use lockbay_core::{GoalId, ProcessId};
use lockbay_store::Blackboard;
use serde_json::json;
use std::{path::Path, sync::Arc};

/// 统一准入判断：DB 读错 fail-closed；计入已结算耗尽、缺报/未决与内存暂存 token。
pub(super) fn budget_blocked(
    board: &Blackboard,
    db: &Path,
    goal_id: &GoalId,
    proc_id: Option<&ProcessId>,
) -> crate::artifacts::Result<bool> {
    let usage = board
        .goal_usage_report(goal_id)
        .map_err(crate::tasks::map_board_err)?;
    let pending = proc_id.map_or(0, |pid| pending_tokens(db, pid));
    Ok(aggregate_exhausted_with_pending(&usage, pending))
}

/// 会计入内存待结算 token 复查 Goal 预算是否耗尽/待决。
pub(super) fn budget_exhausted(
    board: &Blackboard,
    db: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> crate::artifacts::Result<bool> {
    budget_blocked(board, db, goal_id, Some(proc_id))
}

/// 结算待定用量、记录 budget_exhausted 并终止 Goal；调用方必须放弃启动下一代 Root。
pub(super) fn terminate_budget_exhausted(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> crate::artifacts::Result<()> {
    flush_usage_state(&cfg.db_path, goal_id, proc_id)?;
    record_status_event(
        inner,
        &cfg.db_path,
        goal_id,
        proc_id,
        json!({
            "event": "budget_exhausted",
            "goal_id": goal_id.as_str(),
            "reason": "Goal usage budget exhausted"
        }),
    );
    cascade_kill_goal(
        inner,
        &cfg.repo_root,
        goal_id,
        "Goal usage budget exhausted",
    )
}
