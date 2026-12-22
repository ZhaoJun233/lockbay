use lockbay_core::{GoalId, ProcessId};
use lockbay_store::BoardError;
use std::path::Path;

/// 崩溃交接产生的重试代次：仅该代次首次执行且尚未产生任何用量/未决行时，不重复记缺报。
pub(crate) fn is_crash_handoff_retry(
    db: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    exec_seq: u64,
    generation: u32,
) -> Result<bool, BoardError> {
    if exec_seq != 1 {
        return Ok(false);
    }
    let board = crate::kernel::board_pool::checkout(db)?;
    let handoffs = board.list_goal_handoffs(goal_id)?;
    let crash_handoff = handoffs.iter().any(|handoff| {
        handoff.to_generation == generation
            && matches!(
                handoff.reason.as_str(),
                "unexpected_exit" | "protocol_failed"
            )
    });
    if !crash_handoff {
        return Ok(false);
    }
    let report = board.process_usage_report(proc_id)?;
    Ok(report.requests == 0 && report.pending == 0)
}
