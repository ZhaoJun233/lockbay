use super::encode::verdict_completed_event;
use crate::{artifacts::Result, kernel::service::KernelInner, tasks::map_board_err};
use lockbay_store::{Blackboard, NewProcessVerdict, ProcessVerdictRecord};

/// 同事务落库 Review Verdict 并原子落库 `review_completed`。
pub(in crate::kernel) fn record_verdict(
    inner: &KernelInner,
    board: &mut Blackboard,
    workspace_id: &str,
    input: &NewProcessVerdict,
) -> Result<ProcessVerdictRecord> {
    let (record, events) = board
        .record_verdict_with_event_builder(input, |rec| Ok(vec![verdict_completed_event(rec)?]))
        .map_err(map_board_err)?;
    inner.publish_committed(board, workspace_id, &events);
    Ok(record)
}
