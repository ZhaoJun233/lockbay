use super::encode::{process_reaped_event, process_updated_event};
use crate::{artifacts::Result, kernel::service::KernelInner, tasks::map_board_err};
use lockbay_core::ProcessId;
use lockbay_store::{Blackboard, NewProcess, ProcessRecord, ProcessStatePatch};

/// 同事务创建 Process 并原子落库 `process_updated`。
pub(in crate::kernel) fn create_process(
    inner: &KernelInner,
    board: &mut Blackboard,
    workspace_id: &str,
    proc: &NewProcess,
) -> Result<ProcessRecord> {
    let (record, events) = board
        .create_process_with_event_builder(proc, |rec| Ok(vec![process_updated_event(rec)?]))
        .map_err(map_board_err)?;
    inner.publish_committed(board, workspace_id, &events);
    Ok(record)
}

/// 同事务更新 Process 状态并原子落库 `process_updated`。
pub(in crate::kernel) fn update_process_state(
    inner: &KernelInner,
    board: &mut Blackboard,
    workspace_id: &str,
    process_id: &ProcessId,
    patch: &ProcessStatePatch,
) -> Result<ProcessRecord> {
    let (record, events) = board
        .update_process_state_with_event_builder(process_id, patch, |rec| {
            Ok(vec![process_updated_event(rec)?])
        })
        .map_err(map_board_err)?;
    inner.publish_committed(board, workspace_id, &events);
    Ok(record)
}

/// 同事务落库 Process 回收态并原子落库 `process_reaped`。
pub(in crate::kernel) fn reap_process_state(
    inner: &KernelInner,
    board: &mut Blackboard,
    workspace_id: &str,
    process_id: &ProcessId,
    patch: &ProcessStatePatch,
) -> Result<ProcessRecord> {
    let (record, events) = board
        .update_process_state_with_event_builder(process_id, patch, |rec| {
            Ok(vec![process_reaped_event(rec)?])
        })
        .map_err(map_board_err)?;
    inner.publish_committed(board, workspace_id, &events);
    Ok(record)
}
