use super::encode::ask_required_event;
use crate::{artifacts::Result, kernel::service::KernelInner, tasks::map_board_err};
use lockbay_core::ProcessId;
use lockbay_store::{Blackboard, NewProcessAsk, ProcessAskRecord};

/// 同事务创建 Ask 并原子落库 `process_ask_required`。
pub(in crate::kernel) fn create_ask(
    inner: &KernelInner,
    board: &mut Blackboard,
    workspace_id: &str,
    ask: &NewProcessAsk,
) -> Result<ProcessAskRecord> {
    let (record, events) = board
        .create_ask_with_event_builder(ask, |rec| Ok(vec![ask_required_event(rec)?]))
        .map_err(map_board_err)?;
    inner.publish_committed(board, workspace_id, &events);
    Ok(record)
}

/// 同事务答复 Ask 并原子落库答复后的 Ask 视图事件。
pub(in crate::kernel) fn reply_ask(
    inner: &KernelInner,
    board: &mut Blackboard,
    workspace_id: &str,
    ask_id: &str,
    answer: &str,
) -> Result<ProcessAskRecord> {
    let (record, events) = board
        .reply_ask_with_event_builder(ask_id, answer, |rec| Ok(vec![ask_required_event(rec)?]))
        .map_err(map_board_err)?;
    inner.publish_committed(board, workspace_id, &events);
    Ok(record)
}

/// 同事务升级 Ask 并原子落库升级后的 Ask 视图事件。
pub(in crate::kernel) fn escalate_ask(
    inner: &KernelInner,
    board: &mut Blackboard,
    workspace_id: &str,
    ask_id: &str,
) -> Result<ProcessAskRecord> {
    let (record, events) = board
        .escalate_ask_with_event_builder(ask_id, |rec| Ok(vec![ask_required_event(rec)?]))
        .map_err(map_board_err)?;
    inner.publish_committed(board, workspace_id, &events);
    Ok(record)
}

/// 同事务取消进程全部 Open Ask，并为每条已取消 Ask 落库事件。
pub(in crate::kernel) fn cancel_open_asks(
    inner: &KernelInner,
    board: &mut Blackboard,
    workspace_id: &str,
    process_id: &ProcessId,
) -> Result<usize> {
    let (count, events) = board
        .cancel_open_asks_with_event_builder(process_id, |asks| {
            asks.iter().map(ask_required_event).collect()
        })
        .map_err(map_board_err)?;
    inner.publish_committed(board, workspace_id, &events);
    Ok(count)
}
