use super::encode::goal_updated_event;
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::service::KernelInner,
    tasks::map_board_err,
};
use lockbay_core::{GoalId, PermissionMode};
use lockbay_store::{Blackboard, GoalHandoffRecord, GoalRecord, NewGoal, NewGoalHandoff};
use std::path::Path;

/// 同事务创建 Goal 并原子落库 `goal_updated`，提交后广播唤醒。
pub(in crate::kernel) fn create_goal(
    inner: &KernelInner,
    board: &mut Blackboard,
    goal: &NewGoal,
    seed: Option<&lockbay_store::agent_sessions::NewAgentSessionMeta>,
) -> Result<GoalRecord> {
    let (record, events) = board
        .create_goal_with_event_builder(goal, seed, |rec, meta| {
            let root = meta.and_then(|m| m.process_id.clone());
            Ok(vec![goal_updated_event(rec, root, meta)?])
        })
        .map_err(map_board_err)?;
    inner.publish_committed(board, &record.workspace_id, &events);
    Ok(record)
}

/// 同事务更新权限模式/effort 并原子落库 `goal_updated`（`root_process_id` 由调用方给定）。
pub(in crate::kernel) fn update_goal_permission_config(
    inner: &KernelInner,
    board: &mut Blackboard,
    goal_id: &GoalId,
    change: (PermissionMode, Option<&str>),
    root_process_id: Option<String>,
) -> Result<GoalRecord> {
    let (mode, effort) = change;
    let (record, events) = board
        .update_goal_permission_config_with_event_builder(goal_id, mode, effort, |rec, meta| {
            Ok(vec![goal_updated_event(rec, root_process_id, meta)?])
        })
        .map_err(map_board_err)?;
    inner.publish_committed(board, &record.workspace_id, &events);
    Ok(record)
}

/// 同事务落库 Goal `CANCELLED` + 会话失败元数据并原子落库 `goal_updated`。
pub(in crate::kernel) fn cancel_goal_with_session_meta(
    inner: &KernelInner,
    board: &mut Blackboard,
    goal_id: &GoalId,
) -> Result<GoalRecord> {
    let (record, events) = board
        .cancel_goal_with_session_meta_with_event_builder(goal_id, |rec, meta| {
            Ok(vec![goal_updated_event(rec, None, meta)?])
        })
        .map_err(map_board_err)?;
    inner.publish_committed(board, &record.workspace_id, &events);
    Ok(record)
}

/// 同事务落库 Goal `FAILED` + 会话失败元数据并原子落库 `goal_updated`。
pub(in crate::kernel) fn fail_goal_with_session_meta(
    inner: &KernelInner,
    board: &mut Blackboard,
    goal_id: &GoalId,
    reason: &str,
    resumable: bool,
) -> Result<GoalRecord> {
    let (record, events) = board
        .fail_goal_with_session_meta_with_event_builder(goal_id, reason, resumable, |rec, meta| {
            Ok(vec![goal_updated_event(rec, None, meta)?])
        })
        .map_err(map_board_err)?;
    inner.publish_committed(board, &record.workspace_id, &events);
    Ok(record)
}

/// 交接帧与后续启动共用预分配的新代次 Root ID。
pub(in crate::kernel) fn record_goal_handoff(
    inner: &KernelInner,
    board: &mut Blackboard,
    next_root: &lockbay_core::ProcessId,
    handoff: &NewGoalHandoff,
) -> Result<GoalHandoffRecord> {
    let workspace_id = board
        .get_goal(&handoff.goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("Goal not found: {}", handoff.goal_id)))?
        .workspace_id;
    let (record, events) = board
        .record_goal_handoff_with_event_builder(handoff, |rec, meta| {
            Ok(vec![goal_updated_event(
                rec,
                Some(next_root.to_string()),
                meta,
            )?])
        })
        .map_err(map_board_err)?;
    inner.publish_committed(board, &workspace_id, &events);
    Ok(record)
}

/// 创建/恢复启动失败时同事务回滚 Goal 为 FAILED 并标记不可恢复的启动失败。
pub(in crate::kernel) fn fail_goal_rollback(
    inner: &KernelInner,
    db: &Path,
    goal_id: &GoalId,
) -> Result<()> {
    let mut board = crate::kernel::board_pool::checkout(db).map_err(map_board_err)?;
    let (record, events) = board
        .fail_goal_with_session_meta_with_event_builder(
            goal_id,
            "spawn_failed",
            false,
            |rec, meta| Ok(vec![goal_updated_event(rec, None, meta)?]),
        )
        .map_err(map_board_err)?;
    inner.publish_committed(&board, &record.workspace_id, &events);
    Ok(())
}
