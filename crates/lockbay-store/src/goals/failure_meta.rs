use super::{GoalRecord, now_utc, require_goal};
use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{GoalId, GoalState, transition_goal_state};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

impl Blackboard {
    /// 单事务原子落库 Goal 终态 `FAILED` 与会话失败元数据；任一步失败整体回滚，Goal 保持原非终态。
    pub fn fail_goal_with_session_meta(
        &mut self,
        goal_id: &GoalId,
        reason: &str,
        resumable: bool,
    ) -> Result<GoalRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let record = fail_goal_with_session_meta_tx(&tx, goal_id, reason, resumable)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(record)
    }
}

/// 在调用方事务内校验并落库 Goal 取消态与会话失败元数据：终态 Goal 先拒绝且不写任何行。
pub(crate) fn cancel_goal_with_session_meta_tx(
    conn: &Connection,
    goal_id: &GoalId,
) -> Result<GoalRecord, BoardError> {
    let updated = super::ops::update_goal_state_tx(conn, goal_id, GoalState::Cancelled)?;
    write_failure_meta(conn, goal_id, "cancelled", false)?;
    Ok(updated)
}

/// 在调用方事务内原子落库 Goal 失败态与会话失败元数据，不提交事务。
pub(crate) fn fail_goal_with_session_meta_tx(
    conn: &Connection,
    goal_id: &GoalId,
    reason: &str,
    resumable: bool,
) -> Result<GoalRecord, BoardError> {
    let existing = require_goal(conn, goal_id)?;
    let record = if existing.state.is_terminal() {
        existing
    } else {
        transition_goal_state(existing.state, GoalState::Failed)
            .map_err(|err| BoardError::Conflict(err.to_string()))?;
        let now = now_utc(conn)?;
        let changed = conn
            .execute(
                "UPDATE goals SET state = ?1, updated_at = ?2 WHERE goal_id = ?3;",
                params![GoalState::Failed.as_str(), now, goal_id.as_str()],
            )
            .map_err(StoreError::from)?;
        if changed != 1 {
            return Err(BoardError::Conflict(format!(
                "goal state update skipped: {goal_id}"
            )));
        }
        let updated = require_goal(conn, goal_id)?;
        if updated.state != GoalState::Failed {
            return Err(BoardError::Conflict(format!(
                "goal state update not applied: {goal_id}"
            )));
        }
        updated
    };
    write_failure_meta(conn, goal_id, reason, resumable)?;
    Ok(record)
}

fn write_failure_meta(
    tx: &Connection,
    goal_id: &GoalId,
    reason: &str,
    resumable: bool,
) -> Result<(), BoardError> {
    let latest: i64 = tx
        .query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM process_transcript_events WHERE goal_id = ?1;",
            [goal_id.as_str()],
            |row| row.get(0),
        )
        .map_err(StoreError::from)?;
    if latest < 0 {
        return Err(BoardError::Validation("confirmed_seq must be >= 0".into()));
    }
    let exists: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM agent_session_meta WHERE goal_id = ?1;",
            [goal_id.as_str()],
            |row| row.get(0),
        )
        .optional()
        .map_err(StoreError::from)?;
    let now = now_utc(tx)?;
    let changed = if exists.is_some() {
        tx.execute(
            "UPDATE agent_session_meta SET failure_reason = ?2, resumable = ?3, \
             confirmed_seq = MAX(confirmed_seq, ?4), updated_at = ?5 WHERE goal_id = ?1;",
            params![goal_id.as_str(), reason, i64::from(resumable), latest, now],
        )
        .map_err(StoreError::from)?
    } else {
        tx.execute(
            "INSERT INTO agent_session_meta (goal_id,process_id,source_goal_id,provider_session_id,\
             failure_reason,confirmed_seq,idempotency_key,resumable,max_turns,context_threshold_pct,\
             max_exec_ms,created_at,updated_at) \
             VALUES (?1,NULL,NULL,NULL,?2,?3,NULL,?4,NULL,NULL,NULL,?5,?5);",
            params![goal_id.as_str(), reason, latest, i64::from(resumable), now],
        )
        .map_err(StoreError::from)?
    };
    if changed != 1 {
        return Err(BoardError::Conflict(format!(
            "session meta write skipped: {goal_id}"
        )));
    }
    Ok(())
}
