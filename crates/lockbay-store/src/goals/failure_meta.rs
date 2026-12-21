use super::{GoalRecord, now_utc, require_goal};
use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{GoalId, GoalState, transition_goal_state};
use rusqlite::{OptionalExtension, TransactionBehavior, params};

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
        let existing = require_goal(&tx, goal_id)?;
        let record = if existing.state.is_terminal() {
            existing
        } else {
            transition_goal_state(existing.state, GoalState::Failed)
                .map_err(|err| BoardError::Conflict(err.to_string()))?;
            let now = now_utc(&tx)?;
            let changed = tx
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
            let updated = require_goal(&tx, goal_id)?;
            if updated.state != GoalState::Failed {
                return Err(BoardError::Conflict(format!(
                    "goal state update not applied: {goal_id}"
                )));
            }
            updated
        };
        write_failure_meta(&tx, goal_id, reason, resumable)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(record)
    }
}

fn write_failure_meta(
    tx: &rusqlite::Transaction<'_>,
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
