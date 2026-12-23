use super::{now_utc, record, require_goal};
use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::GoalId;
use rusqlite::{OptionalExtension, TransactionBehavior, params};

pub use record::{GoalHandoffRecord, NewGoalHandoff};

const HANDOFF_COLS: &str = "handoff_id,goal_id,from_generation,to_generation,reason,\
snapshot_json,created_at";

/// 在调用方事务内写入交接记录并推进 Goal 代数，不提交事务。
pub(crate) fn record_goal_handoff_tx(
    conn: &rusqlite::Connection,
    handoff: &NewGoalHandoff,
) -> Result<GoalHandoffRecord, BoardError> {
    if handoff.handoff_id.trim().is_empty() || handoff.reason.trim().is_empty() {
        return Err(BoardError::Validation(
            "Handoff id and reason must be non-empty".into(),
        ));
    }
    serde_json::from_str::<serde_json::Value>(&handoff.snapshot_json)
        .map_err(|err| BoardError::Validation(format!("Invalid handoff snapshot JSON: {err}")))?;
    let existing = require_goal(conn, &handoff.goal_id)?;
    if existing.state.is_terminal() {
        return Err(BoardError::Conflict(format!(
            "Cannot hand off terminal goal {}",
            handoff.goal_id
        )));
    }
    let to_gen = existing
        .generation
        .checked_add(1)
        .ok_or_else(|| BoardError::Conflict("Goal generation overflow".into()))?;
    let now = now_utc(conn)?;
    conn.execute(
        "INSERT INTO goal_handoffs (handoff_id,goal_id,from_generation,to_generation,\
         reason,snapshot_json,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7);",
        params![
            handoff.handoff_id,
            handoff.goal_id.as_str(),
            i64::from(existing.generation),
            i64::from(to_gen),
            handoff.reason,
            handoff.snapshot_json,
            now,
        ],
    )
    .map_err(StoreError::from)?;
    conn.execute(
        "UPDATE goals SET generation = ?1, updated_at = ?2 WHERE goal_id = ?3;",
        params![i64::from(to_gen), now, handoff.goal_id.as_str()],
    )
    .map_err(StoreError::from)?;
    let sql = format!("SELECT {HANDOFF_COLS} FROM goal_handoffs WHERE handoff_id = ?1;");
    let created = conn
        .query_row(&sql, [&handoff.handoff_id], record::map_handoff_row)
        .map_err(StoreError::from)??;
    Ok(created)
}

impl Blackboard {
    pub fn record_goal_handoff(
        &mut self,
        handoff: &NewGoalHandoff,
    ) -> Result<GoalHandoffRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = record_goal_handoff_tx(&tx, handoff)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(created)
    }

    pub fn list_goal_handoffs(
        &self,
        goal_id: &GoalId,
    ) -> Result<Vec<GoalHandoffRecord>, BoardError> {
        require_goal(&self.conn, goal_id)?;
        let sql = format!(
            "SELECT {HANDOFF_COLS} FROM goal_handoffs WHERE goal_id = ?1 ORDER BY to_generation ASC;"
        );
        let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
        let rows = stmt
            .query_map([goal_id.as_str()], record::map_handoff_row)
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        rows.into_iter()
            .map(|r| r.map_err(BoardError::from))
            .collect()
    }

    pub fn latest_goal_handoff(
        &self,
        goal_id: &GoalId,
    ) -> Result<Option<GoalHandoffRecord>, BoardError> {
        require_goal(&self.conn, goal_id)?;
        let sql = format!(
            "SELECT {HANDOFF_COLS} FROM goal_handoffs WHERE goal_id = ?1 \
             ORDER BY to_generation DESC LIMIT 1;"
        );
        match self
            .conn
            .query_row(&sql, [goal_id.as_str()], record::map_handoff_row)
            .optional()
            .map_err(StoreError::from)?
        {
            Some(parsed) => Ok(Some(parsed?)),
            None => Ok(None),
        }
    }

    pub fn update_goal_reasoning_effort(
        &mut self,
        goal_id: &GoalId,
        effort: Option<&str>,
    ) -> Result<record::GoalRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let existing = require_goal(&tx, goal_id)?;
        if existing.state.is_terminal() {
            return Err(BoardError::Conflict(format!(
                "Cannot change reasoning_effort on terminal goal {goal_id}"
            )));
        }
        let now = now_utc(&tx)?;
        tx.execute(
            "UPDATE goals SET reasoning_effort = ?1, updated_at = ?2 WHERE goal_id = ?3;",
            params![effort, now, goal_id.as_str()],
        )
        .map_err(StoreError::from)?;
        let updated = require_goal(&tx, goal_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
