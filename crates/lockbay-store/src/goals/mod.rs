mod failure_meta;
mod handoffs;
mod ops;
mod permission;
mod record;
mod schema;

use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{GoalId, GoalState, PermissionMode};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

pub(crate) use failure_meta::{cancel_goal_with_session_meta_tx, fail_goal_with_session_meta_tx};
pub(crate) use handoffs::record_goal_handoff_tx;
pub use handoffs::{GoalHandoffRecord, NewGoalHandoff};
pub(crate) use ops::{
    create_goal_tx, update_goal_permission_config_tx, update_goal_permission_tx,
    update_goal_state_tx,
};
pub use record::{GoalRecord, NewGoal};
pub(crate) use record::{map_goal_row, parse_col};

pub(crate) const GOAL_COLS: &str = "goal_id,workspace_id,title,prompt,state,permission_mode,isolation_mode,\
generation,model_name,reasoning_effort,reference_dirs_json,usage_limits_json,created_at,updated_at";

/// 按外键依赖顺序初始化全部 Agent OS STRICT 表与索引。
pub(crate) fn init_all(conn: &Connection) -> Result<(), BoardError> {
    conn.execute_batch(schema::SCHEMA)
        .map_err(StoreError::from)?;
    conn.execute_batch(crate::agent_sessions::SCHEMA)
        .map_err(StoreError::from)?;
    conn.execute_batch(crate::processes::SCHEMA)
        .map_err(StoreError::from)?;
    conn.execute_batch(crate::transcript::SCHEMA)
        .map_err(StoreError::from)?;
    conn.execute_batch(crate::usage::AGENT_OS_SCHEMA)
        .map_err(StoreError::from)?;
    Ok(())
}

pub(crate) fn now_utc(conn: &Connection) -> Result<String, BoardError> {
    conn.query_row(
        "SELECT strftime('%Y-%m-%dT%H:%M:%f+00:00','now');",
        [],
        |r| r.get(0),
    )
    .map_err(StoreError::from)
    .map_err(BoardError::from)
}

fn fetch_goal(conn: &Connection, goal_id: &GoalId) -> Result<Option<GoalRecord>, BoardError> {
    if !crate::migration::table_exists(conn, "goals")? {
        return Ok(None);
    }
    let sql = format!("SELECT {GOAL_COLS} FROM goals WHERE goal_id = ?1;");
    match conn
        .query_row(&sql, [goal_id.as_str()], record::map_goal_row)
        .optional()
        .map_err(StoreError::from)?
    {
        Some(parsed) => Ok(Some(parsed?)),
        None => Ok(None),
    }
}

pub(crate) fn require_goal(conn: &Connection, goal_id: &GoalId) -> Result<GoalRecord, BoardError> {
    fetch_goal(conn, goal_id)?
        .ok_or_else(|| BoardError::NotFound(format!("Goal not found: {goal_id}")))
}

impl Blackboard {
    pub fn create_goal(&mut self, goal: &NewGoal) -> Result<GoalRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = ops::create_goal_tx(&tx, goal)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(created)
    }

    pub fn get_goal(&self, goal_id: &GoalId) -> Result<Option<GoalRecord>, BoardError> {
        fetch_goal(&self.conn, goal_id)
    }

    pub fn list_goals(&self, workspace_id: Option<&str>) -> Result<Vec<GoalRecord>, BoardError> {
        if !crate::migration::table_exists(&self.conn, "goals")? {
            return Ok(Vec::new());
        }
        let rows = match workspace_id {
            Some(ws) => {
                let sql = format!(
                    "SELECT {GOAL_COLS} FROM goals WHERE workspace_id = ?1 ORDER BY created_at ASC, rowid ASC;"
                );
                let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
                stmt.query_map([ws], record::map_goal_row)
                    .map_err(StoreError::from)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(StoreError::from)?
            }
            None => {
                let sql =
                    format!("SELECT {GOAL_COLS} FROM goals ORDER BY created_at ASC, rowid ASC;");
                let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
                stmt.query_map([], record::map_goal_row)
                    .map_err(StoreError::from)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(StoreError::from)?
            }
        };
        rows.into_iter()
            .map(|r| r.map_err(BoardError::from))
            .collect()
    }

    pub fn update_goal_state(
        &mut self,
        goal_id: &GoalId,
        next: GoalState,
    ) -> Result<GoalRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = ops::update_goal_state_tx(&tx, goal_id, next)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }

    pub fn update_goal_permission(
        &mut self,
        goal_id: &GoalId,
        mode: PermissionMode,
    ) -> Result<GoalRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = ops::update_goal_permission_tx(&tx, goal_id, mode)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
