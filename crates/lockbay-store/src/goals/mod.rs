mod failure_meta;
mod handoffs;
mod permission;
mod record;
mod schema;

use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{GoalId, GoalState, PermissionMode, transition_goal_state};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::collections::HashSet;

pub use handoffs::{GoalHandoffRecord, NewGoalHandoff};
pub(crate) use record::parse_col;
pub use record::{GoalRecord, NewGoal};

const MAX_REFERENCE_DIRS: usize = 8;

const GOAL_COLS: &str = "goal_id,workspace_id,title,prompt,state,permission_mode,isolation_mode,\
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
        if goal.workspace_id.trim().is_empty()
            || goal.title.trim().is_empty()
            || goal.prompt.trim().is_empty()
        {
            return Err(BoardError::Validation(
                "Goal workspace_id, title, and prompt must be non-empty".into(),
            ));
        }
        if !goal.permission_mode.allows_isolation(goal.isolation_mode) {
            return Err(BoardError::Validation(
                "full_access permission mode requires isolated worktree".into(),
            ));
        }
        let mut seen = HashSet::new();
        let mut ref_dirs = Vec::new();
        for dir in &goal.reference_dirs {
            let trimmed = dir.trim();
            if trimmed.is_empty() {
                return Err(BoardError::Validation(
                    "Reference directory path must be non-empty".into(),
                ));
            }
            if seen.insert(trimmed.to_owned()) {
                ref_dirs.push(trimmed.to_owned());
            }
        }
        if ref_dirs.len() > MAX_REFERENCE_DIRS {
            return Err(BoardError::Validation(format!(
                "At most {MAX_REFERENCE_DIRS} reference directories are allowed"
            )));
        }
        let ref_dirs_json = serde_json::to_string(&ref_dirs).map_err(StoreError::from)?;
        let limits_json = if goal.usage_limits.enabled() {
            Some(serde_json::to_string(&goal.usage_limits).map_err(StoreError::from)?)
        } else {
            None
        };
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let now = now_utc(&tx)?;
        tx.execute(
            "INSERT INTO goals (goal_id,workspace_id,title,prompt,state,permission_mode,\
             isolation_mode,generation,model_name,reasoning_effort,reference_dirs_json,\
             usage_limits_json,created_at,updated_at) \
             VALUES (?1,?2,?3,?4,'ACTIVE',?5,?6,1,?7,?8,?9,?10,?11,?12);",
            params![
                goal.goal_id.as_str(),
                goal.workspace_id,
                goal.title,
                goal.prompt,
                goal.permission_mode.as_str(),
                goal.isolation_mode.as_str(),
                goal.model_name,
                goal.reasoning_effort,
                ref_dirs_json,
                limits_json,
                now,
                now,
            ],
        )
        .map_err(StoreError::from)?;
        crate::usage::insert_goal_limits(&tx, &goal.goal_id, &goal.usage_limits)?;
        let created = require_goal(&tx, &goal.goal_id)?;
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
        let existing = require_goal(&tx, goal_id)?;
        transition_goal_state(existing.state, next)
            .map_err(|err| BoardError::Conflict(err.to_string()))?;
        let now = now_utc(&tx)?;
        tx.execute(
            "UPDATE goals SET state = ?1, updated_at = ?2 WHERE goal_id = ?3;",
            params![next.as_str(), now, goal_id.as_str()],
        )
        .map_err(StoreError::from)?;
        let updated = require_goal(&tx, goal_id)?;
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
        let existing = require_goal(&tx, goal_id)?;
        if existing.state.is_terminal() {
            return Err(BoardError::Conflict(format!(
                "Cannot change permission mode on terminal goal {goal_id}"
            )));
        }
        if !mode.allows_isolation(existing.isolation_mode) {
            return Err(BoardError::Validation(
                "full_access permission mode requires isolated worktree".into(),
            ));
        }
        let now = now_utc(&tx)?;
        tx.execute(
            "UPDATE goals SET permission_mode = ?1, updated_at = ?2 WHERE goal_id = ?3;",
            params![mode.as_str(), now, goal_id.as_str()],
        )
        .map_err(StoreError::from)?;
        let updated = require_goal(&tx, goal_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
