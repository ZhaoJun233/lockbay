use super::{now_utc, record, require_goal};
use crate::{BoardError, StoreError};
use lockbay_core::{GoalId, GoalState, PermissionMode, transition_goal_state};
use rusqlite::{Connection, params};
use std::collections::HashSet;

const MAX_REFERENCE_DIRS: usize = 8;

/// 在调用方事务内创建 Goal（含 usage limits），不提交事务。
pub(crate) fn create_goal_tx(
    conn: &Connection,
    goal: &record::NewGoal,
) -> Result<record::GoalRecord, BoardError> {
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
    let now = now_utc(conn)?;
    conn.execute(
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
    crate::usage::insert_goal_limits(conn, &goal.goal_id, &goal.usage_limits)?;
    require_goal(conn, &goal.goal_id)
}

/// 在调用方事务内执行状态转换并更新 goal，不提交事务。
pub(crate) fn update_goal_state_tx(
    conn: &Connection,
    goal_id: &GoalId,
    next: GoalState,
) -> Result<record::GoalRecord, BoardError> {
    let existing = require_goal(conn, goal_id)?;
    transition_goal_state(existing.state, next)
        .map_err(|err| BoardError::Conflict(err.to_string()))?;
    let now = now_utc(conn)?;
    conn.execute(
        "UPDATE goals SET state = ?1, updated_at = ?2 WHERE goal_id = ?3;",
        params![next.as_str(), now, goal_id.as_str()],
    )
    .map_err(StoreError::from)?;
    require_goal(conn, goal_id)
}

fn validate_permission_change(
    existing: &record::GoalRecord,
    goal_id: &GoalId,
    mode: PermissionMode,
) -> Result<(), BoardError> {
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
    Ok(())
}

/// 在调用方事务内更新权限模式（可选 reasoning_effort），不提交事务。
pub(crate) fn update_goal_permission_config_tx(
    conn: &Connection,
    goal_id: &GoalId,
    mode: PermissionMode,
    effort: Option<&str>,
) -> Result<record::GoalRecord, BoardError> {
    let existing = require_goal(conn, goal_id)?;
    validate_permission_change(&existing, goal_id, mode)?;
    let now = now_utc(conn)?;
    match effort {
        Some(value) => conn
            .execute(
                "UPDATE goals SET permission_mode = ?1, reasoning_effort = ?2, updated_at = ?3 WHERE goal_id = ?4;",
                params![mode.as_str(), value, now, goal_id.as_str()],
            )
            .map_err(StoreError::from)?,
        None => conn
            .execute(
                "UPDATE goals SET permission_mode = ?1, updated_at = ?2 WHERE goal_id = ?3;",
                params![mode.as_str(), now, goal_id.as_str()],
            )
            .map_err(StoreError::from)?,
    };
    require_goal(conn, goal_id)
}

/// 在调用方事务内仅更新权限模式，不提交事务。
pub(crate) fn update_goal_permission_tx(
    conn: &Connection,
    goal_id: &GoalId,
    mode: PermissionMode,
) -> Result<record::GoalRecord, BoardError> {
    let existing = require_goal(conn, goal_id)?;
    validate_permission_change(&existing, goal_id, mode)?;
    let now = now_utc(conn)?;
    conn.execute(
        "UPDATE goals SET permission_mode = ?1, updated_at = ?2 WHERE goal_id = ?3;",
        params![mode.as_str(), now, goal_id.as_str()],
    )
    .map_err(StoreError::from)?;
    require_goal(conn, goal_id)
}
