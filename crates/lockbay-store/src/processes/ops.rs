use super::{record, require_process};
use crate::{
    BoardError, StoreError,
    goals::{now_utc, require_goal},
};
use lockbay_core::{ContextMode, IsolationMode, ProcessId, ProcessKind, transition_process_state};
use rusqlite::{Connection, params};

fn validate_new_process(conn: &Connection, proc: &record::NewProcess) -> Result<(), BoardError> {
    require_goal(conn, &proc.goal_id)?;
    if proc.generation == 0 || proc.preset_id.trim().is_empty() {
        return Err(BoardError::Validation(
            "Process generation >= 1 and non-empty preset_id are required".into(),
        ));
    }
    if !proc.cap_mask.valid_for_kind(proc.kind) {
        return Err(BoardError::Validation(format!(
            "Capability mask exceeds boundary for process kind {}",
            proc.kind
        )));
    }
    if proc.kind == ProcessKind::Probe
        && (proc.isolation_mode != IsolationMode::SharedReadOnly || proc.worktree_path.is_some())
    {
        return Err(BoardError::Validation(
            "Probe process must use shared_read_only without a worktree".into(),
        ));
    }
    if proc.kind == ProcessKind::Reviewer
        && (proc.context_mode != ContextMode::Fresh
            || proc.isolation_mode != IsolationMode::SharedReadOnly)
    {
        return Err(BoardError::Validation(
            "Reviewer process requires fresh context and shared_read_only isolation".into(),
        ));
    }
    match (proc.kind, &proc.parent_id) {
        (ProcessKind::Root, None) if proc.depth == 0 => Ok(()),
        (ProcessKind::Root, _) => Err(BoardError::Validation(
            "Root process must have no parent and depth 0".into(),
        )),
        (_, Some(parent_id)) => {
            let parent = require_process(conn, parent_id)?;
            if parent.goal_id != proc.goal_id {
                return Err(BoardError::Validation(
                    "Parent process must belong to the same goal".into(),
                ));
            }
            if proc.depth != parent.depth.saturating_add(1) {
                return Err(BoardError::Validation(
                    "Child process depth must equal parent depth + 1".into(),
                ));
            }
            Ok(())
        }
        (_, None) => Err(BoardError::Validation(
            "Non-root process requires a parent_id".into(),
        )),
    }
}

/// 在调用方事务内创建 Process，不提交事务。
pub(crate) fn create_process_tx(
    conn: &Connection,
    proc: &record::NewProcess,
) -> Result<record::ProcessRecord, BoardError> {
    validate_new_process(conn, proc)?;
    let now = now_utc(conn)?;
    conn.execute(
        "INSERT INTO processes (process_id,goal_id,parent_id,kind,state,isolation_mode,\
         context_mode,cap_mask,depth,generation,preset_id,model_name,reasoning_effort,\
         worktree_path,created_at,updated_at) \
         VALUES (?1,?2,?3,?4,'STARTING',?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15);",
        params![
            proc.process_id.as_str(),
            proc.goal_id.as_str(),
            proc.parent_id.as_ref().map(ProcessId::as_str),
            proc.kind.as_str(),
            proc.isolation_mode.as_str(),
            proc.context_mode.as_str(),
            i64::from(proc.cap_mask.bits()),
            i64::from(proc.depth),
            i64::from(proc.generation),
            proc.preset_id,
            proc.model_name,
            proc.reasoning_effort,
            proc.worktree_path,
            now,
            now,
        ],
    )
    .map_err(StoreError::from)?;
    require_process(conn, &proc.process_id)
}

/// 在调用方事务内校验状态转换并更新 Process，不提交事务。
pub(crate) fn update_process_state_tx(
    conn: &Connection,
    process_id: &ProcessId,
    patch: &record::ProcessStatePatch,
) -> Result<record::ProcessRecord, BoardError> {
    let existing = require_process(conn, process_id)?;
    transition_process_state(existing.state, patch.next_state)
        .map_err(|err| BoardError::Conflict(err.to_string()))?;
    if existing.kind == ProcessKind::Probe && patch.worktree_path.is_some() {
        return Err(BoardError::Validation(
            "Probe process cannot attach a worktree_path".into(),
        ));
    }
    let now = now_utc(conn)?;
    let changed = conn
        .execute(
            "UPDATE processes SET state = ?1, worktree_path = COALESCE(?2, worktree_path), \
             snapshot_commit = COALESCE(?3, snapshot_commit), \
             exit_summary = COALESCE(?4, exit_summary), updated_at = ?5 WHERE process_id = ?6;",
            params![
                patch.next_state.as_str(),
                patch.worktree_path,
                patch.snapshot_commit,
                patch.exit_summary,
                now,
                process_id.as_str(),
            ],
        )
        .map_err(StoreError::from)?;
    if changed != 1 {
        return Err(BoardError::Conflict(format!(
            "process state update skipped: {process_id}"
        )));
    }
    let updated = require_process(conn, process_id)?;
    if updated.state != patch.next_state {
        return Err(BoardError::Conflict(format!(
            "process state update not applied: {process_id}"
        )));
    }
    Ok(updated)
}
