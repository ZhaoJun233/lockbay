mod ipc;
mod record;
mod schema;
mod verdict;
mod worktree_refs;

use crate::{
    Blackboard, BoardError, StoreError,
    goals::{now_utc, require_goal},
};
use lockbay_core::{
    ContextMode, GoalId, IsolationMode, ProcessId, ProcessKind, transition_process_state,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

pub use record::{
    AskStatus, NewProcess, NewProcessAsk, NewProcessVerdict, ProcessAskRecord, ProcessRecord,
    ProcessStatePatch, ProcessVerdictRecord,
};
pub(crate) use schema::SCHEMA;

const PROC_COLS: &str = "process_id,goal_id,parent_id,kind,state,isolation_mode,context_mode,\
cap_mask,depth,generation,preset_id,model_name,reasoning_effort,worktree_path,snapshot_commit,\
exit_summary,created_at,updated_at";

fn fetch_process(
    conn: &Connection,
    process_id: &ProcessId,
) -> Result<Option<ProcessRecord>, BoardError> {
    if !crate::migration::table_exists(conn, "processes")? {
        return Ok(None);
    }
    let sql = format!("SELECT {PROC_COLS} FROM processes WHERE process_id = ?1;");
    match conn
        .query_row(&sql, [process_id.as_str()], record::map_process_row)
        .optional()
        .map_err(StoreError::from)?
    {
        Some(parsed) => Ok(Some(parsed?)),
        None => Ok(None),
    }
}

pub(crate) fn require_process(
    conn: &Connection,
    process_id: &ProcessId,
) -> Result<ProcessRecord, BoardError> {
    fetch_process(conn, process_id)?
        .ok_or_else(|| BoardError::NotFound(format!("Process not found: {process_id}")))
}

fn validate_new_process(conn: &Connection, proc: &NewProcess) -> Result<(), BoardError> {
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

impl Blackboard {
    /// 全表枚举进程（包含 goal_id 指向缺失 Goal 的历史悬空行），供清理前引用保护使用。
    pub fn list_all_processes(&self) -> Result<Vec<ProcessRecord>, BoardError> {
        if !crate::migration::table_exists(&self.conn, "processes")? {
            return Ok(Vec::new());
        }
        let sql = format!("SELECT {PROC_COLS} FROM processes ORDER BY rowid ASC;");
        let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
        let rows = stmt
            .query_map([], record::map_process_row)
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        rows.into_iter()
            .map(|r| r.map_err(BoardError::from))
            .collect()
    }
}

impl Blackboard {
    pub fn create_process(&mut self, proc: &NewProcess) -> Result<ProcessRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        validate_new_process(&tx, proc)?;
        let now = now_utc(&tx)?;
        tx.execute(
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
        let created = require_process(&tx, &proc.process_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(created)
    }

    pub fn get_process(&self, process_id: &ProcessId) -> Result<Option<ProcessRecord>, BoardError> {
        fetch_process(&self.conn, process_id)
    }

    pub fn list_processes(&self, goal_id: &GoalId) -> Result<Vec<ProcessRecord>, BoardError> {
        require_goal(&self.conn, goal_id)?;
        let sql = format!(
            "SELECT {PROC_COLS} FROM processes WHERE goal_id = ?1 \
             ORDER BY depth ASC, created_at ASC, rowid ASC;"
        );
        let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
        let rows = stmt
            .query_map([goal_id.as_str()], record::map_process_row)
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        rows.into_iter()
            .map(|r| r.map_err(BoardError::from))
            .collect()
    }

    pub fn list_child_processes(
        &self,
        parent_id: &ProcessId,
    ) -> Result<Vec<ProcessRecord>, BoardError> {
        require_process(&self.conn, parent_id)?;
        let sql = format!(
            "SELECT {PROC_COLS} FROM processes WHERE parent_id = ?1 \
             ORDER BY created_at ASC, rowid ASC;"
        );
        let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
        let rows = stmt
            .query_map([parent_id.as_str()], record::map_process_row)
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        rows.into_iter()
            .map(|r| r.map_err(BoardError::from))
            .collect()
    }

    pub fn update_process_state(
        &mut self,
        process_id: &ProcessId,
        patch: &ProcessStatePatch,
    ) -> Result<ProcessRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let existing = require_process(&tx, process_id)?;
        transition_process_state(existing.state, patch.next_state)
            .map_err(|err| BoardError::Conflict(err.to_string()))?;
        if existing.kind == ProcessKind::Probe && patch.worktree_path.is_some() {
            return Err(BoardError::Validation(
                "Probe process cannot attach a worktree_path".into(),
            ));
        }
        let now = now_utc(&tx)?;
        let changed = tx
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
        let updated = require_process(&tx, process_id)?;
        if updated.state != patch.next_state {
            return Err(BoardError::Conflict(format!(
                "process state update not applied: {process_id}"
            )));
        }
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
