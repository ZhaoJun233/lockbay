mod ask_ops;
mod ipc;
mod ops;
mod record;
mod schema;
mod verdict;
mod verdict_ops;
mod worktree_refs;

use crate::{Blackboard, BoardError, StoreError, goals::require_goal};
use lockbay_core::{GoalId, ProcessId};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

pub(crate) use ask_ops::{
    ASK_COLS, cancel_open_asks_tx, create_ask_tx, escalate_ask_tx, reply_ask_tx, require_ask,
};
pub(crate) use ops::{create_process_tx, update_process_state_tx};
pub use record::{
    AskStatus, NewProcess, NewProcessAsk, NewProcessVerdict, ProcessAskRecord, ProcessRecord,
    ProcessStatePatch, ProcessVerdictRecord,
};
pub(crate) use record::{map_ask_row, map_process_row, map_verdict_row};
pub(crate) use schema::SCHEMA;
pub(crate) use verdict_ops::{VERDICT_COLS, record_verdict_tx};

pub(crate) const PROC_COLS: &str = "process_id,goal_id,parent_id,kind,state,isolation_mode,context_mode,\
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
        let created = ops::create_process_tx(&tx, proc)?;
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
        let updated = ops::update_process_state_tx(&tx, process_id, patch)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
