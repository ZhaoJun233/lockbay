use super::state::WorktreeRecordState;
use crate::StoreError;
use rusqlite::Row;
use serde::{Deserialize, Serialize};
use std::io;

pub(super) const WORKTREE_COLS: &str = "workspace_id,worktree_id,process_id,goal_id,generation,\
branch,base_oid,snapshot_oid,state,revision,retained_at,expires_at,reason,operation_id,last_error,\
created_at,updated_at";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeRecord {
    pub workspace_id: String,
    pub worktree_id: String,
    pub process_id: Option<String>,
    pub goal_id: Option<String>,
    pub generation: Option<u32>,
    pub branch: String,
    pub base_oid: Option<String>,
    pub snapshot_oid: Option<String>,
    pub state: WorktreeRecordState,
    pub revision: u64,
    pub retained_at: Option<String>,
    pub expires_at: Option<String>,
    pub reason: Option<String>,
    pub operation_id: Option<String>,
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewWorktreeRecord {
    pub workspace_id: String,
    pub worktree_id: String,
    pub process_id: Option<String>,
    pub goal_id: Option<String>,
    pub generation: Option<u32>,
    pub branch: String,
    pub base_oid: Option<String>,
    pub snapshot_oid: Option<String>,
    pub state: WorktreeRecordState,
    pub retained_at: Option<String>,
    pub expires_at: Option<String>,
    pub reason: Option<String>,
    pub operation_id: Option<String>,
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorktreeTransition {
    pub workspace_id: String,
    pub worktree_id: String,
    pub expected_revision: Option<u64>,
    pub allowed_from: Vec<WorktreeRecordState>,
    pub next_state: WorktreeRecordState,
    pub process_id: Option<String>,
    pub goal_id: Option<String>,
    pub generation: Option<u32>,
    pub branch: Option<String>,
    pub base_oid: Option<String>,
    pub snapshot_oid: Option<String>,
    pub retained_at: Option<String>,
    pub expires_at: Option<String>,
    pub reason: Option<String>,
    pub operation_id: Option<String>,
    pub last_error: Option<String>,
    pub updated_at: String,
}

pub(super) fn map_worktree_row(
    row: &Row<'_>,
) -> rusqlite::Result<Result<WorktreeRecord, StoreError>> {
    let state_raw: String = row.get(8)?;
    let generation_raw: Option<i64> = row.get(4)?;
    let revision_raw: i64 = row.get(9)?;
    let record = (|| -> Result<WorktreeRecord, StoreError> {
        let generation = match generation_raw {
            Some(raw) => Some(
                u32::try_from(raw)
                    .map_err(|_| StoreError::Io(io::Error::other("invalid worktree generation")))?,
            ),
            None => None,
        };
        let revision = u64::try_from(revision_raw)
            .map_err(|_| StoreError::Io(io::Error::other("invalid worktree revision")))?;
        Ok(WorktreeRecord {
            workspace_id: row.get(0)?,
            worktree_id: row.get(1)?,
            process_id: row.get(2)?,
            goal_id: row.get(3)?,
            generation,
            branch: row.get(5)?,
            base_oid: row.get(6)?,
            snapshot_oid: row.get(7)?,
            state: WorktreeRecordState::parse_col(&state_raw)?,
            revision,
            retained_at: row.get(10)?,
            expires_at: row.get(11)?,
            reason: row.get(12)?,
            operation_id: row.get(13)?,
            last_error: row.get(14)?,
            created_at: row.get(15)?,
            updated_at: row.get(16)?,
        })
    })();
    Ok(record)
}
