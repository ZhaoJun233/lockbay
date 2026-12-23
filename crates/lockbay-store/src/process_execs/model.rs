use super::state::ProcessExecState;
use crate::StoreError;
use rusqlite::Row;
use serde::{Deserialize, Serialize};
use std::io;

pub(super) const EXEC_COLS: &str = "process_id,generation,exec_seq,instance_id,os_pid,\
pid_start_token,state,created_at,updated_at";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessExecRecord {
    pub process_id: String,
    pub generation: u32,
    pub exec_seq: u32,
    pub instance_id: String,
    pub os_pid: Option<u32>,
    pub pid_start_token: Option<String>,
    pub state: ProcessExecState,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewProcessExec {
    pub process_id: String,
    pub generation: u32,
    pub exec_seq: u32,
    pub instance_id: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecIdentityBind {
    pub process_id: String,
    pub generation: u32,
    pub exec_seq: u32,
    pub os_pid: u32,
    pub pid_start_token: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ExecRecordKey {
    pub process_id: String,
    pub generation: u32,
    pub exec_seq: u32,
}

pub(super) fn map_exec_row(
    row: &Row<'_>,
) -> rusqlite::Result<Result<ProcessExecRecord, StoreError>> {
    let generation_raw: i64 = row.get(1)?;
    let exec_seq_raw: i64 = row.get(2)?;
    let os_pid_raw: Option<i64> = row.get(4)?;
    let state_raw: String = row.get(6)?;
    let record = (|| -> Result<ProcessExecRecord, StoreError> {
        let generation = u32::try_from(generation_raw)
            .map_err(|_| StoreError::Io(io::Error::other("invalid exec generation")))?;
        let exec_seq = u32::try_from(exec_seq_raw)
            .map_err(|_| StoreError::Io(io::Error::other("invalid exec_seq")))?;
        let os_pid = match os_pid_raw {
            Some(raw) => Some(
                u32::try_from(raw)
                    .map_err(|_| StoreError::Io(io::Error::other("invalid os_pid")))?,
            ),
            None => None,
        };
        Ok(ProcessExecRecord {
            process_id: row.get(0)?,
            generation,
            exec_seq,
            instance_id: row.get(3)?,
            os_pid,
            pid_start_token: row.get(5)?,
            state: ProcessExecState::parse_col(&state_raw)?,
            created_at: row.get(7)?,
            updated_at: row.get(8)?,
        })
    })();
    Ok(record)
}
