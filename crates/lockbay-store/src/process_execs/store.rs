use super::model::{
    EXEC_COLS, ExecIdentityBind, ExecRecordKey, NewProcessExec, ProcessExecRecord, map_exec_row,
};
use super::state::ProcessExecState;
use crate::{Blackboard, BoardError, StoreError};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

const TABLE: &str = "process_execs";

/// `&self` 写入 API 下以 `BEGIN IMMEDIATE` 开启事务（同一连接不嵌套）。
pub(super) fn immediate(conn: &Connection) -> Result<rusqlite::Transaction<'_>, BoardError> {
    rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(|err| BoardError::from(StoreError::from(err)))
}

pub(super) fn require_text(value: &str, label: &str) -> Result<(), BoardError> {
    if value.trim().is_empty() {
        return Err(BoardError::Validation(format!("{label} must be non-empty")));
    }
    Ok(())
}

pub(super) fn validate_key(key: &ExecRecordKey) -> Result<(), BoardError> {
    require_text(&key.process_id, "process_id")?;
    if key.generation == 0 || key.exec_seq == 0 {
        return Err(BoardError::Validation(
            "generation and exec_seq must be >= 1".into(),
        ));
    }
    Ok(())
}

pub(super) fn fetch_exec(
    conn: &Connection,
    key: &ExecRecordKey,
) -> Result<Option<ProcessExecRecord>, BoardError> {
    let sql = format!(
        "SELECT {EXEC_COLS} FROM process_execs \
         WHERE process_id = ?1 AND generation = ?2 AND exec_seq = ?3;"
    );
    match conn
        .query_row(
            &sql,
            params![
                key.process_id,
                i64::from(key.generation),
                i64::from(key.exec_seq)
            ],
            map_exec_row,
        )
        .optional()
        .map_err(StoreError::from)?
    {
        Some(parsed) => Ok(Some(parsed?)),
        None => Ok(None),
    }
}

pub(super) fn require_exec(
    conn: &Connection,
    key: &ExecRecordKey,
) -> Result<ProcessExecRecord, BoardError> {
    fetch_exec(conn, key)?.ok_or_else(|| {
        BoardError::NotFound(format!(
            "process exec not found: {}/{}/{}",
            key.process_id, key.generation, key.exec_seq
        ))
    })
}

impl Blackboard {
    /// 写入 `launching` 意图（身份同空），并同步缓存 `processes.active_exec_seq`。
    pub fn insert_process_exec_launching(
        &self,
        req: &NewProcessExec,
    ) -> Result<ProcessExecRecord, BoardError> {
        require_text(&req.process_id, "process_id")?;
        require_text(&req.instance_id, "instance_id")?;
        require_text(&req.created_at, "created_at")?;
        require_text(&req.updated_at, "updated_at")?;
        if req.generation == 0 || req.exec_seq == 0 {
            return Err(BoardError::Validation(
                "generation and exec_seq must be >= 1".into(),
            ));
        }
        let key = ExecRecordKey {
            process_id: req.process_id.clone(),
            generation: req.generation,
            exec_seq: req.exec_seq,
        };
        let tx = immediate(&self.conn)?;
        crate::migration_v3::require_v3_table(&tx, TABLE)?;
        if fetch_exec(&tx, &key)?.is_some() {
            return Err(BoardError::Conflict(format!(
                "process exec already exists: {}/{}/{}",
                key.process_id, key.generation, key.exec_seq
            )));
        }
        let inserted = tx
            .execute(
                "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
                 pid_start_token,state,created_at,updated_at) \
                 VALUES (?1,?2,?3,?4,NULL,NULL,'launching',?5,?6);",
                params![
                    req.process_id,
                    i64::from(req.generation),
                    i64::from(req.exec_seq),
                    req.instance_id,
                    req.created_at,
                    req.updated_at,
                ],
            )
            .map_err(StoreError::from)?;
        if inserted != 1 {
            return Err(BoardError::Conflict(
                "process exec insert did not affect one row".into(),
            ));
        }
        tx.execute(
            "UPDATE processes SET active_exec_seq = ?1 WHERE process_id = ?2;",
            params![i64::from(req.exec_seq), req.process_id],
        )
        .map_err(StoreError::from)?;
        let created = require_exec(&tx, &key)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(created)
    }

    /// 仅允许从 `launching` 绑定非零 `os_pid` 与非空指纹后转 `active`。
    pub fn bind_process_exec_identity(
        &self,
        bind: &ExecIdentityBind,
    ) -> Result<ProcessExecRecord, BoardError> {
        require_text(&bind.process_id, "process_id")?;
        require_text(&bind.pid_start_token, "pid_start_token")?;
        require_text(&bind.updated_at, "updated_at")?;
        if bind.generation == 0 || bind.exec_seq == 0 {
            return Err(BoardError::Validation(
                "generation and exec_seq must be >= 1".into(),
            ));
        }
        if bind.os_pid == 0 {
            return Err(BoardError::Validation("os_pid must be positive".into()));
        }
        let key = ExecRecordKey {
            process_id: bind.process_id.clone(),
            generation: bind.generation,
            exec_seq: bind.exec_seq,
        };
        let tx = immediate(&self.conn)?;
        crate::migration_v3::require_v3_table(&tx, TABLE)?;
        let existing = require_exec(&tx, &key)?;
        if existing.state != ProcessExecState::Launching {
            return Err(BoardError::Conflict(format!(
                "cannot bind identity from state {}",
                existing.state.as_str()
            )));
        }
        let changed = tx
            .execute(
                "UPDATE process_execs SET os_pid=?1, pid_start_token=?2, state='active', \
                 updated_at=?3 WHERE process_id=?4 AND generation=?5 AND exec_seq=?6 \
                 AND state='launching';",
                params![
                    i64::from(bind.os_pid),
                    bind.pid_start_token,
                    bind.updated_at,
                    bind.process_id,
                    i64::from(bind.generation),
                    i64::from(bind.exec_seq),
                ],
            )
            .map_err(StoreError::from)?;
        if changed != 1 {
            return Err(BoardError::Conflict(format!(
                "process exec bind CAS failed: {}/{}/{}",
                key.process_id, key.generation, key.exec_seq
            )));
        }
        let updated = require_exec(&tx, &key)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
