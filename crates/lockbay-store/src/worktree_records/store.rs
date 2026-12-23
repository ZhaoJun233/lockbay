use super::{
    model::{NewWorktreeRecord, WORKTREE_COLS, WorktreeRecord, map_worktree_row},
    validate::{require_text, validate_new},
};
use crate::{Blackboard, BoardError, StoreError};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

const TABLE: &str = "worktree_records";

/// `&self` 写入 API 下以 `BEGIN IMMEDIATE` 开启事务（同一连接不嵌套）。
pub(super) fn immediate(conn: &Connection) -> Result<rusqlite::Transaction<'_>, BoardError> {
    rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(|err| BoardError::from(StoreError::from(err)))
}

pub(super) fn fetch_record(
    conn: &Connection,
    workspace_id: &str,
    worktree_id: &str,
) -> Result<Option<WorktreeRecord>, BoardError> {
    let sql = format!(
        "SELECT {WORKTREE_COLS} FROM worktree_records \
         WHERE workspace_id = ?1 AND worktree_id = ?2;"
    );
    match conn
        .query_row(&sql, params![workspace_id, worktree_id], map_worktree_row)
        .optional()
        .map_err(StoreError::from)?
    {
        Some(parsed) => Ok(Some(parsed?)),
        None => Ok(None),
    }
}

pub(super) fn require_record(
    conn: &Connection,
    workspace_id: &str,
    worktree_id: &str,
) -> Result<WorktreeRecord, BoardError> {
    fetch_record(conn, workspace_id, worktree_id)?.ok_or_else(|| {
        BoardError::NotFound(format!(
            "worktree record not found: {workspace_id}/{worktree_id}"
        ))
    })
}

pub(super) fn list_by(
    conn: &Connection,
    clause: &str,
    args: &[&str],
) -> Result<Vec<WorktreeRecord>, BoardError> {
    let sql = format!("SELECT {WORKTREE_COLS} FROM worktree_records WHERE {clause};");
    let mut stmt = conn.prepare(&sql).map_err(StoreError::from)?;
    let rows = stmt
        .query_map(
            rusqlite::params_from_iter(args.iter().copied()),
            map_worktree_row,
        )
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    rows.into_iter()
        .map(|row| row.map_err(BoardError::from))
        .collect()
}

impl Blackboard {
    pub fn insert_worktree_record(
        &self,
        rec: &NewWorktreeRecord,
    ) -> Result<WorktreeRecord, BoardError> {
        let stamps = validate_new(rec)?;
        let tx = immediate(&self.conn)?;
        crate::migration_v3::require_v3_table(&tx, TABLE)?;
        if fetch_record(&tx, &rec.workspace_id, &rec.worktree_id)?.is_some() {
            return Err(BoardError::Conflict(format!(
                "worktree record already exists: {}/{}",
                rec.workspace_id, rec.worktree_id
            )));
        }
        let inserted = tx
            .execute(
                "INSERT INTO worktree_records(workspace_id,worktree_id,process_id,goal_id,\
                 generation,branch,base_oid,snapshot_oid,state,revision,retained_at,expires_at,\
                 reason,operation_id,last_error,created_at,updated_at) \
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,1,?10,?11,?12,?13,?14,?15,?16);",
                params![
                    rec.workspace_id,
                    rec.worktree_id,
                    rec.process_id,
                    rec.goal_id,
                    rec.generation.map(i64::from),
                    rec.branch,
                    rec.base_oid,
                    rec.snapshot_oid,
                    rec.state.as_str(),
                    stamps.retained_at,
                    stamps.expires_at,
                    rec.reason,
                    rec.operation_id,
                    rec.last_error,
                    stamps.created_at,
                    stamps.updated_at,
                ],
            )
            .map_err(StoreError::from)?;
        if inserted != 1 {
            return Err(BoardError::Conflict(
                "worktree record insert did not affect one row".into(),
            ));
        }
        let created = require_record(&tx, &rec.workspace_id, &rec.worktree_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(created)
    }

    pub fn get_worktree_record(
        &self,
        workspace_id: &str,
        worktree_id: &str,
    ) -> Result<Option<WorktreeRecord>, BoardError> {
        require_text(workspace_id, "workspace_id")?;
        require_text(worktree_id, "worktree_id")?;
        if !crate::migration_v3::v3_table_available(&self.conn, TABLE)? {
            return Ok(None);
        }
        fetch_record(&self.conn, workspace_id, worktree_id)
    }

    pub fn list_worktree_records(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<WorktreeRecord>, BoardError> {
        require_text(workspace_id, "workspace_id")?;
        if !crate::migration_v3::v3_table_available(&self.conn, TABLE)? {
            return Ok(Vec::new());
        }
        list_by(
            &self.conn,
            "workspace_id = ?1 ORDER BY created_at ASC, worktree_id ASC",
            &[workspace_id],
        )
    }

    pub fn find_worktree_records_by_process(
        &self,
        workspace_id: &str,
        process_id: &str,
    ) -> Result<Vec<WorktreeRecord>, BoardError> {
        require_text(workspace_id, "workspace_id")?;
        require_text(process_id, "process_id")?;
        if !crate::migration_v3::v3_table_available(&self.conn, TABLE)? {
            return Ok(Vec::new());
        }
        list_by(
            &self.conn,
            "workspace_id = ?1 AND process_id = ?2 ORDER BY created_at ASC, worktree_id ASC",
            &[workspace_id, process_id],
        )
    }
}
