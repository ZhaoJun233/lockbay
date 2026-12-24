use super::model::{EXEC_COLS, ExecRecordKey, ProcessExecRecord, map_exec_row};
use super::state::ProcessExecState;
use super::store::{fetch_exec, immediate, require_exec, require_text, validate_key};
use crate::{Blackboard, BoardError, StoreError};
use rusqlite::params;

const TABLE: &str = "process_execs";

/// 合法前向流转；`active` 仅由绑定身份进入，任何回退或同态迁移均拒绝。
fn allowed_transition(from: ProcessExecState, next: ProcessExecState) -> bool {
    use ProcessExecState as S;
    matches!(
        (from, next),
        (S::Launching, S::Terminated | S::Unresolved | S::Reconciled)
            | (
                S::Active,
                S::Exited | S::Terminated | S::Unresolved | S::Reconciled
            )
            | (S::Exited | S::Terminated | S::Unresolved, S::Reconciled)
            | (S::Unresolved, S::Terminated)
    )
}

impl Blackboard {
    pub fn transition_process_exec_state(
        &self,
        key: &ExecRecordKey,
        next: ProcessExecState,
        updated_at: &str,
    ) -> Result<ProcessExecRecord, BoardError> {
        validate_key(key)?;
        require_text(updated_at, "updated_at")?;
        let tx = immediate(&self.conn)?;
        crate::migration_v3::require_v3_table(&tx, TABLE)?;
        let existing = require_exec(&tx, key)?;
        if !allowed_transition(existing.state, next) {
            return Err(BoardError::Conflict(format!(
                "invalid process exec transition: {} -> {}",
                existing.state.as_str(),
                next.as_str()
            )));
        }
        let changed = tx
            .execute(
                "UPDATE process_execs SET state=?1, updated_at=?2 \
                 WHERE process_id=?3 AND generation=?4 AND exec_seq=?5 AND state=?6;",
                params![
                    next.as_str(),
                    updated_at,
                    key.process_id,
                    i64::from(key.generation),
                    i64::from(key.exec_seq),
                    existing.state.as_str(),
                ],
            )
            .map_err(StoreError::from)?;
        if changed != 1 {
            return Err(BoardError::Conflict(format!(
                "process exec transition CAS failed: {}/{}/{}",
                key.process_id, key.generation, key.exec_seq
            )));
        }
        let updated = require_exec(&tx, key)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }

    /// 新执行即使已收敛，也不能让旧执行恢复授权。
    pub fn is_current_process_exec(&self, key: &ExecRecordKey) -> Result<bool, BoardError> {
        validate_key(key)?;
        self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM processes p JOIN process_execs e USING(process_id) \
             WHERE p.process_id=?1 AND p.generation=?2 AND p.active_exec_seq=?3 \
             AND e.generation=?2 AND e.exec_seq=?3 AND e.state='active' \
             AND NOT EXISTS(SELECT 1 FROM process_execs x WHERE x.process_id=p.process_id \
             AND (x.generation>?2 OR (x.generation=?2 AND x.exec_seq>?3) \
             OR (x.state IN ('launching','active','unresolved') AND (x.generation<>?2 OR x.exec_seq<>?3)))))",
            params![key.process_id, key.generation, key.exec_seq], |row| row.get(0),
        ).map_err(StoreError::from).map_err(BoardError::from)
    }

    pub fn get_process_exec(
        &self,
        key: &ExecRecordKey,
    ) -> Result<Option<ProcessExecRecord>, BoardError> {
        validate_key(key)?;
        if !crate::migration_v3::v3_table_available(&self.conn, TABLE)? {
            return Ok(None);
        }
        fetch_exec(&self.conn, key)
    }

    pub fn list_unreconciled_process_execs(&self) -> Result<Vec<ProcessExecRecord>, BoardError> {
        if !crate::migration_v3::v3_table_available(&self.conn, TABLE)? {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT {EXEC_COLS} FROM process_execs \
             WHERE state IN ('launching','active','unresolved') \
             ORDER BY created_at ASC, process_id ASC, generation ASC, exec_seq ASC;"
        );
        let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
        let rows = stmt
            .query_map([], map_exec_row)
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        rows.into_iter()
            .map(|row| row.map_err(BoardError::from))
            .collect()
    }
}
