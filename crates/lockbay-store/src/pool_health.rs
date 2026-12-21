use crate::{Blackboard, BoardError, StoreError};

/// Snapshot of connection-local health used to decide whether a pooled handle may be reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConnectionHealth {
    pub user_version: i32,
    pub schema_version: i32,
    pub autocommit: bool,
    pub query_only: bool,
    pub readonly: bool,
}

impl Blackboard {
    pub fn connection_health(&self) -> Result<ConnectionHealth, BoardError> {
        let user_version: i32 = self
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(StoreError::from)?;
        let schema_version: i32 = self
            .conn
            .query_row("PRAGMA schema_version", [], |r| r.get(0))
            .map_err(StoreError::from)?;
        let query_only: i64 = self
            .conn
            .query_row("PRAGMA query_only", [], |r| r.get(0))
            .map_err(StoreError::from)?;
        let readonly = self
            .conn
            .is_readonly(rusqlite::MAIN_DB)
            .map_err(StoreError::from)?;
        Ok(ConnectionHealth {
            user_version,
            schema_version,
            autocommit: self.conn.is_autocommit(),
            query_only: query_only != 0,
            readonly,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_flags_open_transaction_query_only_and_readonly_connections()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("health.db");
        let board = Blackboard::new(&path)?;
        let clean = board.connection_health()?;
        assert!(clean.autocommit && !clean.query_only && !clean.readonly);
        board.conn.execute_batch("BEGIN IMMEDIATE; INSERT INTO tasks(task_id,title,prompt,created_at,updated_at) VALUES('tx','t','p','n','n')")?;
        let dirty = board.connection_health()?;
        assert!(!dirty.autocommit, "open transaction must be flagged");
        board.conn.execute_batch("ROLLBACK")?;
        let snapshot = Blackboard::read_snapshot(&path)?;
        let ro = snapshot.connection_health()?;
        assert!(
            !ro.autocommit && ro.query_only && ro.readonly,
            "snapshot must be flagged readonly"
        );
        Ok(())
    }
}
