use crate::{Blackboard, StoreError};
use rusqlite::{Connection, OpenFlags};
use std::{collections::HashSet, path::Path, time::Duration};

impl Blackboard {
    /// A short, consistent read snapshot. Closing the connection ends the deferred transaction.
    pub fn read_snapshot(path: &Path) -> Result<Self, StoreError> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        conn.busy_timeout(Duration::from_millis(500))?;
        conn.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON; BEGIN DEFERRED;")?;
        crate::migration::check_reader(&conn)?;
        Ok(Self { conn })
    }
    pub fn task_worktree_ids(&self) -> Result<HashSet<String>, StoreError> {
        if !crate::migration::table_exists(&self.conn, "tasks")? {
            return Ok(HashSet::new());
        }
        let mut stmt = self
            .conn
            .prepare("SELECT DISTINCT worktree_id FROM tasks WHERE worktree_id IS NOT NULL")?;
        Ok(stmt
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }
}
