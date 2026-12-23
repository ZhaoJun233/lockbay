use crate::{BoardError, StoreError};
use rusqlite::Connection;

pub(crate) const CURRENT_USER_VERSION: i32 = 3;
const WORKTREE_RECORDS_TABLE: &str = "worktree_records";
const PROCESS_EXECS_TABLE: &str = "process_execs";

/// v3 `worktree_records` 权威 DDL；迁移与结构校验共用同一份定义。
pub(crate) const WORKTREE_RECORDS_DDL: &str = "
CREATE TABLE worktree_records (
    workspace_id TEXT NOT NULL,
    worktree_id  TEXT NOT NULL,
    process_id   TEXT,
    goal_id      TEXT,
    generation   INTEGER CHECK(generation IS NULL OR generation >= 1),
    branch       TEXT NOT NULL,
    base_oid     TEXT,
    snapshot_oid TEXT,
    state        TEXT NOT NULL CHECK(state IN (
        'prepared','running','snapshot_ready','merging','merged',
        'failed_retained','crash_retained','conflict_retained','cancelled_retained',
        'gc_eligible','tearing_down','removed','unresolved'
    )),
    revision     INTEGER NOT NULL DEFAULT 1 CHECK(revision >= 1),
    retained_at  TEXT,
    expires_at   TEXT,
    reason       TEXT,
    operation_id TEXT,
    last_error   TEXT,
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (workspace_id, worktree_id)
) STRICT";

const WORKTREE_RECORDS_INDEX_DDL: &str = "CREATE INDEX IF NOT EXISTS idx_wt_records_state_exp \
     ON worktree_records(workspace_id, state, expires_at);";

/// v3 `process_execs` 权威 DDL；迁移与结构校验共用同一份定义。
pub(crate) const PROCESS_EXECS_DDL: &str = "
CREATE TABLE process_execs (
    process_id      TEXT NOT NULL,
    generation      INTEGER NOT NULL CHECK(generation >= 1),
    exec_seq        INTEGER NOT NULL CHECK(exec_seq >= 1),
    instance_id     TEXT NOT NULL,
    os_pid          INTEGER CHECK(os_pid IS NULL OR os_pid > 0),
    pid_start_token TEXT,
    state           TEXT NOT NULL CHECK(state IN (
        'launching','active','exited','terminated','unresolved','reconciled'
    )),
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    PRIMARY KEY (process_id, generation, exec_seq),
    CHECK((os_pid IS NULL) = (pid_start_token IS NULL))
) STRICT";

const PROCESS_EXECS_INDEX_DDL: &str =
    "CREATE INDEX IF NOT EXISTS idx_proc_execs_state ON process_execs(state, process_id);";

const PROCESSES_ACTIVE_EXEC_DDL: &str = "ALTER TABLE processes ADD COLUMN active_exec_seq \
    INTEGER CHECK(active_exec_seq IS NULL OR active_exec_seq >= 1);";

fn has_column(conn: &Connection, table: &str, column: &str) -> Result<bool, BoardError> {
    let Some(columns) = crate::migration::table_columns(conn, table)? else {
        return Ok(false);
    };
    Ok(columns.iter().any(|name| name == column))
}

/// v2 -> v3：新增 `worktree_records` / `process_execs` 及 `processes.active_exec_seq` 缓存列。
pub(crate) fn upgrade_to_v3(conn: &Connection) -> Result<(), BoardError> {
    if crate::migration::table_columns(conn, WORKTREE_RECORDS_TABLE)?.is_none() {
        conn.execute_batch(WORKTREE_RECORDS_DDL)
            .map_err(StoreError::from)?;
    }
    conn.execute_batch(WORKTREE_RECORDS_INDEX_DDL)
        .map_err(StoreError::from)?;
    if crate::migration::table_columns(conn, PROCESS_EXECS_TABLE)?.is_none() {
        conn.execute_batch(PROCESS_EXECS_DDL)
            .map_err(StoreError::from)?;
    }
    conn.execute_batch(PROCESS_EXECS_INDEX_DDL)
        .map_err(StoreError::from)?;
    if !has_column(conn, "processes", "active_exec_seq")? {
        conn.execute_batch(PROCESSES_ACTIVE_EXEC_DDL)
            .map_err(StoreError::from)?;
    }
    Ok(())
}

/// 旧版（< v3）只读冷投影缺 v3 表返回 `Ok(false)`；v3 连接缺表必须显式报错。
pub(crate) fn v3_table_available(conn: &Connection, table: &str) -> Result<bool, BoardError> {
    if crate::migration::table_columns(conn, table)?.is_some() {
        return Ok(true);
    }
    let version: i32 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(StoreError::from)?;
    if version >= CURRENT_USER_VERSION {
        Err(BoardError::Validation(format!(
            "missing v3 schema object: {table}"
        )))
    } else {
        Ok(false)
    }
}

pub(crate) fn require_v3_table(conn: &Connection, table: &str) -> Result<(), BoardError> {
    if v3_table_available(conn, table)? {
        Ok(())
    } else {
        Err(BoardError::Validation(format!(
            "table {table} requires schema v3"
        )))
    }
}
