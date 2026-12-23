use crate::{BoardError, StoreError};
use rusqlite::Connection;

pub(crate) const CURRENT_USER_VERSION: i32 = 4;
const EVENT_HEADS_TABLE: &str = "workspace_event_heads";
const EVENTS_TABLE: &str = "workspace_events";

/// v4 `workspace_event_heads` 权威 DDL；迁移与结构校验共用同一份定义。
pub(crate) const WORKSPACE_EVENT_HEADS_DDL: &str = "
CREATE TABLE workspace_event_heads (
    workspace_id   TEXT PRIMARY KEY,
    epoch          TEXT NOT NULL,
    high_seq       INTEGER NOT NULL DEFAULT 0 CHECK(high_seq >= 0),
    pruned_through INTEGER NOT NULL DEFAULT 0 CHECK(pruned_through >= 0 AND pruned_through <= high_seq)
) STRICT";

/// v4 `workspace_events` 权威 DDL；迁移与结构校验共用同一份定义。
pub(crate) const WORKSPACE_EVENTS_DDL: &str = "
CREATE TABLE workspace_events (
    workspace_id    TEXT NOT NULL,
    seq             INTEGER NOT NULL CHECK(seq >= 1),
    kind            TEXT NOT NULL CHECK(kind IN (
        'goal_updated','process_updated','process_reaped','process_ask_required','review_completed'
    )),
    payload_version INTEGER NOT NULL DEFAULT 1 CHECK(payload_version >= 1),
    payload_json    TEXT NOT NULL,
    created_at_ms   INTEGER NOT NULL CHECK(created_at_ms >= 0),
    PRIMARY KEY(workspace_id, seq)
) STRICT, WITHOUT ROWID";

/// v3 -> v4：新增事件头表与不可变事件表。
pub(crate) fn upgrade_to_v4(conn: &Connection) -> Result<(), BoardError> {
    if crate::migration::table_columns(conn, EVENT_HEADS_TABLE)?.is_none() {
        conn.execute_batch(WORKSPACE_EVENT_HEADS_DDL)
            .map_err(StoreError::from)?;
    }
    if crate::migration::table_columns(conn, EVENTS_TABLE)?.is_none() {
        conn.execute_batch(WORKSPACE_EVENTS_DDL)
            .map_err(StoreError::from)?;
    }
    Ok(())
}

/// 旧版（< v4）只读冷投影缺 v4 表返回 `Ok(false)`；v4 连接缺表必须显式报错。
pub(crate) fn v4_table_available(conn: &Connection, table: &str) -> Result<bool, BoardError> {
    if crate::migration::table_columns(conn, table)?.is_some() {
        return Ok(true);
    }
    let version: i32 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(StoreError::from)?;
    if version >= CURRENT_USER_VERSION {
        Err(BoardError::Validation(format!(
            "missing v4 schema object: {table}"
        )))
    } else {
        Ok(false)
    }
}

pub(crate) fn require_v4_table(conn: &Connection, table: &str) -> Result<(), BoardError> {
    if v4_table_available(conn, table)? {
        Ok(())
    } else {
        Err(BoardError::Validation(format!(
            "table {table} requires schema v4"
        )))
    }
}
