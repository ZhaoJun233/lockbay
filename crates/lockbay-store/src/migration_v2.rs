use crate::{BoardError, StoreError};
use rusqlite::Connection;

pub(crate) const CURRENT_USER_VERSION: i32 = 2;

/// v2 `process_meter_requests` 权威 DDL；迁移与结构校验共用同一份定义。
pub(crate) const V2_TABLE_DEF: &str = "
CREATE TABLE process_meter_requests (
    request_id TEXT PRIMARY KEY,
    goal_id TEXT NOT NULL REFERENCES goals(goal_id) ON DELETE CASCADE,
    process_id TEXT NOT NULL REFERENCES processes(process_id) ON DELETE CASCADE,
    tokens INTEGER CHECK(tokens >= 0),
    currency TEXT,
    minor INTEGER CHECK(minor >= 0),
    tokens_precision TEXT NOT NULL DEFAULT 'missing'
        CHECK(tokens_precision IN ('exact','estimated','missing')),
    cost_precision TEXT NOT NULL DEFAULT 'missing'
        CHECK(cost_precision IN ('exact','estimated','missing')),
    settled INTEGER NOT NULL DEFAULT 1 CHECK(settled IN (0, 1)),
    CHECK((tokens_precision = 'missing') = (tokens IS NULL)),
    CHECK((cost_precision = 'missing') = (currency IS NULL AND minor IS NULL)),
    CHECK((currency IS NULL) = (minor IS NULL))
) STRICT";

const V2_INDEXES_SQL: &str = "
CREATE INDEX IF NOT EXISTS idx_proc_meter_goal ON process_meter_requests(goal_id);
CREATE INDEX IF NOT EXISTS idx_proc_meter_proc ON process_meter_requests(process_id);";

const TEMP_TABLE_PREFIX: &str = "__lockbay_mig_v2_pmr_";
const TEMP_TABLE_ATTEMPTS: usize = 64;

fn temp_table_name(conn: &Connection) -> Result<String, BoardError> {
    for attempt in 0..TEMP_TABLE_ATTEMPTS {
        let name = format!("{TEMP_TABLE_PREFIX}{attempt}");
        let exists: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name = ?1;",
                [&name],
                |row| row.get(0),
            )
            .map_err(StoreError::from)?;
        if exists == 0 {
            return Ok(name);
        }
    }
    Err(BoardError::Conflict(
        "no free migration temporary table name".into(),
    ))
}

fn upgrade_sql(temp: &str) -> String {
    format!(
        "ALTER TABLE process_meter_requests RENAME TO {temp};
{V2_TABLE_DEF};
INSERT INTO process_meter_requests(
    request_id,goal_id,process_id,tokens,currency,minor,
    tokens_precision,cost_precision,settled
)
SELECT request_id,goal_id,process_id,tokens,currency,minor,
    CASE WHEN tokens IS NOT NULL THEN 'exact' ELSE 'missing' END,
    CASE WHEN currency IS NOT NULL AND minor IS NOT NULL THEN 'exact' ELSE 'missing' END,
    CASE WHEN tokens IS NULL AND currency IS NULL AND minor IS NULL THEN 0 ELSE 1 END
FROM {temp};
DROP TABLE {temp};
{V2_INDEXES_SQL}"
    )
}

/// v1 -> v2：重建 process_meter_requests 以附加双维度精度与 settled 强约束并回填历史行。
pub(crate) fn upgrade_to_v2(conn: &Connection) -> Result<(), BoardError> {
    let Some(columns) = crate::migration::table_columns(conn, "process_meter_requests")? else {
        conn.execute_batch(V2_TABLE_DEF).map_err(StoreError::from)?;
        conn.execute_batch(V2_INDEXES_SQL)
            .map_err(StoreError::from)?;
        return Ok(());
    };
    if columns.iter().any(|column| column == "tokens_precision") {
        conn.execute_batch(V2_INDEXES_SQL)
            .map_err(StoreError::from)?;
        return Ok(());
    }
    let temp = temp_table_name(conn)?;
    conn.execute_batch(&upgrade_sql(&temp))
        .map_err(StoreError::from)?;
    Ok(())
}
