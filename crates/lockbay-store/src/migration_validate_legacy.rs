use super::migration_validate::{
    COLUMN_SPECS, REQUIRED_TABLES, REQUIRED_UNIQUE, TASKS_LEGACY_OPTIONAL, invalid,
    require_primary_key, require_unique, table_columns,
};
use crate::{
    StoreError,
    migration_v2::{METER_TABLE, check_rebuild_dependencies},
    migration_validate_v2::canonical_sql,
};
use rusqlite::Connection;

const V1_PROCESS_METER: &str = "request_id,goal_id,process_id,tokens,currency,minor";
const V1_TABLE_DEF: &str = "
CREATE TABLE process_meter_requests (
    request_id TEXT PRIMARY KEY,
    goal_id TEXT NOT NULL REFERENCES goals(goal_id) ON DELETE CASCADE,
    process_id TEXT NOT NULL REFERENCES processes(process_id) ON DELETE CASCADE,
    tokens INTEGER CHECK(tokens >= 0),
    currency TEXT,
    minor INTEGER CHECK(minor >= 0),
    CHECK((currency IS NULL) = (minor IS NULL))
) STRICT";

fn validate_meter(conn: &Connection, actual: &[String]) -> Result<(), StoreError> {
    if actual.iter().any(|column| column == "tokens_precision") {
        return crate::migration_validate_v2::validate_v2(conn);
    }
    check_columns(actual, METER_TABLE, V1_PROCESS_METER, false)?;
    require_pk(conn, METER_TABLE)?;
    let ddl: String = conn.query_row(
        "SELECT sql FROM main.sqlite_schema WHERE type='table' AND name=?1 COLLATE NOCASE",
        [METER_TABLE],
        |row| row.get(0),
    )?;
    if canonical_sql(&ddl)? != canonical_sql(V1_TABLE_DEF)? {
        return Err(invalid(format!(
            "unsupported legacy schema for table {METER_TABLE}: table definition drifted"
        )));
    }
    check_rebuild_dependencies(conn)
}

fn check_columns(
    actual: &[String],
    table: &str,
    spec: &str,
    legacy_tasks: bool,
) -> Result<(), StoreError> {
    let expected: Vec<&str> = spec.split(',').collect();
    let required: Vec<&str> = if legacy_tasks && table == "tasks" {
        expected
            .iter()
            .copied()
            .filter(|col| !TASKS_LEGACY_OPTIONAL.contains(col))
            .collect()
    } else {
        expected.clone()
    };
    let actual: Vec<&str> = actual
        .iter()
        .map(String::as_str)
        .filter(|col| table != "processes" || *col != "active_exec_seq")
        .collect();
    let missing = required.iter().any(|col| !actual.contains(col));
    let unexpected = actual.iter().any(|col| !expected.contains(col));
    if missing || unexpected {
        return Err(invalid(format!(
            "unsupported legacy schema for table {table}"
        )));
    }
    Ok(())
}

fn require_pk(conn: &Connection, table: &str) -> Result<(), StoreError> {
    let pk = REQUIRED_TABLES
        .iter()
        .find(|(name, _)| *name == table)
        .map_or(&[][..], |(_, pk)| *pk);
    require_primary_key(conn, table, pk)
}

/// 冷读和写迁移共用历史结构校验。仅 v0 允许缺表和已知的 tasks 缺列。
pub(crate) fn validate_legacy(conn: &Connection, v0: bool) -> Result<(), StoreError> {
    for (table, spec) in COLUMN_SPECS {
        let Some(actual) = table_columns(conn, table)? else {
            if v0 {
                continue;
            }
            return Err(invalid(format!("missing schema object: {table}")));
        };
        if *table == METER_TABLE {
            validate_meter(conn, &actual)?;
        } else {
            check_columns(&actual, table, spec, v0)?;
            require_pk(conn, table)?;
        }
        for (name, unique) in REQUIRED_UNIQUE {
            if name == table {
                require_unique(conn, table, unique)?;
            }
        }
    }
    Ok(())
}
