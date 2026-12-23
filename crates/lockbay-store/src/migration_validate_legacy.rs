use super::migration_validate::{
    COLUMN_SPECS, REQUIRED_TABLES, REQUIRED_UNIQUE, TASKS_LEGACY_OPTIONAL, invalid,
    require_primary_key, require_unique, table_columns,
};
use crate::StoreError;
use rusqlite::Connection;

const V1_PROCESS_METER: &str = "request_id,goal_id,process_id,tokens,currency,minor";

fn meter_spec<'a>(actual: &[String], v2_spec: &'a str) -> &'a str {
    if actual.iter().any(|column| column == "tokens_precision") {
        v2_spec
    } else {
        V1_PROCESS_METER
    }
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

/// v0 只读校验：缺失表按空集合放行，已存在表必须是当前列结构或受支持的旧结构。
pub(crate) fn validate_legacy_reader(conn: &Connection) -> Result<(), StoreError> {
    for (table, spec) in COLUMN_SPECS {
        let Some(actual) = table_columns(conn, table)? else {
            continue;
        };
        let resolved = if *table == "process_meter_requests" {
            meter_spec(&actual, spec)
        } else {
            spec
        };
        check_columns(&actual, table, resolved, true)?;
        require_pk(conn, table)?;
    }
    Ok(())
}

/// v1 只读校验：必填表齐全、列结构与主键/唯一约束合格，不触发升级。
pub(crate) fn validate_v1_reader(conn: &Connection) -> Result<(), StoreError> {
    for (table, spec) in COLUMN_SPECS {
        let actual = table_columns(conn, table)?
            .ok_or_else(|| invalid(format!("missing schema object: {table}")))?;
        let resolved = if *table == "process_meter_requests" {
            meter_spec(&actual, spec)
        } else {
            spec
        };
        check_columns(&actual, table, resolved, false)?;
        require_pk(conn, table)?;
    }
    for (table, unique) in REQUIRED_UNIQUE {
        require_unique(conn, table, unique)?;
    }
    Ok(())
}
