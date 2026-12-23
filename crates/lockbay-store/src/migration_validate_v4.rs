use super::migration_validate::invalid;
use super::migration_validate_v2::canonical_sql;
use crate::StoreError;
use crate::migration_v4::{WORKSPACE_EVENT_HEADS_DDL, WORKSPACE_EVENTS_DDL};
use rusqlite::{Connection, OptionalExtension};

const HEADS_TABLE: &str = "workspace_event_heads";
const EVENTS_TABLE: &str = "workspace_events";

type ColumnSpec = (&'static str, &'static str, bool, i64);

const HEADS_COLUMNS: &[ColumnSpec] = &[
    ("workspace_id", "TEXT", true, 1),
    ("epoch", "TEXT", true, 0),
    ("high_seq", "INTEGER", true, 0),
    ("pruned_through", "INTEGER", true, 0),
];

const EVENTS_COLUMNS: &[ColumnSpec] = &[
    ("workspace_id", "TEXT", true, 1),
    ("seq", "INTEGER", true, 2),
    ("kind", "TEXT", true, 0),
    ("payload_version", "INTEGER", true, 0),
    ("payload_json", "TEXT", true, 0),
    ("created_at_ms", "INTEGER", true, 0),
];

const HEADS_PK: &[&str] = &["workspace_id"];
const EVENTS_PK: &[&str] = &["workspace_id", "seq"];

struct TableSpec {
    table: &'static str,
    ddl: &'static str,
    columns: &'static [ColumnSpec],
    pk: &'static [&'static str],
    without_rowid: bool,
}

const HEADS_SPEC: TableSpec = TableSpec {
    table: HEADS_TABLE,
    ddl: WORKSPACE_EVENT_HEADS_DDL,
    columns: HEADS_COLUMNS,
    pk: HEADS_PK,
    without_rowid: false,
};

const EVENTS_SPEC: TableSpec = TableSpec {
    table: EVENTS_TABLE,
    ddl: WORKSPACE_EVENTS_DDL,
    columns: EVENTS_COLUMNS,
    pk: EVENTS_PK,
    without_rowid: true,
};

fn require_table_flags(conn: &Connection, spec: &TableSpec) -> Result<(), StoreError> {
    let row: Option<(String, i64, i64)> = conn
        .query_row(
            "SELECT type, wr, strict FROM pragma_table_list(?1) WHERE schema = 'main';",
            [spec.table],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(StoreError::from)?;
    match row {
        Some((kind, wr, strict))
            if kind == "table" && strict == 1 && (wr == 1) == spec.without_rowid =>
        {
            Ok(())
        }
        _ => Err(invalid(format!(
            "unsupported v4 schema for table {}: expected STRICT table with required rowid mode",
            spec.table
        ))),
    }
}

fn validate_columns(conn: &Connection, spec: &TableSpec) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare("SELECT name, type, \"notnull\", pk FROM pragma_table_info(?1) ORDER BY cid;")
        .map_err(StoreError::from)?;
    let actual = stmt
        .query_map([spec.table], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    let matches = actual.len() == spec.columns.len()
        && actual.iter().zip(spec.columns).all(
            |((name, kind, notnull, pk), (want_name, want_type, want_nn, want_pk))| {
                name.eq_ignore_ascii_case(want_name)
                    && kind.eq_ignore_ascii_case(want_type)
                    && *notnull == i64::from(*want_nn)
                    && *pk == *want_pk
            },
        );
    if !matches {
        return Err(invalid(format!(
            "unsupported v4 schema for table {}: column definitions drifted",
            spec.table
        )));
    }
    Ok(())
}

fn require_primary_key(conn: &Connection, spec: &TableSpec) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare("SELECT name FROM pragma_table_info(?1) WHERE pk > 0 ORDER BY pk;")
        .map_err(StoreError::from)?;
    let actual: Vec<String> = stmt
        .query_map([spec.table], |row| row.get(0))
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    let matches = actual.len() == spec.pk.len()
        && actual
            .iter()
            .zip(spec.pk)
            .all(|(name, want)| name.eq_ignore_ascii_case(want));
    if !matches {
        return Err(invalid(format!(
            "unsupported v4 schema for table {}: primary key drifted",
            spec.table
        )));
    }
    Ok(())
}

fn require_no_foreign_keys(conn: &Connection, spec: &TableSpec) -> Result<(), StoreError> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_foreign_key_list(?1);",
            [spec.table],
            |row| row.get(0),
        )
        .map_err(StoreError::from)?;
    if count != 0 {
        return Err(invalid(format!(
            "unsupported v4 schema for table {}: unexpected foreign keys",
            spec.table
        )));
    }
    Ok(())
}

fn require_canonical_ddl(conn: &Connection, spec: &TableSpec) -> Result<(), StoreError> {
    let sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND lower(name) = lower(?1);",
            [spec.table],
            |row| row.get(0),
        )
        .optional()
        .map_err(StoreError::from)?;
    let Some(sql) = sql else {
        return Err(invalid(format!("missing schema object: {}", spec.table)));
    };
    if canonical_sql(&sql)? != canonical_sql(spec.ddl)? {
        return Err(invalid(format!(
            "unsupported v4 schema for table {}: table definition drifted",
            spec.table
        )));
    }
    Ok(())
}

fn validate_table(conn: &Connection, spec: &TableSpec) -> Result<(), StoreError> {
    require_table_flags(conn, spec)?;
    validate_columns(conn, spec)?;
    require_primary_key(conn, spec)?;
    require_no_foreign_keys(conn, spec)?;
    require_canonical_ddl(conn, spec)
}

/// v4 结构强校验：事件头/事件表必须为 STRICT、事件表 WITHOUT ROWID，DDL/CHECK/主键完全一致。
pub(crate) fn validate_v4(conn: &Connection) -> Result<(), StoreError> {
    validate_table(conn, &HEADS_SPEC)?;
    validate_table(conn, &EVENTS_SPEC)
}
