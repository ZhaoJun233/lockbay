use super::migration_validate::{invalid, require_primary_key};
use super::migration_validate_v2::canonical_sql;
use crate::StoreError;
use crate::migration_v3::{PROCESS_EXECS_DDL, WORKTREE_RECORDS_DDL};
use rusqlite::{Connection, OptionalExtension};

const WT_TABLE: &str = "worktree_records";
const PE_TABLE: &str = "process_execs";

type ColumnSpec = (&'static str, &'static str, bool, i64);
type IndexSpec = (&'static str, &'static [&'static str]);

const WT_COLUMNS: &[ColumnSpec] = &[
    ("workspace_id", "TEXT", true, 1),
    ("worktree_id", "TEXT", true, 2),
    ("process_id", "TEXT", false, 0),
    ("goal_id", "TEXT", false, 0),
    ("generation", "INTEGER", false, 0),
    ("branch", "TEXT", true, 0),
    ("base_oid", "TEXT", false, 0),
    ("snapshot_oid", "TEXT", false, 0),
    ("state", "TEXT", true, 0),
    ("revision", "INTEGER", true, 0),
    ("retained_at", "TEXT", false, 0),
    ("expires_at", "TEXT", false, 0),
    ("reason", "TEXT", false, 0),
    ("operation_id", "TEXT", false, 0),
    ("last_error", "TEXT", false, 0),
    ("created_at", "TEXT", true, 0),
    ("updated_at", "TEXT", true, 0),
];

const PE_COLUMNS: &[ColumnSpec] = &[
    ("process_id", "TEXT", true, 1),
    ("generation", "INTEGER", true, 2),
    ("exec_seq", "INTEGER", true, 3),
    ("instance_id", "TEXT", true, 0),
    ("os_pid", "INTEGER", false, 0),
    ("pid_start_token", "TEXT", false, 0),
    ("state", "TEXT", true, 0),
    ("created_at", "TEXT", true, 0),
    ("updated_at", "TEXT", true, 0),
];

const WT_PK: &[&str] = &["workspace_id", "worktree_id"];
const PE_PK: &[&str] = &["process_id", "generation", "exec_seq"];
const WT_INDEXES: &[IndexSpec] = &[(
    "idx_wt_records_state_exp",
    &["workspace_id", "state", "expires_at"],
)];
const PE_INDEXES: &[IndexSpec] = &[("idx_proc_execs_state", &["state", "process_id"])];

struct TableSpec {
    table: &'static str,
    ddl: &'static str,
    columns: &'static [ColumnSpec],
    pk: &'static [&'static str],
    indexes: &'static [IndexSpec],
}

const WT_SPEC: TableSpec = TableSpec {
    table: WT_TABLE,
    ddl: WORKTREE_RECORDS_DDL,
    columns: WT_COLUMNS,
    pk: WT_PK,
    indexes: WT_INDEXES,
};

const PE_SPEC: TableSpec = TableSpec {
    table: PE_TABLE,
    ddl: PROCESS_EXECS_DDL,
    columns: PE_COLUMNS,
    pk: PE_PK,
    indexes: PE_INDEXES,
};

fn require_strict(conn: &Connection, table: &str) -> Result<(), StoreError> {
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT type, strict FROM pragma_table_list(?1) WHERE schema = 'main';",
            [table],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(StoreError::from)?;
    match row {
        Some((kind, 1)) if kind == "table" => Ok(()),
        _ => Err(invalid(format!(
            "unsupported v3 schema for table {table}: expected STRICT table"
        ))),
    }
}

fn validate_columns(
    conn: &Connection,
    table: &str,
    expected: &[ColumnSpec],
) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare("SELECT name, type, \"notnull\", pk FROM pragma_table_info(?1) ORDER BY cid;")
        .map_err(StoreError::from)?;
    let actual = stmt
        .query_map([table], |row| {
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
    let matches = actual.len() == expected.len()
        && actual.iter().zip(expected).all(
            |((name, kind, notnull, pk), (want_name, want_type, want_nn, want_pk))| {
                name.eq_ignore_ascii_case(want_name)
                    && kind.eq_ignore_ascii_case(want_type)
                    && *notnull == i64::from(*want_nn)
                    && *pk == *want_pk
            },
        );
    if !matches {
        return Err(invalid(format!(
            "unsupported v3 schema for table {table}: column definitions drifted"
        )));
    }
    Ok(())
}

fn require_no_foreign_keys(conn: &Connection, table: &str) -> Result<(), StoreError> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_foreign_key_list(?1);",
            [table],
            |row| row.get(0),
        )
        .map_err(StoreError::from)?;
    if count != 0 {
        return Err(invalid(format!(
            "unsupported v3 schema for table {table}: unexpected foreign keys"
        )));
    }
    Ok(())
}

fn validate_indexes(
    conn: &Connection,
    table: &str,
    expected: &[IndexSpec],
) -> Result<(), StoreError> {
    for (index, columns) in expected {
        let meta: Option<(i64, String, i64)> = conn
            .query_row(
                "SELECT \"unique\", origin, partial FROM pragma_index_list(?1) \
                 WHERE lower(name) = lower(?2);",
                [table, *index],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(StoreError::from)?;
        if !matches!(meta, Some((0, ref origin, 0)) if origin == "c") {
            return Err(invalid(format!(
                "unsupported v3 schema for table {table}: index {index} missing or altered"
            )));
        }
        let mut stmt = conn
            .prepare("SELECT name FROM pragma_index_xinfo(?1) WHERE key = 1 ORDER BY seqno;")
            .map_err(StoreError::from)?;
        let actual: Vec<Option<String>> = stmt
            .query_map([*index], |row| row.get(0))
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        let matches = actual.len() == columns.len()
            && actual.iter().zip(columns.iter()).all(|(name, want)| {
                name.as_deref()
                    .is_some_and(|found| found.eq_ignore_ascii_case(want))
            });
        if !matches {
            return Err(invalid(format!(
                "unsupported v3 schema for table {table}: index {index} columns drifted"
            )));
        }
    }
    Ok(())
}

fn require_canonical_ddl(conn: &Connection, table: &str, expected: &str) -> Result<(), StoreError> {
    let sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND lower(name) = lower(?1);",
            [table],
            |row| row.get(0),
        )
        .optional()
        .map_err(StoreError::from)?;
    let Some(sql) = sql else {
        return Err(invalid(format!("missing schema object: {table}")));
    };
    if canonical_sql(&sql)? != canonical_sql(expected)? {
        return Err(invalid(format!(
            "unsupported v3 schema for table {table}: table definition drifted"
        )));
    }
    Ok(())
}

fn validate_table(conn: &Connection, spec: &TableSpec) -> Result<(), StoreError> {
    let table = spec.table;
    require_strict(conn, table)?;
    validate_columns(conn, table, spec.columns)?;
    require_primary_key(conn, table, spec.pk)?;
    require_no_foreign_keys(conn, table)?;
    validate_indexes(conn, table, spec.indexes)?;
    require_canonical_ddl(conn, table, spec.ddl)
}

fn validate_processes_cache(conn: &Connection) -> Result<(), StoreError> {
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT type, \"notnull\" FROM pragma_table_info('processes') \
             WHERE lower(name) = 'active_exec_seq';",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(StoreError::from)?;
    match row {
        Some((kind, 0)) if kind.eq_ignore_ascii_case("INTEGER") => Ok(()),
        _ => Err(invalid(
            "unsupported v3 schema for table processes: active_exec_seq missing or altered",
        )),
    }
}

/// v3 结构强校验：两张新表必须为 STRICT、列/主键/CHECK/索引与权威 DDL 一致。
pub(crate) fn validate_v3(conn: &Connection) -> Result<(), StoreError> {
    validate_table(conn, &WT_SPEC)?;
    validate_table(conn, &PE_SPEC)?;
    validate_processes_cache(conn)
}
