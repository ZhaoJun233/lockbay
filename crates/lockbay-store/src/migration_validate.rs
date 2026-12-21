use crate::StoreError;
use rusqlite::Connection;
use std::io;

const REQUIRED_TABLES: &[(&str, &[&str])] = &[
    ("tasks", &["task_id"]),
    ("meter_limits", &["task"]),
    ("meter_requests", &["request_id"]),
    ("goals", &["goal_id"]),
    ("goal_handoffs", &["handoff_id"]),
    ("agent_session_meta", &["goal_id"]),
    ("processes", &["process_id"]),
    ("process_verdicts", &["verdict_id"]),
    ("process_asks", &["ask_id"]),
    ("process_transcript_events", &["goal_id", "seq"]),
    ("goal_meter_limits", &["goal_id"]),
    ("process_meter_requests", &["request_id"]),
];

const REQUIRED_UNIQUE: &[(&str, &[&str])] = &[
    ("agent_session_meta", &["idempotency_key"]),
    (
        "goal_handoffs",
        &["goal_id", "from_generation", "to_generation"],
    ),
];

/// 每张必填表的当前完整列集合；v0 只读时 tasks 允许缺少已知历史升级列。
const COLUMN_SPECS: &[(&str, &str)] = &[
    (
        "tasks",
        "task_id,title,prompt,design_assets,verify_cmd,depends_on,status,\
assigned_agent_id,worktree_id,worktree_path,base_commit,snapshot_commit,attempt_count,\
execution_ns,verification_ns,summary_result,created_at,updated_at",
    ),
    ("meter_limits", "task,tokens,currency,minor"),
    (
        "meter_requests",
        "request_id,task,attempt,tokens,currency,minor",
    ),
    (
        "goals",
        "goal_id,workspace_id,title,prompt,state,permission_mode,isolation_mode,\
generation,model_name,reasoning_effort,reference_dirs_json,usage_limits_json,\
created_at,updated_at",
    ),
    (
        "goal_handoffs",
        "handoff_id,goal_id,from_generation,to_generation,reason,snapshot_json,created_at",
    ),
    (
        "agent_session_meta",
        "goal_id,process_id,source_goal_id,provider_session_id,failure_reason,confirmed_seq,\
idempotency_key,resumable,max_turns,context_threshold_pct,max_exec_ms,created_at,updated_at",
    ),
    (
        "processes",
        "process_id,goal_id,parent_id,kind,state,isolation_mode,context_mode,cap_mask,depth,\
generation,preset_id,model_name,reasoning_effort,worktree_path,snapshot_commit,exit_summary,\
created_at,updated_at",
    ),
    (
        "process_verdicts",
        "verdict_id,goal_id,reviewer_process_id,target_process_id,status,summary,\
findings_json,snapshot_commit,created_at",
    ),
    (
        "process_asks",
        "ask_id,goal_id,from_process_id,to_process_id,question,answer,escalated_to_user,\
status,created_at,answered_at",
    ),
    (
        "process_transcript_events",
        "goal_id,seq,process_id,kind,payload_json,created_at",
    ),
    ("goal_meter_limits", "goal_id,tokens,currency,minor"),
    (
        "process_meter_requests",
        "request_id,goal_id,process_id,tokens,currency,minor",
    ),
];
const TASKS_LEGACY_OPTIONAL: &[&str] = &[
    "design_assets",
    "snapshot_commit",
    "execution_ns",
    "verification_ns",
];

fn invalid(message: impl Into<String>) -> StoreError {
    io::Error::other(message.into()).into()
}

/// 区分同名对象缺失（None）、真实表与异常 VIEW/歧义对象（错误）。
pub(crate) fn table_columns(
    conn: &Connection,
    table: &str,
) -> Result<Option<Vec<String>>, StoreError> {
    let mut stmt = conn
        .prepare("SELECT type FROM sqlite_schema WHERE name = ?1;")
        .map_err(StoreError::from)?;
    let kinds = stmt
        .query_map([table], |row| row.get::<_, String>(0))
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    match kinds.as_slice() {
        [] => Ok(None),
        [kind] if kind == "table" => {
            let mut stmt = conn
                .prepare("SELECT name FROM pragma_table_info(?1);")
                .map_err(StoreError::from)?;
            let cols = stmt
                .query_map([table], |row| row.get::<_, String>(0))
                .map_err(StoreError::from)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(StoreError::from)?;
            Ok(Some(cols))
        }
        [kind] => Err(invalid(format!(
            "schema object {table} is {kind}, expected table"
        ))),
        _ => Err(invalid(format!("ambiguous schema object: {table}"))),
    }
}

fn require_table(conn: &Connection, table: &str) -> Result<(), StoreError> {
    match table_columns(conn, table)? {
        Some(_) => Ok(()),
        None => Err(invalid(format!("missing schema object: {table}"))),
    }
}

fn primary_key_columns(conn: &Connection, table: &str) -> Result<Vec<String>, StoreError> {
    let mut stmt = conn
        .prepare("SELECT name FROM pragma_table_info(?1) WHERE pk > 0 ORDER BY pk;")
        .map_err(StoreError::from)?;
    let cols = stmt
        .query_map([table], |row| row.get::<_, String>(0))
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    Ok(cols)
}

fn unique_key_columns(conn: &Connection, index: &str) -> Result<Option<Vec<String>>, StoreError> {
    let mut stmt = conn
        .prepare("SELECT name FROM pragma_index_xinfo(?1) WHERE key = 1 ORDER BY seqno;")
        .map_err(StoreError::from)?;
    let cols = stmt
        .query_map([index], |row| row.get::<_, Option<String>>(0))
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    if cols.iter().any(Option::is_none) {
        return Ok(None);
    }
    Ok(Some(cols.into_iter().flatten().collect()))
}

fn require_unique(conn: &Connection, table: &str, expected: &[&str]) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare("SELECT name FROM pragma_index_list(?1) WHERE \"unique\" = 1 AND partial = 0;")
        .map_err(StoreError::from)?;
    let indexes = stmt
        .query_map([table], |row| row.get::<_, String>(0))
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    let mut wanted: Vec<String> = expected.iter().map(|name| (*name).to_owned()).collect();
    wanted.sort();
    for index in indexes {
        let Some(mut cols) = unique_key_columns(conn, &index)? else {
            continue;
        };
        cols.sort();
        if cols == wanted {
            return Ok(());
        }
    }
    Err(invalid(format!(
        "missing unique constraint on {table}({})",
        expected.join(",")
    )))
}

pub(crate) fn table_exists(conn: &Connection, table: &str) -> Result<bool, StoreError> {
    Ok(table_columns(conn, table)?.is_some())
}

fn require_primary_key(conn: &Connection, table: &str, pk: &[&str]) -> Result<(), StoreError> {
    let actual = primary_key_columns(conn, table)?;
    let wanted: Vec<String> = pk.iter().map(|name| (*name).to_owned()).collect();
    if actual != wanted {
        return Err(invalid(format!(
            "missing primary key on {table}({})",
            pk.join(",")
        )));
    }
    Ok(())
}

pub(crate) fn validate_structure(conn: &Connection) -> Result<(), StoreError> {
    for (table, pk) in REQUIRED_TABLES {
        require_table(conn, table)?;
        require_primary_key(conn, table, pk)?;
    }
    for (table, unique) in REQUIRED_UNIQUE {
        require_unique(conn, table, unique)?;
    }
    Ok(())
}

/// v0 只读校验：缺失表按空集合放行，已存在表必须是当前列结构或受支持的旧结构。
pub(crate) fn validate_legacy_reader(conn: &Connection) -> Result<(), StoreError> {
    for (table, spec) in COLUMN_SPECS {
        let Some(actual) = table_columns(conn, table)? else {
            continue;
        };
        let expected: Vec<&str> = spec.split(',').collect();
        let required: Vec<&str> = if *table == "tasks" {
            expected
                .iter()
                .copied()
                .filter(|col| !TASKS_LEGACY_OPTIONAL.contains(col))
                .collect()
        } else {
            expected.clone()
        };
        let missing = required
            .iter()
            .any(|col| !actual.iter().any(|name| name.as_str() == *col));
        let unexpected = actual.iter().any(|col| !expected.contains(&col.as_str()));
        if missing || unexpected {
            return Err(invalid(format!(
                "unsupported legacy schema for table {table}"
            )));
        }
        let pk = REQUIRED_TABLES
            .iter()
            .find(|(name, _)| name == table)
            .map_or(&[][..], |(_, pk)| *pk);
        require_primary_key(conn, table, pk)?;
    }
    Ok(())
}
