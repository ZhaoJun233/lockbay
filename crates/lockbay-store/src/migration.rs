use crate::{BoardError, StoreError};
use rusqlite::{Connection, ErrorCode, OpenFlags, TransactionBehavior};
use std::{
    collections::HashMap,
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, Weak},
    time::Duration,
};

type Gate = Mutex<()>;
static GATES: LazyLock<Mutex<HashMap<PathBuf, Weak<Gate>>>> = LazyLock::new(Default::default);

pub(crate) fn open(path: &Path, create: bool) -> Result<Connection, BoardError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if create {
        fs::create_dir_all(parent).map_err(StoreError::from)?;
    }
    let key = parent.canonicalize().map_err(StoreError::from)?.join(
        path.file_name()
            .ok_or_else(|| BoardError::Validation("missing database filename".into()))?,
    );
    let gate = {
        let mut gates = GATES
            .lock()
            .map_err(|_| BoardError::Conflict("migration registry poisoned".into()))?;
        gates.retain(|_, g| g.strong_count() > 0);
        let slot = gates.entry(key).or_default();
        slot.upgrade().unwrap_or_else(|| {
            let gate = Arc::new(Gate::default());
            *slot = Arc::downgrade(&gate);
            gate
        })
    };
    let _lock = gate
        .lock()
        .map_err(|_| BoardError::Conflict("migration lock poisoned".into()))?;
    for attempt in 0..4 {
        match initialize(path, create) {
            Err(BoardError::Store(StoreError::Sql(ref e)))
                if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) =>
            {
                std::thread::sleep(Duration::from_millis(20 << attempt))
            }
            result => return result,
        }
    }
    initialize(path, create)
}
fn initialize(path: &Path, create: bool) -> Result<Connection, BoardError> {
    match path.symlink_metadata() {
        Ok(m) if m.is_file() && !m.is_symlink() => (),
        Ok(_) => {
            return Err(BoardError::Validation(
                "unexpected blackboard file type".into(),
            ));
        }
        Err(e) if create && e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(StoreError::from(e).into()),
    }
    let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW;
    if create {
        flags |= OpenFlags::SQLITE_OPEN_CREATE;
    }
    let mut db = Connection::open_with_flags(path, flags).map_err(StoreError::from)?;
    db.execute_batch("PRAGMA busy_timeout=500; PRAGMA trusted_schema=OFF; PRAGMA foreign_keys=ON;")
        .map_err(StoreError::from)?;
    let version = version_of(&db)?;
    // 切换 WAL 会改写旧库文件头，先用一致快照拒绝不支持的结构；写锁内仍须复核。
    if version <= 1 {
        let snapshot = db.transaction().map_err(StoreError::from)?;
        check_reader(&snapshot)?;
        snapshot.commit().map_err(StoreError::from)?;
    }
    let mode: String = db
        .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
        .map_err(StoreError::from)?;
    if mode != "wal" {
        return Err(BoardError::Conflict(format!("expected WAL, got {mode}")));
    }
    db.execute_batch("PRAGMA synchronous=NORMAL")
        .map_err(StoreError::from)?;
    match version {
        0..=3 => {
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(StoreError::from)?;
            let locked_version = version_of(&tx)?;
            if locked_version <= 1 {
                crate::migration_validate_legacy::validate_legacy(&tx, locked_version == 0)?;
            }
            if locked_version == 0 {
                tx.execute_batch(SCHEMA_SQL).map_err(StoreError::from)?;
                ensure_columns(&tx)?;
                tx.execute_batch(crate::usage::SCHEMA)
                    .map_err(StoreError::from)?;
                crate::goals::init_all(&tx)?;
                tx.pragma_update(None, "user_version", 1)
                    .map_err(StoreError::from)?;
            }
            if version_of(&tx)? == 1 {
                crate::migration_v2::upgrade_to_v2(&tx)?;
                tx.pragma_update(None, "user_version", 2)
                    .map_err(StoreError::from)?;
            }
            if version_of(&tx)? == 2 {
                crate::migration_v3::upgrade_to_v3(&tx)?;
                tx.pragma_update(None, "user_version", 3)
                    .map_err(StoreError::from)?;
            }
            if version_of(&tx)? == 3 {
                crate::migration_v4::upgrade_to_v4(&tx)?;
                tx.pragma_update(None, "user_version", 4)
                    .map_err(StoreError::from)?;
            }
            validate(&tx)?;
            tx.commit().map_err(StoreError::from)?;
        }
        _ => validate(&db)?,
    }
    db.busy_timeout(Duration::from_secs(5))
        .map_err(StoreError::from)?;
    Ok(db)
}
pub(crate) fn table_exists(db: &Connection, table: &str) -> Result<bool, StoreError> {
    crate::migration_validate::table_exists(db, table)
}
pub(crate) fn table_columns(
    db: &Connection,
    table: &str,
) -> Result<Option<Vec<String>>, StoreError> {
    crate::migration_validate::table_columns(db, table)
}
pub(crate) fn version_of(db: &Connection) -> Result<i32, StoreError> {
    let v: i32 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if !(0..=crate::migration_v4::CURRENT_USER_VERSION).contains(&v) {
        return Err(io::Error::other(format!("unsupported blackboard user_version {v}")).into());
    }
    Ok(v)
}
pub(crate) fn check_reader(db: &Connection) -> Result<(), StoreError> {
    match version_of(db)? {
        4 => validate(db),
        3 => validate_v3_reader(db),
        2 => validate_v2_reader(db),
        version => crate::migration_validate_legacy::validate_legacy(db, version == 0),
    }
}
fn validate_common(db: &Connection) -> Result<(), StoreError> {
    db.prepare("SELECT task_id,title,prompt,design_assets,verify_cmd,depends_on,status,assigned_agent_id,worktree_id,worktree_path,base_commit,snapshot_commit,attempt_count,execution_ns,verification_ns,summary_result,created_at,updated_at FROM tasks LIMIT 0")?;
    db.prepare("SELECT task,tokens,currency,minor FROM meter_limits LIMIT 0")?;
    db.prepare("SELECT request_id,task,attempt,tokens,currency,minor FROM meter_requests LIMIT 0")?;
    db.prepare("SELECT goal_id,workspace_id,title,prompt,state,permission_mode,isolation_mode,generation,model_name,reasoning_effort,reference_dirs_json,usage_limits_json,created_at,updated_at FROM goals LIMIT 0")?;
    db.prepare("SELECT handoff_id,goal_id,from_generation,to_generation,reason,snapshot_json,created_at FROM goal_handoffs LIMIT 0")?;
    db.prepare("SELECT goal_id,process_id,source_goal_id,provider_session_id,failure_reason,confirmed_seq,idempotency_key,resumable,max_turns,context_threshold_pct,max_exec_ms,created_at,updated_at FROM agent_session_meta LIMIT 0")?;
    db.prepare("SELECT process_id,goal_id,parent_id,kind,state,isolation_mode,context_mode,cap_mask,depth,generation,preset_id,model_name,reasoning_effort,worktree_path,snapshot_commit,exit_summary,created_at,updated_at FROM processes LIMIT 0")?;
    db.prepare("SELECT verdict_id,goal_id,reviewer_process_id,target_process_id,status,summary,findings_json,snapshot_commit,created_at FROM process_verdicts LIMIT 0")?;
    db.prepare("SELECT ask_id,goal_id,from_process_id,to_process_id,question,answer,escalated_to_user,status,created_at,answered_at FROM process_asks LIMIT 0")?;
    db.prepare("SELECT goal_id,seq,process_id,kind,payload_json,created_at FROM process_transcript_events LIMIT 0")?;
    db.prepare("SELECT goal_id,tokens,currency,minor FROM goal_meter_limits LIMIT 0")?;
    db.prepare("SELECT request_id,goal_id,process_id,tokens,currency,minor,tokens_precision,cost_precision,settled FROM process_meter_requests LIMIT 0")?;
    crate::migration_validate::validate_structure(db)?;
    Ok(())
}
fn validate(db: &Connection) -> Result<(), StoreError> {
    validate_common(db)?;
    crate::migration_validate::validate_columns(db, true)?;
    crate::migration_validate_v2::validate_v2(db)?;
    crate::migration_validate_v3::validate_v3(db)?;
    crate::migration_validate_v4::validate_v4(db)?;
    Ok(())
}
fn validate_v3_reader(db: &Connection) -> Result<(), StoreError> {
    validate_common(db)?;
    crate::migration_validate::validate_columns(db, true)?;
    crate::migration_validate_v2::validate_v2(db)?;
    crate::migration_validate_v3::validate_v3(db)?;
    Ok(())
}
fn validate_v2_reader(db: &Connection) -> Result<(), StoreError> {
    validate_common(db)?;
    crate::migration_validate::validate_columns(db, false)?;
    crate::migration_validate_v2::validate_v2(db)?;
    Ok(())
}
const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    prompt TEXT NOT NULL,
    design_assets TEXT,
    verify_cmd TEXT,
    depends_on TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'PENDING',
    assigned_agent_id TEXT,
    worktree_id TEXT,
    worktree_path TEXT,
    base_commit TEXT,
    snapshot_commit TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    execution_ns INTEGER NOT NULL DEFAULT 0,
    verification_ns INTEGER NOT NULL DEFAULT 0,
    summary_result TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);";

fn ensure_columns(conn: &Connection) -> Result<(), StoreError> {
    let columns = table_columns(conn, "tasks")?
        .ok_or_else(|| crate::migration_validate::invalid("missing schema object: tasks"))?;
    for (column, definition) in [
        ("snapshot_commit", "TEXT"),
        ("design_assets", "TEXT"),
        ("execution_ns", "INTEGER NOT NULL DEFAULT 0"),
        ("verification_ns", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        if !columns.iter().any(|name| name == column) {
            conn.execute(
                &format!("ALTER TABLE tasks ADD COLUMN {column} {definition}"),
                [],
            )?;
        }
    }
    Ok(())
}
