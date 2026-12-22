use crate::{Blackboard, StoreError};
use rusqlite::{Connection, ErrorCode, OpenFlags};
use std::{
    collections::HashSet,
    ffi::{OsStr, OsString},
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    time::Duration,
};

const SNAPSHOT_ATTEMPTS: u32 = 8;

fn sidecar(name: &OsStr, suffix: &str) -> OsString {
    let mut out = name.to_os_string();
    out.push(suffix);
    out
}

fn database_name(path: &Path) -> Result<&OsStr, StoreError> {
    path.file_name().ok_or_else(|| {
        StoreError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "missing database filename",
        ))
    })
}

fn database_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn sidecar_path(path: &Path, suffix: &str) -> Result<PathBuf, StoreError> {
    Ok(database_dir(path).join(sidecar(database_name(path)?, suffix)))
}

fn is_regular_file(path: &Path) -> bool {
    path.symlink_metadata()
        .is_ok_and(|meta| meta.is_file() && !meta.is_symlink())
}

fn sidecar_presence(path: &Path) -> Result<(bool, bool), StoreError> {
    Ok((
        is_regular_file(&sidecar_path(path, "-wal")?),
        is_regular_file(&sidecar_path(path, "-shm")?),
    ))
}

fn validate_source(path: &Path) -> Result<(), StoreError> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.is_symlink() {
        return Err(StoreError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unexpected blackboard file type",
        )));
    }
    Ok(())
}

fn copy_file(source: &Path, target: &Path) -> Result<(), StoreError> {
    let mut input = File::open(source)?;
    let mut output = File::create(target)?;
    io::copy(&mut input, &mut output)?;
    Ok(())
}

/// 只复制分支判定时已观察到的旁文件，避免把并发新建且被锁定的旁文件拖入副本。
fn isolated_copy(
    path: &Path,
    include_wal: bool,
    include_shm: bool,
) -> Result<(tempfile::TempDir, PathBuf), StoreError> {
    validate_source(path)?;
    let name = database_name(path)?;
    let parent = database_dir(path);
    let dir = tempfile::TempDir::new()?;
    let copy = dir.path().join(name);
    copy_file(path, &copy)?;
    for (include, suffix) in [(include_wal, "-wal"), (include_shm, "-shm")] {
        if !include {
            continue;
        }
        let side = sidecar(name, suffix);
        copy_file(&parent.join(&side), &dir.path().join(&side))?;
    }
    Ok((dir, copy))
}

fn read_only_connection(path: &Path) -> Result<Connection, StoreError> {
    Ok(Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?)
}

fn begin_snapshot(conn: &Connection, busy_ms: u64) -> Result<(), StoreError> {
    conn.execute_batch(&format!(
        "PRAGMA trusted_schema=OFF; PRAGMA query_only=ON; PRAGMA busy_timeout={busy_ms}; \
         BEGIN DEFERRED;"
    ))?;
    crate::migration::check_reader(conn)?;
    Ok(())
}

fn open_live(path: &Path) -> Result<Blackboard, StoreError> {
    let conn = read_only_connection(path)?;
    begin_snapshot(&conn, 5000)?;
    Ok(Blackboard {
        conn,
        _temp_dir: None,
    })
}

fn open_isolated(dir: tempfile::TempDir, copy: &Path) -> Result<Blackboard, StoreError> {
    let conn = read_only_connection(copy)?;
    begin_snapshot(&conn, 500)?;
    Ok(Blackboard {
        conn,
        _temp_dir: Some(dir),
    })
}

/// 返回 `Ok(None)` 表示旁文件状态在复制期间变化，需要重新判定分支。
fn open_once(path: &Path) -> Result<Option<Blackboard>, StoreError> {
    validate_source(path)?;
    let (has_wal, has_shm) = sidecar_presence(path)?;
    if has_wal && has_shm {
        return open_live(path).map(Some);
    }
    let (dir, copy) = isolated_copy(path, has_wal, has_shm)?;
    let (now_wal, now_shm) = sidecar_presence(path)?;
    if now_wal && now_shm {
        // 复制期间写入者建立了 WAL：放弃副本，转原生只读快照。
        return open_live(path).map(Some);
    }
    if (now_wal, now_shm) != (has_wal, has_shm) {
        return Ok(None);
    }
    open_isolated(dir, &copy).map(Some)
}

fn is_transient(err: &StoreError) -> bool {
    match err {
        StoreError::Sql(e) => matches!(
            e.sqlite_error_code(),
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked | ErrorCode::DatabaseCorrupt)
        ),
        // Windows 共享/字节锁冲突：并发写入或 checkpoint 时的瞬时错误。
        StoreError::Io(e) => matches!(e.raw_os_error(), Some(32 | 33)),
        _ => false,
    }
}

impl Blackboard {
    /// 在短时一致的只读快照上打开：活库走 SQLite WAL 快照，冷库走隔离副本。
    pub fn read_snapshot(path: &Path) -> Result<Self, StoreError> {
        let mut last_error = None;
        for attempt in 0..SNAPSHOT_ATTEMPTS {
            match open_once(path) {
                Ok(Some(board)) => return Ok(board),
                Ok(None) => {}
                Err(err) if is_transient(&err) => last_error = Some(err),
                Err(err) => return Err(err),
            }
            if attempt + 1 < SNAPSHOT_ATTEMPTS {
                std::thread::sleep(Duration::from_millis(10 * (attempt as u64 + 1)));
            }
        }
        Err(last_error.unwrap_or_else(|| {
            StoreError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "blackboard sidecar state kept changing during snapshot",
            ))
        }))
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
