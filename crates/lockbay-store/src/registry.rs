use crate::file_lock::FileLock;
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    #[error(transparent)]
    Data(#[from] serde_json::Error),
    #[error("cannot acquire daemon.lock: {0}")]
    Lock(#[from] fs::TryLockError),
}

#[derive(Debug, Default)]
pub struct StoreErrorSummary {
    pub kind: &'static str,
    pub io_kind: Option<&'static str>,
    pub os_error: Option<i32>,
    pub sqlite_code: Option<i32>,
    pub sqlite_extended: Option<i32>,
}

impl StoreErrorSummary {
    pub fn io_kind_str(kind: io::ErrorKind) -> &'static str {
        use io::ErrorKind::*;
        match kind {
            NotFound => "not_found",
            PermissionDenied => "permission_denied",
            AlreadyExists => "already_exists",
            WouldBlock => "would_block",
            InvalidInput => "invalid_input",
            InvalidData => "invalid_data",
            TimedOut => "timed_out",
            Interrupted => "interrupted",
            UnexpectedEof => "unexpected_eof",
            _ => "other",
        }
    }
}
impl StoreError {
    pub fn safe_summary(&self) -> StoreErrorSummary {
        let mut summary = StoreErrorSummary::default();
        summary.kind = match self {
            Self::Sql(e) => {
                let ext = e.sqlite_extended_error_code();
                summary.sqlite_extended = ext;
                summary.sqlite_code = ext.map(|n| n & 0xff);
                "sql"
            }
            Self::Io(e) => {
                summary.io_kind = Some(StoreErrorSummary::io_kind_str(e.kind()));
                summary.os_error = e.raw_os_error();
                "io"
            }
            Self::Data(_) => "data",
            Self::Lock(_) => "lock",
        };
        summary
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct SavedRoots {
    pub open_roots: Vec<String>,
    pub active_root: Option<String>,
    #[serde(default)]
    pub recent: Vec<String>,
}

pub struct RegistryDisk {
    connection: Connection,
    _lock: FileLock,
}

impl RegistryDisk {
    pub fn open(data: &Path) -> Result<Self, StoreError> {
        fs::create_dir_all(data)?;
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(data.join("daemon.lock"))?;
        let lock = FileLock::acquire(file)?;
        let mut file = lock.file();
        // 写入当前进程 PID 便于定位占用单实例锁的常驻守护进程。
        let _ = file.set_len(0);
        let _ = writeln!(file, "{}", std::process::id());
        let _ = file.flush();
        let connection = Connection::open(data.join("registry.db"))?;
        connection.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS registry (id INTEGER PRIMARY KEY CHECK(id=1), state TEXT NOT NULL);")?;
        Ok(Self {
            connection,
            _lock: lock,
        })
    }

    pub fn load(&self, legacy_dir: Option<&Path>) -> Result<SavedRoots, StoreError> {
        Ok(self.load_with_warnings(legacy_dir)?.0)
    }

    /// Load saved workspace history, isolating record-level corruption with warnings.
    /// Real DB I/O or SQL errors still propagate explicitly.
    pub fn load_with_warnings(
        &self,
        legacy_dir: Option<&Path>,
    ) -> Result<(SavedRoots, Vec<String>), StoreError> {
        let mut warnings = Vec::new();
        let row: Option<String> = self
            .connection
            .query_row("SELECT state FROM registry WHERE id=1", [], |r| r.get(0))
            .optional()?;
        if let Some(json) = row {
            let roots = parse_saved_roots(&json, "registry.db", &mut warnings);
            return Ok((roots, warnings));
        }
        let mut roots = SavedRoots::default();
        if let Some(dir) = legacy_dir {
            roots = load_legacy(&dir.join("open_workspaces.json"), &mut warnings)?;
            roots.recent = load_legacy_recent(&dir.join("recent_workspaces.json"), &mut warnings)?;
        }
        Ok((roots, warnings))
    }

    pub fn save(&self, roots: &SavedRoots) -> Result<(), StoreError> {
        self.connection.execute("INSERT INTO registry(id,state) VALUES(1,?1) ON CONFLICT(id) DO UPDATE SET state=excluded.state", [serde_json::to_string(roots)?])?;
        Ok(())
    }
}

fn string_list(
    value: Option<&Value>,
    label: &str,
    where_: &str,
    warnings: &mut Vec<String>,
) -> Vec<String> {
    let Some(value) = value else {
        return Vec::new();
    };
    let Some(items) = value.as_array() else {
        warnings.push(format!("{where_}: {label} is not an array; ignored"));
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in items {
        match item.as_str() {
            Some(text) => out.push(text.to_owned()),
            None => warnings.push(format!("{where_}: non-string {label} entry ignored")),
        }
    }
    out
}

fn parse_saved_roots(json: &str, where_: &str, warnings: &mut Vec<String>) -> SavedRoots {
    if let Ok(roots) = serde_json::from_str::<SavedRoots>(json) {
        return roots;
    }
    let Ok(value) = serde_json::from_str::<Value>(json) else {
        warnings.push(format!(
            "{where_}: corrupted saved workspace JSON; starting empty"
        ));
        return SavedRoots::default();
    };
    let Some(map) = value.as_object() else {
        warnings.push(format!(
            "{where_}: saved workspace record is not an object; starting empty"
        ));
        return SavedRoots::default();
    };
    warnings.push(format!(
        "{where_}: malformed saved workspace record; salvaged valid entries"
    ));
    let open_roots = string_list(map.get("open_roots"), "open_roots", where_, warnings);
    let active_root = map
        .get("active_root")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let recent = string_list(map.get("recent"), "recent", where_, warnings);
    SavedRoots {
        open_roots,
        active_root,
        recent,
    }
}

fn read_legacy(path: &Path) -> Result<Option<Vec<u8>>, StoreError> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn load_legacy(path: &Path, warnings: &mut Vec<String>) -> Result<SavedRoots, StoreError> {
    let where_ = path.display().to_string();
    match read_legacy(path)? {
        Some(bytes) => {
            let text = String::from_utf8_lossy(&bytes);
            Ok(parse_saved_roots(&text, &where_, warnings))
        }
        None => Ok(SavedRoots::default()),
    }
}

fn load_legacy_recent(path: &Path, warnings: &mut Vec<String>) -> Result<Vec<String>, StoreError> {
    let where_ = path.display().to_string();
    match read_legacy(path)? {
        Some(bytes) => match serde_json::from_slice::<Vec<String>>(&bytes) {
            Ok(list) => Ok(list),
            Err(_) => {
                warnings.push(format!(
                    "{where_}: corrupted recent workspace JSON; ignored"
                ));
                Ok(Vec::new())
            }
        },
        None => Ok(Vec::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn registry_reopens_while_a_forked_descriptor_survives() -> Result<(), StoreError> {
        let data = tempfile::tempdir()?;
        let disk = RegistryDisk::open(data.path())?;
        // dup shares the open file description just like fork before exec.
        let inherited = disk._lock.file().try_clone()?;
        assert!(matches!(
            RegistryDisk::open(data.path()),
            Err(StoreError::Lock(fs::TryLockError::WouldBlock))
        ));
        drop(disk);
        let _reopened = RegistryDisk::open(data.path())?;
        drop(inherited);
        Ok(())
    }

    #[test]
    fn salvages_valid_entries_from_corrupt_records() {
        let mut warnings = Vec::new();
        let ok = parse_saved_roots(
            r#"{"open_roots":["/a","/b"],"active_root":"/b","recent":["/b"]}"#,
            "test",
            &mut warnings,
        );
        assert_eq!(ok.open_roots, vec!["/a", "/b"]);
        assert_eq!(ok.active_root.as_deref(), Some("/b"));
        assert!(warnings.is_empty());

        let mixed = r#"{"open_roots":["/a", 7, {"bad":1},"/b"],"active_root":42,"recent":"nope"}"#;
        let salvaged = parse_saved_roots(mixed, "test", &mut warnings);
        assert_eq!(salvaged.open_roots, vec!["/a", "/b"]);
        assert_eq!(salvaged.active_root, None);
        assert!(salvaged.recent.is_empty());
        assert!(!warnings.is_empty());

        warnings.clear();
        let corrupt = parse_saved_roots("{not json", "test", &mut warnings);
        assert!(corrupt.open_roots.is_empty());
        assert_eq!(warnings.len(), 1);
    }
}
