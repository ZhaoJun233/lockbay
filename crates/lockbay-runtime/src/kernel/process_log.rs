use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_core::{GoalId, ProcessId, SafeId};
use lockbay_store::{BoardError, StoreError};
use std::{
    collections::HashSet,
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, MutexGuard},
    time::Duration,
};

#[path = "process_log_io.rs"]
mod log_io;

#[path = "process_log_redact.rs"]
mod log_redact;
use log_redact::{read_log_content, redact_log_text};

const TRUNCATED_MARKER: &str = "[... earlier process output truncated ...]\n";
const MAINT_INTERVAL_SECS: u64 = 60;
static FILE_LOCKS: [Mutex<()>; 32] = [const { Mutex::new(()) }; 32];
static DIR_LOCK: Mutex<()> = Mutex::new(());
static VERIFIED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));
// 旧读取入口保留引用；读取改走结构保真脱敏实现，避免二次扁平正则破坏 JSON 帧。
#[allow(dead_code, clippy::type_complexity)]
const _READ_TARGET_REF: fn(&Path, &ProcessLogLimits) -> Result<Option<(String, bool)>> =
    log_io::read_target;

#[rustfmt::skip]
#[derive(Clone, Debug)]
pub struct ProcessLogLimits { pub max_file_bytes: usize, pub max_goal_bytes: usize, pub max_total_bytes: usize, pub ttl: Duration, pub read_limit_bytes: usize }

#[rustfmt::skip]
impl Default for ProcessLogLimits {
    fn default() -> Self { Self { max_file_bytes: 1_048_576, max_goal_bytes: 8_388_608, max_total_bytes: 67_108_864, ttl: Duration::from_secs(7 * 24 * 3600), read_limit_bytes: 524_288 } }
}

#[rustfmt::skip]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessLogBinding { workspace_id: String, goal_id: String, process_id: String }

#[rustfmt::skip]
impl ProcessLogBinding {
    pub fn parse(workspace_id: &str, goal_id: &str, process_id: &str) -> Result<Self> {
        for (label, raw) in [("workspace_id", workspace_id), ("goal_id", goal_id), ("process_id", process_id)] {
            raw.parse::<SafeId>().map_err(|_| E::Invalid(format!("invalid process log {label}")))?;
        }
        Ok(Self { workspace_id: workspace_id.into(), goal_id: goal_id.into(), process_id: process_id.into() })
    }
}

#[derive(Clone)]
pub struct ProcessLogStore {
    root: PathBuf,
    limits: ProcessLogLimits,
    state: Arc<Mutex<StoreState>>,
}

#[derive(Default)]
struct StoreState {
    since_maint: usize,
    last_purge: Option<std::time::Instant>,
}

#[rustfmt::skip]
fn is_transient_board(err: &BoardError) -> bool {
    matches!(err, BoardError::Store(StoreError::Io(e)) if matches!(e.raw_os_error(), Some(5 | 32 | 33)))
}

#[rustfmt::skip]
fn verify_ownership(db: &Path, binding: &ProcessLogBinding) -> Result<()> {
    if !db.is_file() { return Err(E::Missing("process database not found".into())); }
    let goal_id: GoalId = binding.goal_id.parse().map_err(|_| E::Invalid("invalid goal_id".into()))?;
    let proc_id: ProcessId = binding.process_id.parse().map_err(|_| E::Invalid("invalid process_id".into()))?;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let checked = (|| -> std::result::Result<bool, BoardError> {
            let board = crate::kernel::board_pool::checkout(db)?;
            let Some(proc_rec) = board.get_process(&proc_id)? else { return Ok(false); };
            let Some(goal) = board.get_goal(&goal_id)? else { return Ok(false); };
            Ok(proc_rec.goal_id == goal_id && goal.workspace_id == binding.workspace_id)
        })();
        match checked {
            Ok(true) => return Ok(()),
            Ok(false) => return Err(E::Forbidden("process log ownership mismatch".into())),
            Err(err) if attempt < 3 && is_transient_board(&err) => std::thread::sleep(Duration::from_millis(5 * u64::from(attempt))),
            Err(err) => return Err(map_board_err(err)),
        }
    }
}

/// 归属关系不可变：成功校验后按 (db, binding) 缓存，避免每行 stdout 重开 SQLite 引发 Windows 锁竞争。
#[rustfmt::skip]
fn verify_cached(db: &Path, binding: &ProcessLogBinding) -> Result<()> {
    let key = format!("{}\0{}\0{}\0{}", db.display(), binding.workspace_id, binding.goal_id, binding.process_id);
    if VERIFIED.lock().unwrap_or_else(|e| e.into_inner()).contains(&key) { return Ok(()); }
    verify_ownership(db, binding)?;
    VERIFIED.lock().unwrap_or_else(|e| e.into_inner()).insert(key);
    Ok(())
}

#[rustfmt::skip]
fn is_reparse(meta: &fs::Metadata) -> bool {
    #[cfg(windows)] { use std::os::windows::fs::MetadataExt; meta.file_attributes() & 0x400 != 0 }
    #[cfg(not(windows))] { let _ = meta; false }
}

#[rustfmt::skip]
fn require_existing_dir(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(E::Io(err)),
        Ok(meta) if meta.is_symlink() || is_reparse(&meta) || !meta.is_dir() => Err(E::Forbidden("unsafe process log directory".into())),
        Ok(_) => Ok(true),
    }
}

#[rustfmt::skip]
fn ensure_private(dir: &Path) -> Result<()> {
    if require_existing_dir(dir)? { return Ok(()); }
    let _guard = DIR_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if require_existing_dir(dir)? { return Ok(()); }
    crate::personal::ensure_private_dir(dir).map_err(E::Io)
}

#[rustfmt::skip]
fn lock_for(path: &Path) -> MutexGuard<'static, ()> {
    let mut hash = 0u32;
    for byte in path.as_os_str().to_string_lossy().bytes() { hash = hash.wrapping_mul(31).wrapping_add(u32::from(byte)); }
    FILE_LOCKS[(hash as usize) % FILE_LOCKS.len()].lock().unwrap_or_else(|e| e.into_inner())
}

#[rustfmt::skip]
impl ProcessLogStore {
    pub fn new(data_dir: &Path) -> Result<Self> { Self::with_limits(data_dir, ProcessLogLimits::default()) }
    pub fn with_limits(data_dir: &Path, limits: ProcessLogLimits) -> Result<Self> {
        let root = data_dir.join("process-logs");
        ensure_private(&root)?;
        Ok(Self { root, limits, state: Arc::new(Mutex::new(StoreState::default())) })
    }
    pub fn root(&self) -> &Path { &self.root }
    fn file_cap(&self) -> usize { self.limits.max_file_bytes.min(self.limits.max_goal_bytes).min(self.limits.max_total_bytes) }
    fn target_path(&self, binding: &ProcessLogBinding, create: bool) -> Result<Option<(PathBuf, PathBuf)>> {
        let ws_dir = self.root.join(&binding.workspace_id);
        let goal_dir = ws_dir.join(&binding.goal_id);
        if create {
            for dir in [&self.root, &ws_dir, &goal_dir] { ensure_private(dir)?; }
        } else {
            for dir in [&self.root, &ws_dir, &goal_dir] { if !require_existing_dir(dir)? { return Ok(None); } }
        }
        let target = goal_dir.join(format!("{}.log", binding.process_id));
        match fs::symlink_metadata(&target) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => if create { Ok(Some((goal_dir, target))) } else { Ok(None) },
            Err(err) => Err(E::Io(err)),
            Ok(meta) if meta.is_symlink() || is_reparse(&meta) || !meta.is_file() => Err(E::Forbidden("unsafe process log path".into())),
            Ok(_) => Ok(Some((goal_dir, target))),
        }
    }
    pub fn append(&self, binding: &ProcessLogBinding, db: &Path, text: &str) -> Result<()> {
        if text.is_empty() { return Ok(()); }
        verify_cached(db, binding)?;
        let safe = redact_log_text(text);
        let Some((goal_dir, target)) = self.target_path(binding, true)? else { return Err(E::Io(io::Error::other("process log path unavailable"))); };
        let _guard = lock_for(&target);
        let cap = self.file_cap();
        let bytes = safe.as_bytes();
        let outcome = match log_io::append_or_rotate(&target, bytes, cap) {
            Ok(outcome) => outcome,
            Err(err) if log_io::is_disk_full(&err) => {
                let _ = log_io::evict_logs(&self.root, Some(&target), 0);
                log_io::append_or_rotate(&target, bytes, cap).map_err(E::Io)?
            }
            Err(err) => return Err(E::Io(err)),
        };
        self.after_append(&goal_dir, &target, outcome, bytes.len());
        Ok(())
    }
    fn after_append(&self, goal_dir: &Path, target: &Path, outcome: log_io::AppendOutcome, added: usize) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.since_maint = state.since_maint.saturating_add(added);
        let threshold = (self.file_cap() / 2).max(1);
        if !outcome.rotated && state.since_maint < threshold { return; }
        state.since_maint = 0;
        let purge = outcome.rotated || state.last_purge.is_none_or(|at| at.elapsed() >= Duration::from_secs(MAINT_INTERVAL_SECS));
        if purge { state.last_purge = Some(std::time::Instant::now()); }
        drop(state);
        let _ = log_io::enforce_goal(goal_dir, Some(target), &self.limits);
        let _ = log_io::enforce_global(&self.root, Some(target), &self.limits, purge);
    }
    pub fn read_log(&self, binding: &ProcessLogBinding, db: &Path) -> Result<Option<(String, bool)>> {
        verify_cached(db, binding)?;
        match self.target_path(binding, false)? {
            Some((_, path)) => { let _guard = lock_for(&path); read_log_content(&path, &self.limits) }
            None => Ok(None),
        }
    }
    pub fn read_review(&self, binding: &ProcessLogBinding, db: &Path) -> Result<Option<(String, bool)>> {
        Ok(self.read_log(binding, db)?.map(|(raw, truncated)| (log_io::normalize_review(&raw), truncated)))
    }
    pub fn sweep(&self) -> Result<()> {
        let _guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        log_io::enforce_global(&self.root, None, &self.limits, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{ContextMode, IsolationMode, PermissionMode, ProcessKind};
    use lockbay_store::Blackboard;
    use lockbay_store::usage::Limits;
    use lockbay_store::{NewGoal, NewProcess};
    use tempfile::tempdir;

    struct Fixture {
        _tmp: tempfile::TempDir,
        data: PathBuf,
        db: PathBuf,
        ws: String,
        goal: GoalId,
        proc_id: ProcessId,
    }

    fn fixture(limits: ProcessLogLimits) -> Result<(Fixture, ProcessLogStore)> {
        let tmp = tempdir().map_err(E::Io)?;
        let data = tmp.path().join("data");
        let db = tmp.path().join("board.db");
        let ws = "ws-0123456789ab".to_string();
        let goal: GoalId = "goal-logtest01"
            .parse()
            .map_err(|_| E::Invalid("goal".into()))?;
        let proc_id: ProcessId = "proc-logtest01"
            .parse()
            .map_err(|_| E::Invalid("proc".into()))?;
        let mut board = Blackboard::new(&db).map_err(map_board_err)?;
        board
            .create_goal(&NewGoal {
                goal_id: goal.clone(),
                workspace_id: ws.clone(),
                title: "t".into(),
                prompt: "p".into(),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::SharedReadWrite,
                model_name: None,
                reasoning_effort: None,
                reference_dirs: Vec::new(),
                usage_limits: Limits::default(),
            })
            .map_err(map_board_err)?;
        board
            .create_process(&NewProcess {
                process_id: proc_id.clone(),
                goal_id: goal.clone(),
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::SharedReadWrite,
                context_mode: ContextMode::Persistent,
                cap_mask: lockbay_core::CapMask::for_kind(ProcessKind::Root),
                depth: 0,
                generation: 1,
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: None,
            })
            .map_err(map_board_err)?;
        let store = ProcessLogStore::with_limits(&data, limits)?;
        Ok((
            Fixture {
                _tmp: tmp,
                data,
                db,
                ws,
                goal,
                proc_id,
            },
            store,
        ))
    }

    fn binding(fx: &Fixture) -> ProcessLogBinding {
        ProcessLogBinding::parse(&fx.ws, fx.goal.as_str(), fx.proc_id.as_str())
            .unwrap_or_else(|_| unreachable!())
    }

    #[test]
    fn append_redacts_reads_back_and_normalizes_review_without_temp_files() -> Result<()> {
        let (fx, store) = fixture(ProcessLogLimits::default())?;
        let b = binding(&fx);
        store.append(
            &b,
            &fx.db,
            "\x1b[31mhello\x1b[0m Bearer secret-token\r\nnext\n",
        )?;
        store.append(&b, &fx.db, "second-line\n")?;
        let (log, truncated) = store.read_log(&b, &fx.db)?.unwrap_or_default();
        assert!(log.contains("second-line"));
        assert!(!truncated);
        assert!(log.contains("[REDACTED]"));
        assert!(!log.contains("secret-token"));
        assert!(!log.contains('\x1b'));
        let (review, _) = store.read_review(&b, &fx.db)?.unwrap_or_default();
        assert!(!review.contains('\x1b'));
        assert!(!review.contains('\r'));
        assert!(review.contains("hello"));
        let goal_dir = store.root().join(&fx.ws).join(fx.goal.as_str());
        for entry in fs::read_dir(&goal_dir).map_err(E::Io)? {
            let name = entry
                .map_err(E::Io)?
                .file_name()
                .to_string_lossy()
                .into_owned();
            assert!(!name.starts_with(".tmp-"), "temp leftover: {name}");
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let meta = fs::metadata(store.root()).map_err(E::Io)?;
            assert_eq!(meta.permissions().mode() & 0o077, 0);
            let file = fs::metadata(goal_dir.join(format!("{}.log", fx.proc_id.as_str())))
                .map_err(E::Io)?;
            assert_eq!(file.permissions().mode() & 0o077, 0);
        }
        Ok(())
    }

    #[test]
    fn p1r3_mirror_frame() -> Result<()> {
        let (fx, store) = fixture(ProcessLogLimits::default())?;
        let b = binding(&fx);
        let projected = r#"{"delta":{"text":"Authorization: [REDACTED]","type":"text_delta"},"index":0,"type":"content_block_delta"}"#;
        let secret = r#"{"delta":{"text":"Bearer SUPERSECRET tail","type":"text_delta"},"index":0,"type":"content_block_delta"}"#;
        let keyed = r#"{"token":"raw-secret","text":"keep"}"#;
        store.append(
            &b,
            &fx.db,
            &format!("{projected}\r\n{secret}\r\n{keyed}\r\n"),
        )?;
        let (raw, _) = store.read_log(&b, &fx.db)?.unwrap_or_default();
        assert!(!raw.contains("SUPERSECRET"), "{raw}");
        assert!(!raw.contains("raw-secret"), "{raw}");
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), 3, "{raw}");
        for line in lines {
            let value: serde_json::Value = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("mirror line is not JSON ({e}): {line}"));
            assert!(
                value.get("delta").is_some() || value.get("text").is_some(),
                "{line}"
            );
        }
        assert!(raw.contains("\"delta\""), "{raw}");
        Ok(())
    }

    #[test]
    fn enforces_ownership_and_rejects_traversal_and_links() -> Result<()> {
        let (fx, store) = fixture(ProcessLogLimits::default())?;
        let wrong = ProcessLogBinding::parse(
            "ws-ffffffffffff",
            &fx.goal.to_string(),
            &fx.proc_id.to_string(),
        )
        .unwrap_or_else(|_| unreachable!("valid ids"));
        assert!(store.append(&wrong, &fx.db, "x").is_err());
        assert!(store.read_log(&wrong, &fx.db).is_err());
        assert!(
            ProcessLogBinding::parse("..", &fx.goal.to_string(), &fx.proc_id.to_string()).is_err()
        );
        assert!(ProcessLogBinding::parse(&fx.ws, "bad/goal", &fx.proc_id.to_string()).is_err());
        let goal_dir = store.root().join(&fx.ws).join(fx.goal.as_str());
        fs::create_dir_all(store.root().join(&fx.ws)).map_err(E::Io)?;
        let outside = fx._tmp.path().join("outside");
        fs::create_dir_all(&outside).map_err(E::Io)?;
        #[cfg(windows)]
        junction::create(&outside, &goal_dir).map_err(E::Io)?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, &goal_dir).map_err(E::Io)?;
        let second: ProcessId = "proc-link00001"
            .parse()
            .map_err(|_| E::Invalid("proc".into()))?;
        let mut board = Blackboard::new(&fx.db).map_err(map_board_err)?;
        board
            .create_process(&NewProcess {
                process_id: second.clone(),
                goal_id: fx.goal.clone(),
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::SharedReadWrite,
                context_mode: ContextMode::Persistent,
                cap_mask: lockbay_core::CapMask::for_kind(ProcessKind::Root),
                depth: 0,
                generation: 1,
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: None,
            })
            .map_err(map_board_err)?;
        let linked = ProcessLogBinding::parse(&fx.ws, fx.goal.as_str(), second.as_str())
            .map_err(|_| E::Invalid("binding".into()))?;
        assert!(store.append(&linked, &fx.db, "escape").is_err());
        assert!(fs::read_dir(&outside).map_err(E::Io)?.next().is_none());
        Ok(())
    }

    fn add_process(fx: &Fixture, goal: &GoalId, proc_id: &str) -> Result<ProcessId> {
        let pid: ProcessId = proc_id.parse().map_err(|_| E::Invalid("proc".into()))?;
        let mut board = Blackboard::new(&fx.db).map_err(map_board_err)?;
        board
            .create_process(&NewProcess {
                process_id: pid.clone(),
                goal_id: goal.clone(),
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::SharedReadWrite,
                context_mode: ContextMode::Persistent,
                cap_mask: lockbay_core::CapMask::for_kind(ProcessKind::Root),
                depth: 0,
                generation: 1,
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: None,
            })
            .map_err(map_board_err)?;
        Ok(pid)
    }

    #[test]
    fn evicts_oldest_logs_for_goal_and_global_caps() -> Result<()> {
        let limits = ProcessLogLimits {
            max_file_bytes: 1024,
            max_goal_bytes: 120,
            max_total_bytes: 120,
            ttl: Duration::from_secs(3600),
            read_limit_bytes: 1024,
        };
        let (fx, store) = fixture(limits)?;
        let b1 = binding(&fx);
        let p2 = add_process(&fx, &fx.goal, "proc-logtest02")?;
        let b2 = ProcessLogBinding::parse(&fx.ws, fx.goal.as_str(), p2.as_str())
            .unwrap_or_else(|_| unreachable!("valid binding"));
        store.append(&b1, &fx.db, &"a".repeat(100))?;
        std::thread::sleep(Duration::from_millis(5));
        store.append(&b2, &fx.db, &"b".repeat(100))?;
        assert!(
            store.read_log(&b1, &fx.db)?.is_none(),
            "oldest goal log evicted"
        );
        let (second, _) = store.read_log(&b2, &fx.db)?.unwrap_or_default();
        assert!(second.ends_with(&"b".repeat(100)));
        let mut board = Blackboard::new(&fx.db).map_err(map_board_err)?;
        let g2: GoalId = "goal-logtest02"
            .parse()
            .map_err(|_| E::Invalid("goal".into()))?;
        board
            .create_goal(&NewGoal {
                goal_id: g2.clone(),
                workspace_id: fx.ws.clone(),
                title: "t2".into(),
                prompt: "p2".into(),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::SharedReadWrite,
                model_name: None,
                reasoning_effort: None,
                reference_dirs: Vec::new(),
                usage_limits: Limits::default(),
            })
            .map_err(map_board_err)?;
        let p3 = add_process(&fx, &g2, "proc-logtest03")?;
        let b3 = ProcessLogBinding::parse(&fx.ws, g2.as_str(), p3.as_str())
            .unwrap_or_else(|_| unreachable!("valid binding"));
        std::thread::sleep(Duration::from_millis(5));
        store.append(&b3, &fx.db, &"c".repeat(100))?;
        let total: u64 = log_io::collect_logs(store.root())?
            .iter()
            .map(|(_, _, len)| *len)
            .sum();
        assert!(total <= 120, "global cap exceeded: {total}");
        assert!(
            store.read_log(&b2, &fx.db)?.is_none(),
            "older log evicted globally"
        );
        assert!(store.read_log(&b3, &fx.db)?.is_some());
        Ok(())
    }

    #[test]
    fn enforces_file_read_ttl_and_global_limits() -> Result<()> {
        let limits = ProcessLogLimits {
            max_file_bytes: 96,
            max_goal_bytes: 160,
            max_total_bytes: 160,
            ttl: Duration::from_secs(3600),
            read_limit_bytes: 48,
        };
        let (fx, store) = fixture(limits)?;
        let b = binding(&fx);
        store.append(&b, &fx.db, &format!("HEAD-{}", "a".repeat(180)))?;
        let (log, truncated) = store.read_log(&b, &fx.db)?.unwrap_or_default();
        assert!(truncated);
        assert!(log.len() <= 48);
        assert!(log.ends_with('a'));
        let goal_dir = store.root().join(&fx.ws).join(fx.goal.as_str());
        let path = goal_dir.join(format!("{}.log", fx.proc_id.as_str()));
        assert!(fs::metadata(&path).map_err(E::Io)?.len() <= 96);
        let ttl_store = ProcessLogStore::with_limits(
            &fx.data,
            ProcessLogLimits {
                ttl: Duration::ZERO,
                ..ProcessLogLimits::default()
            },
        )?;
        std::thread::sleep(Duration::from_millis(5));
        assert!(ttl_store.read_log(&b, &fx.db)?.is_none());
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn appends_are_incremental_and_rotation_keeps_tail() -> Result<()> {
        let limits = ProcessLogLimits {
            max_file_bytes: 256,
            max_goal_bytes: 4096,
            max_total_bytes: 4096,
            ttl: Duration::from_secs(3600),
            read_limit_bytes: 4096,
        };
        let (fx, store) = fixture(limits)?;
        let b = binding(&fx);
        for index in 0..40 {
            store.append(&b, &fx.db, &format!("line-{index:03}\n"))?;
        }
        let (log, truncated) = store.read_log(&b, &fx.db)?.unwrap_or_default();
        assert!(truncated);
        assert!(log.ends_with("line-039\n"), "{log}");
        let goal_dir = store.root().join(&fx.ws).join(fx.goal.as_str());
        let path = goal_dir.join(format!("{}.log", fx.proc_id.as_str()));
        assert!(fs::metadata(&path).map_err(E::Io)?.len() <= 256);
        Ok(())
    }
}
