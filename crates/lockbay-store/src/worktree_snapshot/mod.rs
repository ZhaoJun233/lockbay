use crate::{Blackboard, StoreError};
use SnapshotStep::*;
use rusqlite::ErrorCode;
use std::{
    collections::HashSet,
    path::Path,
    time::{Duration, Instant},
};

const SNAPSHOT_ATTEMPTS: u64 = 12;
const MAX_SNAPSHOT_ELAPSED: Duration = Duration::from_secs(6);

enum SnapshotStep<T> {
    Ready(T),
    Changed,
    Retry(StoreError),
}
type Step<T> = Result<SnapshotStep<T>, StoreError>;
type Presence = (bool, bool);

// Propagate source changes and their causes across every sampling boundary.
macro_rules! ready {
    ($step:expr) => {
        match $step? {
            Ready(value) => value,
            Changed => return Ok(Changed),
            Retry(e) => return Ok(Retry(e)),
        }
    };
}
mod io;
use io::{isolated_copy, open, sidecar_presence_step, validate_source};

fn classify<T>(result: Step<T>, recheck: Option<impl FnOnce() -> Step<Presence>>) -> Step<T> {
    let Err(StoreError::Sql(ref e)) = result else {
        return result;
    };
    match e.sqlite_error_code() {
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked | ErrorCode::DatabaseCorrupt) => {}
        Some(ErrorCode::CannotOpen | ErrorCode::ReadOnly | ErrorCode::SystemIoFailure) => {
            let Some(probe) = recheck else { return result };
            match probe()? {
                // Here Changed means deadline expiry, not a confirmed sidecar loss.
                Ready((true, true)) | Changed => return result,
                Ready(_) => {}
                Retry(pe) => return Ok(Retry(pe)),
            }
        }
        _ => return result,
    }
    result.or_else(|e| Ok(Retry(e)))
}

fn try_open_live(
    path: &Path,
    deadline: Instant,
    probe: impl FnOnce() -> Step<Presence>,
) -> Step<Blackboard> {
    classify(open(path, None, deadline), Some(probe))
}
fn open_isolated(dir: tempfile::TempDir, copy: &Path, deadline: Instant) -> Step<Blackboard> {
    classify(
        open(copy, Some(dir), deadline),
        None::<fn() -> Step<Presence>>,
    )
}

fn open_once(
    path: &Path,
    deadline: Instant,
    mut probe: impl FnMut() -> Step<Presence>,
) -> Step<Blackboard> {
    ready!(validate_source(path, deadline));
    let initial = ready!(probe());
    if initial == (true, true) {
        return try_open_live(path, deadline, probe);
    }
    let (dir, copy) = ready!(isolated_copy(path, initial, deadline));
    let now = ready!(probe());
    if now == (true, true) {
        return try_open_live(path, deadline, probe);
    }
    if initial != now {
        return Ok(Changed);
    }
    open_isolated(dir, &copy, deadline)
}

fn retry<T>(
    deadline: Instant,
    mut attempt: impl FnMut() -> Step<T>,
    sleep: impl Fn(Duration),
) -> Result<T, StoreError> {
    let mut last_error = None;
    for i in 1..=SNAPSHOT_ATTEMPTS {
        if Instant::now() >= deadline {
            break;
        }
        match attempt()? {
            Ready(board) => return Ok(board),
            Changed => (),
            Retry(e) => last_error = Some(e),
        }
        if i < SNAPSHOT_ATTEMPTS {
            sleep(
                Duration::from_millis((10 * i).min(60))
                    .min(deadline.saturating_duration_since(Instant::now())),
            );
        }
    }
    Err(last_error.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "blackboard sidecar state kept changing during snapshot",
        )
        .into()
    }))
}

impl Blackboard {
    /// 在短时一致的只读快照上打开：活库走 SQLite WAL 快照，冷库走隔离副本。
    pub fn read_snapshot(path: &Path) -> Result<Self, StoreError> {
        let deadline = Instant::now() + MAX_SNAPSHOT_ELAPSED;
        retry(
            deadline,
            || open_once(path, deadline, || sidecar_presence_step(path, deadline)),
            std::thread::sleep,
        )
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Error, ErrorKind};
    type Test = Result<(), Box<dyn std::error::Error>>;
    fn sql(code: i32) -> StoreError {
        rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), Some("private/path".into()))
            .into()
    }
    fn fail<T>(transient: bool) -> Step<T> {
        let e = Error::new(ErrorKind::PermissionDenied, "private/path").into();
        if transient { Ok(Retry(e)) } else { Err(e) }
    }
    fn check<T>(step: Step<T>, transient: bool) {
        match step {
            Ok(Retry(e)) if transient => {
                assert_eq!(e.safe_summary().io_kind, Some("permission_denied"))
            }
            Err(e) if !transient => assert_eq!(e.safe_summary().io_kind, Some("permission_denied")),
            _ => panic!("lost probe failure"),
        }
    }
    #[test]
    fn all_probe_errors_propagate() -> Test {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("db");
        drop(Blackboard::new(&path)?);
        let deadline = Instant::now() + MAX_SNAPSHOT_ELAPSED;
        for transient in [false, true] {
            for pass in [1, 2] {
                let mut n = 0;
                check(
                    open_once(&path, deadline, || {
                        n += 1;
                        if n == pass {
                            fail(transient)
                        } else {
                            Ok(Ready((false, false)))
                        }
                    }),
                    transient,
                );
                assert_eq!(n, pass);
            }
            for code in [14, 8, 10] {
                check(
                    classify::<()>(Err(sql(code)), Some(|| fail(transient))),
                    transient,
                );
            }
        }
        let mut probes = [(false, false), (true, false)].into_iter();
        assert!(matches!(
            open_once(&path, deadline, || Ok(Ready(
                probes.next().ok_or_else(|| sql(1))?
            ))),
            Ok(Changed)
        ));
        Ok(())
    }
    #[test]
    fn sql_codes_and_redaction() {
        for code in [14, 8, 10, 14 + 256, 8 + 512, 10 + 768] {
            let s = sql(code).safe_summary();
            assert_eq!(
                (s.sqlite_code, s.sqlite_extended),
                (Some(code & 255), Some(code))
            );
            assert!(!format!("{s:?}").contains("private"));
            for pair in [(true, true), (false, true), (true, false), (false, false)] {
                let result = classify::<()>(Err(sql(code)), Some(|| Ok(Ready(pair))));
                if pair == (true, true) {
                    assert!(result.is_err());
                } else {
                    assert!(matches!(result, Ok(Retry(_))));
                }
            }
            assert!(classify::<()>(Err(sql(code)), None::<fn() -> Step<Presence>>).is_err());
        }
        for code in [5, 6, 11, 1] {
            for probe in [
                None,
                Some((|| panic!("unexpected recheck")) as fn() -> Step<Presence>),
            ] {
                let result = classify::<()>(Err(sql(code)), probe);
                if code == 1 {
                    assert!(result.is_err());
                } else {
                    assert!(matches!(result, Ok(Retry(_))));
                }
            }
        }
        let io = StoreError::Io(Error::new(ErrorKind::InvalidData, "private/path"));
        assert!(!format!("{:?}", io.safe_summary()).contains("private"));
        assert_eq!(
            StoreError::Sql(rusqlite::Error::InvalidQuery)
                .safe_summary()
                .sqlite_code,
            None
        );
    }
    #[test]
    fn expired_recheck_preserves_latest_sql_error() {
        for code in [14, 8, 10, 270, 520, 778] {
            for older_io in [false, true] {
                let mut attempts = 0;
                let mut probes = 0;
                let result = retry::<()>(
                    Instant::now() + MAX_SNAPSHOT_ELAPSED,
                    || {
                        attempts += 1;
                        if older_io && attempts == 1 {
                            return fail(true);
                        }
                        classify(
                            Err(sql(code)),
                            Some(|| {
                                probes += 1;
                                Ok(Changed)
                            }),
                        )
                    },
                    |_| {},
                );
                let Err(e) = result else {
                    panic!("unexpected snapshot success")
                };
                let s = e.safe_summary();
                assert_eq!(
                    (s.kind, s.sqlite_code, s.sqlite_extended),
                    ("sql", Some(code & 255), Some(code)),
                    "older_io={older_io}"
                );
                assert_eq!((attempts, probes), (1 + usize::from(older_io), 1));
            }
        }
    }
    #[test]
    fn exhaustion_preserves_last_error_and_deadline() {
        use std::cell::Cell;
        let deadline = Instant::now() + MAX_SNAPSHOT_ELAPSED;
        for mixed in [true, false] {
            let mut n = 0;
            let slept = Cell::new(Duration::ZERO);
            let result = retry::<()>(
                deadline,
                || {
                    n += 1;
                    if mixed && n < 3 {
                        Ok(Retry(sql(n + 4)))
                    } else {
                        Ok(Changed)
                    }
                },
                |d| slept.set(slept.get() + d),
            );
            assert_eq!(n, 12);
            assert_eq!(slept.get(), Duration::from_millis(510));
            if mixed {
                assert!(matches!(result,Err(e) if e.safe_summary().sqlite_code==Some(6)));
            } else {
                assert!(matches!(result,Err(StoreError::Io(e)) if e.kind()==ErrorKind::TimedOut));
            }
        }
        assert!(retry::<()>(Instant::now(), || panic!("past deadline"), |_| panic!()).is_err());
        assert!(retry::<()>(deadline, || fail(false), |_| panic!("fatal retried")).is_err());
    }
}
