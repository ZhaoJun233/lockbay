use crate::artifacts::{ArtifactError as E, Result};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::ambient_authority;
use cap_std::fs::{Dir, OpenOptions};
use lockbay_core::{SafeId, strip_ansi};
use std::{
    fs,
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const MAX_READ_LOG_BYTES: u64 = 512 * 1024;
const TRUNCATED_HEADER: &str = "[... earlier log truncated ...]\n";

fn is_redirect(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    let redirect = std::os::windows::fs::MetadataExt::file_attributes(meta) & 0x400 != 0;
    #[cfg(not(windows))]
    let redirect = meta.is_symlink();
    redirect
}

pub(crate) fn io_kind_str(kind: io::ErrorKind) -> &'static str {
    lockbay_store::StoreErrorSummary::io_kind_str(kind)
}
fn inspect(meta: io::Result<fs::Metadata>) -> Result<bool> {
    match meta {
        Ok(m) if is_redirect(&m) => Err(E::Forbidden("Task artifact contains a redirect".into())),
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}
pub(super) fn plain(path: &Path) -> Result<()> {
    inspect(path.symlink_metadata()).map(|_| ()).map_err(|err| {
        let E::Io(e) = err else { return err };
        let io_kind = io_kind_str(e.kind());
        let os_error = e.raw_os_error();
        let (stage, file_kind) = ("artifact_probe", "artifact_dir");
        tracing::warn!(stage, file_kind, io_kind, os_error);
        io::Error::new(e.kind(), "artifact_probe failed").into()
    })
}

enum ResolvedDb {
    Existing(PathBuf),
    AbsentDefault(PathBuf),
}
pub(crate) fn db_path(repo: &Path) -> Result<PathBuf> {
    match resolve_db_path(repo)? {
        ResolvedDb::Existing(p) | ResolvedDb::AbsentDefault(p) => Ok(p),
    }
}
pub(crate) fn existing_db_path(repo: &Path) -> Result<Option<PathBuf>> {
    match resolve_db_path(repo)? {
        ResolvedDb::Existing(p) => Ok(Some(p)),
        ResolvedDb::AbsentDefault(_) => Ok(None),
    }
}
fn resolve_db_path(repo: &Path) -> Result<ResolvedDb> {
    resolve_with(repo, Path::symlink_metadata, std::thread::sleep)
}
fn resolve_with(
    repo: &Path,
    mut metadata: impl FnMut(&Path) -> io::Result<fs::Metadata>,
    sleep: impl Fn(Duration),
) -> Result<ResolvedDb> {
    const MAX_PROBE_RETRY_BUDGET: Duration = Duration::from_millis(400);
    let start = Instant::now();
    let mut delays = [10, 20, 40, 80, 120].into_iter().map(Duration::from_millis);
    let mut last = None;
    let mut attempts = 0;
    let dirs = [".harness", ".lockbay"];
    let db = |dir: &str| repo.join(dir).join("blackboard.db");
    let sides = [
        "blackboard.db-wal",
        "blackboard.db-shm",
        "blackboard.db-journal",
    ]
    .map(|name| ("db_sidecar", name));
    'round: loop {
        attempts += 1;
        let roots = [("state_dir", ""), ("db_file", "blackboard.db")];
        let mut found = [false; 2];
        // The second roots pass overwrites all pre-sidecar observations.
        for paths in [&roots[..], &sides[..], &roots[..]] {
            for (i, dir_kind) in dirs.into_iter().enumerate() {
                let dir = repo.join(dir_kind);
                for &(file_kind, name) in paths {
                    let path = (!name.is_empty()).then(|| dir.join(name));
                    let e = match inspect(metadata(path.as_deref().unwrap_or(&dir))) {
                        Ok(present) => {
                            found[i] = present;
                            continue;
                        }
                        Err(E::Io(e)) => e,
                        Err(e) => return Err(e),
                    };
                    let os_error = e.raw_os_error();
                    let remaining = MAX_PROBE_RETRY_BUDGET.saturating_sub(start.elapsed());
                    #[cfg(windows)]
                    let transient = matches!(os_error, Some(5 | 32 | 33));
                    #[cfg(not(windows))]
                    let transient = false;
                    if transient
                        && file_kind == "db_sidecar"
                        && !remaining.is_zero()
                        && let Some(delay) = delays.next()
                    {
                        last = Some((dir_kind, os_error));
                        sleep(delay.min(remaining));
                        if start.elapsed() < MAX_PROBE_RETRY_BUDGET {
                            continue 'round;
                        }
                    }
                    let elapsed_ms = start.elapsed().as_millis() as u64;
                    tracing::warn!(
                        stage = "db_probe",
                        dir_kind,
                        file_kind,
                        attempts,
                        os_error,
                        io_kind = io_kind_str(e.kind()),
                        elapsed_ms,
                        "database path probe failed"
                    );
                    let msg =
                        format!("db_probe ({dir_kind}/{file_kind}) failed (os error {os_error:?})");
                    return Err(io::Error::new(e.kind(), msg).into());
                }
            }
        }
        if let Some((dir_kind, os_error)) = last {
            tracing::warn!(
                stage = "db_probe",
                dir_kind,
                file_kind = "db_sidecar",
                attempts,
                os_error,
                elapsed_ms = start.elapsed().as_millis() as u64,
                "transient sidecar probe recovered"
            );
        }
        return match found {
            [true, true] => Err(E::Conflict("Ambiguous task database layout".into())),
            [true, false] => Ok(ResolvedDb::Existing(db(dirs[0]))),
            [false, true] => Ok(ResolvedDb::Existing(db(dirs[1]))),
            [false, false] => Ok(ResolvedDb::AbsentDefault(db(dirs[0]))),
        };
    }
}

pub(super) fn artifact_dir(db: &Path, name: &str, create: bool) -> Result<Option<Dir>> {
    let zone = db
        .parent()
        .ok_or_else(|| io::Error::other("missing task state directory"))?;
    let repo = zone
        .parent()
        .ok_or_else(|| io::Error::other("missing workspace"))?;
    let root = Dir::open_ambient_dir(repo, ambient_authority())?;
    let state = root.open_dir_nofollow(
        zone.file_name()
            .ok_or_else(|| io::Error::other("invalid task state directory"))?,
    )?;
    plain(&zone.join(name))?;
    if create
        && let Err(e) = state.create_dir(name)
        && e.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(e.into());
    }
    match state.open_dir_nofollow(name) {
        Ok(d) => Ok(Some(d)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn regular(dir: &Dir, name: &str) -> Result<bool> {
    let meta = match dir.symlink_metadata(name) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    #[cfg(windows)]
    let redirect = cap_std::fs::MetadataExt::file_attributes(&meta) & 0x400 != 0;
    #[cfg(not(windows))]
    let redirect = meta.is_symlink();
    if redirect {
        return Err(E::Forbidden("Task artifact contains a redirect".into()));
    }
    if !meta.is_file() {
        return Err(E::Forbidden("Task artifact must be a regular file".into()));
    }
    Ok(true)
}

pub(super) fn read_clean(db: &Path, task_id: &SafeId) -> Result<String> {
    let Some(dir) = artifact_dir(db, "logs", false)? else {
        return Ok(String::new());
    };
    let name = format!("{task_id}.log");
    if !regular(&dir, &name)? {
        return Ok(String::new());
    }
    let mut opts = OpenOptions::new();
    opts.read(true).follow(FollowSymlinks::No);
    #[cfg(unix)]
    cap_fs_ext::OpenOptionsExt::custom_flags(&mut opts, libc::O_NONBLOCK);
    let mut file = dir.open_with(&name, &opts)?;
    let meta = file.metadata()?;
    if !meta.is_file() || cap_fs_ext::MetadataExt::nlink(&meta) != 1 {
        return Err(E::Forbidden(
            "Task log must be a single-link regular file".into(),
        ));
    }
    let start = meta.len().saturating_sub(MAX_READ_LOG_BYTES);
    file.seek(SeekFrom::Start(start))?;
    let mut raw = Vec::new();
    file.take(meta.len().min(MAX_READ_LOG_BYTES))
        .read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw);
    if start == 0 {
        // Python's short text-file read translates CR as well as CRLF before ANSI cleaning.
        return Ok(strip_ansi(&text.replace("\r\n", "\n").replace('\r', "\n")));
    }
    let tail = text
        .split_once('\n')
        .map_or(text.as_ref(), |(_, tail)| tail);
    Ok(format!("{TRUNCATED_HEADER}{}", strip_ansi(tail)))
}

pub(super) fn delete_artifacts(db: &Path, task_id: &SafeId) -> Result<()> {
    if let Some(logs) = artifact_dir(db, "logs", false)? {
        let name = format!("{task_id}.log");
        if regular(&logs, &name)? {
            logs.remove_file(name)?;
        }
    }
    if let Ok(Some(prompts)) = artifact_dir(db, "prompts", false) {
        let name = format!("{task_id}.md");
        if regular(&prompts, &name).unwrap_or(false) {
            let _ = prompts.remove_file(name);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    type Test = std::result::Result<(), Box<dyn std::error::Error>>;
    #[test]
    fn both_roots_and_databases_fail_without_retry() -> Test {
        let temp = tempfile::tempdir()?;
        for name in [
            ".harness",
            ".lockbay",
            ".harness/blackboard.db",
            ".lockbay/blackboard.db",
        ] {
            let result = resolve_with(
                temp.path(),
                |path| {
                    if path == temp.path().join(name) {
                        Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "private-token",
                        ))
                    } else {
                        path.symlink_metadata()
                    }
                },
                |_| panic!("unexpected retry"),
            );
            assert!(
                matches!(result,Err(E::Io(e)) if e.kind()==io::ErrorKind::PermissionDenied && !e.to_string().contains("private-token"))
            );
        }
        Ok(())
    }
    #[test]
    fn final_pass_controls_layout() -> Test {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let h = root.join(".harness/blackboard.db");
        let l = root.join(".lockbay/blackboard.db");
        fs::create_dir(root.join(".harness"))?;
        fs::create_dir(root.join(".lockbay"))?;
        assert_eq!(db_path(root)?, h);
        assert_eq!(existing_db_path(root)?, None);
        let sample = |new: &Path| {
            resolve_with(
                root,
                |path| {
                    if path.ends_with(".lockbay/blackboard.db-journal") {
                        fs::write(new, [])?;
                    }
                    path.symlink_metadata()
                },
                |_| panic!("unexpected retry"),
            )
        };
        assert!(matches!(sample(&l),Ok(ResolvedDb::Existing(p)) if p==l));
        assert_eq!(existing_db_path(root)?, Some(l.clone()));
        assert!(matches!(sample(&h), Err(E::Conflict(_))));
        assert!(matches!(db_path(root), Err(E::Conflict(_))));
        fs::remove_file(l)?;
        assert_eq!(existing_db_path(root)?, Some(h));
        let outside = tempfile::tempdir()?;
        let link = root.join(".lockbay");
        fs::remove_dir(&link)?;
        let result = resolve_with(
            root,
            |path| {
                if path.ends_with(".lockbay/blackboard.db-journal") {
                    #[cfg(windows)]
                    junction::create(outside.path(), &link)?;
                    #[cfg(unix)]
                    std::os::unix::fs::symlink(outside.path(), &link)?;
                }
                path.symlink_metadata()
            },
            |_| panic!("unexpected retry"),
        );
        assert!(matches!(result, Err(E::Forbidden(_))));
        assert!(matches!(existing_db_path(root), Err(E::Forbidden(_))));
        #[cfg(windows)]
        fs::remove_dir(link)?;
        #[cfg(unix)]
        fs::remove_file(link)?;
        Ok(())
    }
    #[cfg(windows)]
    #[test]
    fn shared_sidecar_budget_and_recovery() -> Test {
        use std::cell::RefCell;
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let db = root.join(".harness/blackboard.db");
        fs::create_dir(root.join(".harness"))?;
        fs::write(&db, [])?;
        let mut codes = [5, 32, 33].into_iter();
        let mut rounds = 0;
        let recovered = resolve_with(
            root,
            |p| {
                if p == root.join(".harness") {
                    rounds += 1;
                }
                if p.ends_with("blackboard.db-wal")
                    && let Some(code) = codes.next()
                {
                    if code == 33 {
                        fs::remove_file(&db)?;
                    }
                    return Err(io::Error::from_raw_os_error(code));
                }
                p.symlink_metadata()
            },
            |_| {},
        );
        assert_eq!(rounds, 5);
        assert!(matches!(recovered,Ok(ResolvedDb::AbsentDefault(p)) if p==db));
        let mut hits = 0;
        let delays = RefCell::new(Vec::new());
        let result = resolve_with(
            root,
            |p| {
                if p.ends_with(
                    [".harness/blackboard.db-wal", ".lockbay/blackboard.db-shm"][hits % 2],
                ) {
                    hits += 1;
                    return Err(io::Error::from_raw_os_error(5));
                }
                p.symlink_metadata()
            },
            |d| delays.borrow_mut().push(d.as_millis()),
        );
        assert_eq!(hits, 6);
        assert_eq!(delays.into_inner(), [10, 20, 40, 80, 120]);
        assert!(matches!(result,Err(E::Io(e)) if e.kind()==io::ErrorKind::PermissionDenied));
        Ok(())
    }
}
