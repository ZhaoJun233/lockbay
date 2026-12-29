use super::{Presence, SnapshotStep::*, Step};
use std::{
    fs::File,
    io::{self, ErrorKind, Read, Write},
    path::{Path, PathBuf},
    time::Instant,
};

use crate::Blackboard;
use rusqlite::{Connection, OpenFlags};

pub(super) fn open(
    path: &Path,
    dir: Option<tempfile::TempDir>,
    deadline: Instant,
) -> Step<Blackboard> {
    if Instant::now() >= deadline {
        return Ok(Changed);
    }
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let cap = if dir.is_some() { 500 } else { 5000 };
    let busy_ms = deadline
        .saturating_duration_since(Instant::now())
        .as_millis()
        .min(cap);
    if busy_ms == 0 {
        return Ok(Changed);
    }
    conn.execute_batch(&format!("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON; PRAGMA busy_timeout={busy_ms}; BEGIN DEFERRED;"))?;
    if Instant::now() >= deadline {
        return Ok(Changed);
    }
    crate::migration::check_reader(&conn)?;
    Ok(Ready(Blackboard {
        conn,
        _temp_dir: dir,
    }))
}

fn source_error<T>(e: io::Error, side: bool) -> Step<T> {
    if side && e.kind() == ErrorKind::NotFound {
        return Ok(Changed);
    }
    #[cfg(windows)]
    if matches!(e.raw_os_error(), Some(32 | 33)) || (side && e.raw_os_error() == Some(5)) {
        return Ok(Retry(e.into()));
    }
    Err(e.into())
}

fn regular(path: &Path, side: bool, deadline: Instant) -> Step<bool> {
    if Instant::now() >= deadline {
        return Ok(Changed);
    }
    let meta = match path.symlink_metadata() {
        Ok(m) => m,
        Err(e) if side && e.kind() == ErrorKind::NotFound => return Ok(Ready(false)),
        Err(e) => return source_error(e, side),
    };
    #[cfg(windows)]
    let redirect = std::os::windows::fs::MetadataExt::file_attributes(&meta) & 0x400 != 0;
    #[cfg(not(windows))]
    let redirect = meta.is_symlink();
    if redirect || !meta.is_file() {
        return Err(
            io::Error::new(ErrorKind::InvalidInput, "unexpected blackboard file type").into(),
        );
    }
    Ok(Ready(true))
}

pub(super) fn validate_source(path: &Path, deadline: Instant) -> Step<()> {
    ready!(regular(path, false, deadline));
    Ok(Ready(()))
}
fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}
pub(super) fn sidecar_presence_step(path: &Path, deadline: Instant) -> Step<Presence> {
    let probe = |suffix| regular(&sidecar(path, suffix), true, deadline);
    Ok(Ready((ready!(probe("-wal")), ready!(probe("-shm")))))
}

fn transfer(mut input: impl Read, mut output: impl Write, side: bool) -> Step<()> {
    let mut buf = [0; 32 * 1024];
    loop {
        match input.read(&mut buf) {
            Ok(0) => return Ok(Ready(())),
            Ok(n) => output.write_all(&buf[..n])?,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return source_error(e, side),
        }
    }
}
fn copy_file(source: &Path, target: &Path, side: bool, deadline: Instant) -> Step<()> {
    if Instant::now() >= deadline {
        return Ok(Changed);
    }
    let input = match File::open(source) {
        Ok(file) => file,
        Err(e) => return source_error(e, side),
    };
    transfer(input, File::create(target)?, side)
}

pub(super) fn isolated_copy(
    path: &Path,
    include: Presence,
    deadline: Instant,
) -> Step<(tempfile::TempDir, PathBuf)> {
    ready!(validate_source(path, deadline));
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "missing database filename"))?;
    let dir = tempfile::TempDir::new()?;
    let copy = dir.path().join(name);
    ready!(copy_file(path, &copy, false, deadline));
    for (present, suffix) in [(include.0, "-wal"), (include.1, "-shm")] {
        if present {
            ready!(copy_file(
                &sidecar(path, suffix),
                &sidecar(&copy, suffix),
                true,
                deadline
            ));
        }
    }
    Ok(Ready((dir, copy)))
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Denied;
    impl Write for Denied {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::from_raw_os_error(32))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn source_and_destination_are_distinct() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let db = tmp.path().join("db");
        let deadline = Instant::now() + super::super::MAX_SNAPSHOT_ELAPSED;
        assert!(validate_source(&db, deadline).is_err());
        assert!(validate_source(tmp.path(), deadline).is_err());
        assert!(matches!(
            sidecar_presence_step(&db, deadline),
            Ok(Ready((false, false)))
        ));
        std::fs::create_dir(sidecar(&db, "-wal"))?;
        assert!(
            matches!(sidecar_presence_step(&db,deadline),Err(e) if e.safe_summary().io_kind==Some("invalid_input"))
        );
        assert!(matches!(copy_file(&db, &db, true, deadline), Ok(Changed)));
        assert!(copy_file(&db, &db, false, deadline).is_err());
        std::fs::write(&db, b"input")?;
        assert!(copy_file(&db, &tmp.path().join("absent/out"), true, deadline).is_err());
        assert!(
            matches!(transfer(&b"input"[..],Denied,true),Err(e) if e.safe_summary().os_error==Some(32))
        );
        for code in [5, 32, 33, 37] {
            for side in [false, true] {
                let result = source_error::<()>(io::Error::from_raw_os_error(code), side);
                if cfg!(windows) && (matches!(code, 32 | 33) || side && code == 5) {
                    assert!(matches!(result, Ok(Retry(_))));
                } else {
                    assert!(result.is_err());
                }
            }
        }
        Ok(())
    }
}
