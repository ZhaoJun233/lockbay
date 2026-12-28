#![cfg(windows)]

use lockbay_core::content_etag;
use lockbay_runtime::{
    ArtifactError,
    files::{Edit, Files},
};
use std::{
    error::Error,
    fs,
    io::Write,
    os::windows::fs::OpenOptionsExt,
    path::Path,
    thread,
    time::{Duration, Instant},
};
use tempfile::tempdir;

type Test = Result<(), Box<dyn Error>>;
fn has_prefix(p: &Path, prefix: &str) -> std::io::Result<bool> {
    for entry in p.read_dir()? {
        if entry?.file_name().to_string_lossy().starts_with(prefix) {
            return Ok(true);
        }
    }
    Ok(false)
}
fn has_temp(p: &Path) -> std::io::Result<bool> {
    has_prefix(p, ".lockbay-edit-")
}

#[test]
fn long_path_with_a_short_workspace_root() -> Test {
    let dir = tempdir()?;
    let name = format!("{}Note.txt", "directory/".repeat(30));
    let target = dir.path().join(&name);
    fs::create_dir_all(target.parent().ok_or("missing parent")?)?;
    fs::write(&target, "old")?;
    Files::open(dir.path(), None)?.write(&name.parse()?, &edit())?;
    assert_eq!(fs::read(target)?, b"new");
    Ok(())
}

#[test]
fn independent_atomic_save() -> Test {
    const CHILD: &str = "LOCKBAY_RENAME_TEST_DIR";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = Path::new(&root);
        // Exactly one external commit, no retries or fallback writes.
        fs::rename(root.join("prepared.txt"), root.join("note.txt"))?;
        return Ok(());
    }
    let dir = tempdir()?;
    let root = dir.path();
    let target = root.join("note.txt");
    fs::write(&target, "old")?;
    fs::write(root.join("prepared.txt"), "external")?;
    let files = Files::open(root, None)?;
    let path = "note.txt".parse()?;
    // Pin final validation behind a writable handle that permits external rename.
    let writer = fs::OpenOptions::new()
        .write(true)
        .share_mode(7)
        .open(&target)?;
    let result = thread::scope(|scope| -> Result<_, Box<dyn Error>> {
        let save = scope.spawn(|| files.write(&path, &edit()));
        let start = Instant::now();
        while !has_temp(root)? {
            assert!(!save.is_finished() && start.elapsed() < Duration::from_secs(5));
            thread::yield_now();
        }
        let status = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "independent_atomic_save"])
            .env(CHILD, root)
            .status()?;
        assert!(status.success());
        drop(writer);
        Ok(save.join().map_err(|_| "save thread panicked")?)
    })?;
    assert!(
        matches!(result, Err(ArtifactError::Conflict(ref s)) if s.contains("modified on disk"))
    );
    assert_eq!(fs::read(target)?, b"external");
    assert!(!has_temp(root)? && !has_prefix(root, ".lockbay-bak-")?);
    Ok(())
}
fn edit() -> Edit {
    Edit {
        content: "new".into(),
        force_overwrite: false,
        expected_etag: Some(content_etag(b"old")),
    }
}

#[test]
fn win32_lock_exhaustion_is_a_conflict_and_leaves_no_temporary_file() -> Test {
    let dir = tempdir()?;
    let target = dir.path().join("note");
    fs::write(&target, "old")?;
    let guard = fs::OpenOptions::new()
        .read(true)
        .share_mode(3)
        .open(&target)?;
    let files = Files::open(dir.path(), None)?;
    let result = files.write(&"note".parse()?, &edit());
    assert!(
        matches!(result,Err(ArtifactError::Conflict(ref msg)) if msg.contains("temporarily locked"))
    );
    drop(guard);
    assert_eq!(fs::read(target)?, b"old");
    assert!(!has_temp(dir.path())?);
    Ok(())
}

#[test]
fn writable_handle_must_close_before_the_final_etag_check() -> Test {
    let dir = tempdir()?;
    let root = dir.path().to_owned();
    let target = root.join("note");
    let files = Files::open(&root, None)?;
    let path = "note".parse()?;
    for delay_us in (19_000..=23_000).step_by(400) {
        fs::write(&target, "old")?;
        // Allow rename but keep write access, so a read-only recheck alone can commit too early.
        let mut writer = fs::OpenOptions::new()
            .write(true)
            .share_mode(7)
            .open(&target)?;
        let result = thread::scope(|scope| -> Result<_, Box<dyn Error>> {
            let save = scope.spawn(|| files.write(&path, &edit()));
            let start = Instant::now();
            while !has_temp(&root)? {
                assert!(!save.is_finished(), "save completed while writer was open");
                assert!(start.elapsed() < Duration::from_secs(5));
                thread::yield_now();
            }
            thread::sleep(Duration::from_micros(delay_us));
            writer.write_all(b"external")?;
            drop(writer);
            Ok(save.join().map_err(|_| "save thread panicked")?)
        })?;
        assert!(
            matches!(result, Err(ArtifactError::Conflict(ref s)) if s.contains("modified on disk"))
        );
        assert_eq!(fs::read(&target)?, b"external");
        assert!(!has_temp(&root)?);
    }
    Ok(())
}

#[test]
fn retry_revalidates_disk_bytes_and_can_complete_after_handle_release() -> Test {
    for external_edit in [false, true] {
        let dir = tempdir()?;
        let root = dir.path().to_owned();
        let target = root.join("note");
        fs::write(&target, "old")?;
        let guard = fs::OpenOptions::new()
            .read(true)
            .share_mode(3)
            .open(&target)?;
        let watch = root.clone();
        let changed = target.clone();
        let releaser = thread::spawn(move || -> std::io::Result<()> {
            let start = Instant::now();
            while !has_temp(&watch)? && start.elapsed() < Duration::from_secs(5) {
                thread::sleep(Duration::from_millis(1));
            }
            thread::sleep(Duration::from_millis(30));
            if external_edit {
                fs::write(changed, "external")?;
            }
            drop(guard);
            Ok(())
        });
        let result = Files::open(&root, None)?.write(&"note".parse()?, &edit());
        releaser.join().map_err(|_| "writer thread panicked")??;
        if external_edit {
            assert!(
                matches!(result,Err(ArtifactError::Conflict(ref s)) if s.contains("modified on disk"))
            );
            assert_eq!(fs::read(target)?, b"external");
        } else {
            assert_eq!(result?.etag, content_etag(b"new"));
            assert_eq!(fs::read(target)?, b"new");
        }
        assert!(!has_temp(&root)?);
    }
    Ok(())
}
