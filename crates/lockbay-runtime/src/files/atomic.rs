use super::{
    Edit, Files, Written,
    sandbox::{lines, mtime, nofollow, pinned_dir, target},
};
use crate::artifacts::{ArtifactError as E, Result};
use cap_fs_ext::MetadataExt;
use cap_std::fs::{Dir, OpenOptions};
use lockbay_core::{ConfinedRelPath, content_etag};
use std::{
    ffi::OsStr,
    io::{Read, Write},
    path::Path,
    time::Duration,
};

#[cfg(windows)]
#[path = "win_commit.rs"]
mod win_commit;

const MAX: usize = 1_048_576;

struct Temp<'a> {
    dir: &'a Dir,
    name: String,
}
impl Drop for Temp<'_> {
    fn drop(&mut self) {
        if !self.name.is_empty() {
            let _ = self.dir.remove_file(&self.name);
        }
    }
}

fn commit_options(edit: &Edit) -> OpenOptions {
    #[cfg(windows)]
    if !edit.force_overwrite {
        use cap_fs_ext::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            DELETE, FILE_GENERIC_READ, FILE_SHARE_READ, FILE_WRITE_DATA,
        };
        // Exclude both in-place writes and replacement of the validated directory entry.
        let mut options = nofollow();
        options
            .access_mode(FILE_GENERIC_READ | FILE_WRITE_DATA | DELETE)
            .share_mode(FILE_SHARE_READ);
        return options;
    }
    #[cfg(not(windows))]
    let _ = edit;
    nofollow()
}

fn check(
    dir: &Dir,
    name: &OsStr,
    path: &ConfinedRelPath,
    edit: &Edit,
    options: &OpenOptions,
) -> Result<(cap_std::fs::File, cap_std::fs::Permissions)> {
    let file = dir.open_with(name, options).map_err(|e| {
        if e.kind() == std::io::ErrorKind::PermissionDenied {
            E::Forbidden(format!("Permission denied: {path}"))
        } else {
            E::Io(e)
        }
    })?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(E::Invalid(format!("Not a regular file: {path}")));
    }
    if meta.permissions().readonly() {
        return Err(E::Forbidden("File is read-only".into()));
    }
    #[cfg(unix)]
    {
        let mut access = nofollow();
        access.write(true);
        dir.open_with(name, &access)
            .map_err(|_| E::Forbidden("File is read-only".into()))?;
    }
    let mut current = Vec::new();
    (&file).take(MAX as u64 + 1).read_to_end(&mut current)?;
    if current.len() > MAX {
        return Err(E::Invalid(format!(
            "File exceeds maximum editable size of {MAX} bytes"
        )));
    }
    if current.contains(&0) || std::str::from_utf8(&current).is_err() {
        return Err(E::Invalid(format!("Cannot write to binary file: {path}")));
    }
    if !edit.force_overwrite && edit.expected_etag.as_deref() != Some(&content_etag(&current)) {
        return Err(E::Conflict(
            "File was modified on disk; reload or force overwrite".into(),
        ));
    }
    Ok((file, meta.permissions()))
}

pub(super) fn write(scope: &Files, path: &ConfinedRelPath, edit: &Edit) -> Result<Written> {
    if path.as_str().is_empty() {
        return Err(E::Invalid("File path must not be empty".into()));
    }
    if path.is_sensitive() {
        return Err(E::Forbidden(
            "Writing to sensitive files is forbidden".into(),
        ));
    }
    if scope.grafted(path) {
        return Err(E::Forbidden(
            "Writing to grafted worktree files is forbidden".into(),
        ));
    }
    let rel = Path::new(path.as_str());
    let parent = rel.parent().unwrap_or(Path::new(""));
    let name = rel
        .file_name()
        .ok_or_else(|| E::Invalid("File path must not be empty".into()))?;
    let mut cursor = scope.root.clone();
    for part in rel.components() {
        cursor.push(part);
        if std::fs::symlink_metadata(&cursor).is_ok_and(|m| super::sandbox::pointer(&m)) {
            return Err(E::Forbidden("Writing through symlinks is forbidden".into()));
        }
    }
    let t = target(scope, path, false)?;
    if t.linked || t.sensitive {
        return Err(E::Forbidden("Writing through symlinks is forbidden".into()));
    }
    if !t.meta.is_file() {
        return Err(E::Invalid(format!("Not a regular file: {path}")));
    }
    if edit.content.contains('\0') {
        return Err(E::Invalid(
            "Binary NUL byte is not allowed in content".into(),
        ));
    }
    if edit.content.len() > MAX {
        return Err(E::Invalid(format!(
            "Payload exceeds maximum write size of {MAX} bytes"
        )));
    }
    let dir = pinned_dir(&scope.dir, parent)?;
    let id = dir.dir_metadata()?;
    let (_, permissions) = check(&dir, name, path, edit, &nofollow())?;
    let tmp = format!(".lockbay-edit-{}.tmp", uuid::Uuid::new_v4());
    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use cap_fs_ext::OpenOptionsExt;
        opts.mode(0o600);
    }
    #[cfg(windows)]
    if !edit.force_overwrite {
        use cap_fs_ext::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            DELETE, FILE_GENERIC_WRITE, FILE_SHARE_READ,
        };
        opts.access_mode(FILE_GENERIC_WRITE | DELETE)
            .share_mode(FILE_SHARE_READ);
    }
    let created = dir.open_with(&tmp, &opts)?;
    let mut tmp = Temp {
        dir: &dir,
        name: tmp,
    };
    let mut file = created;
    file.write_all(edit.content.as_bytes())?;
    file.set_permissions(permissions)?;
    file.sync_all()?;
    let file = file.into_std();
    let stamp = mtime(file.metadata()?.modified()?)?;
    #[cfg(not(windows))]
    drop(file);
    #[cfg(windows)]
    let prepared = (!edit.force_overwrite).then_some(file);
    for delay in [Some(20), Some(30), Some(50), Some(60), Some(80), None] {
        let again = pinned_dir(&scope.dir, parent)?.dir_metadata()?;
        if (id.dev(), id.ino()) != (again.dev(), again.ino()) {
            return Err(E::Conflict(
                "Workspace directory changed during save".into(),
            ));
        }
        let commit =
            check(&dir, name, path, edit, &commit_options(edit)).and_then(|(_guard, _)| {
                #[cfg(windows)]
                if let Some(file) = &prepared {
                    return win_commit::publish(&dir, name, _guard, file);
                }
                dir.rename(&tmp.name, &dir, name).map_err(E::Io)
            });
        match commit {
            Ok(()) => {
                tmp.name.clear();
                break;
            }
            Err(E::Io(err)) if cfg!(windows) && matches!(err.raw_os_error(), Some(5 | 32 | 33)) => {
                let Some(ms) = delay else {
                    return Err(E::Conflict(format!(
                        "File is temporarily locked; retry saving: {path}"
                    )));
                };
                std::thread::sleep(Duration::from_millis(ms));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(Written {
        rel_path: path.to_string(),
        worktree_id: scope.worktree.clone(),
        size: edit.content.len() as u64,
        line_count: lines(&edit.content).count(),
        etag: content_etag(edit.content.as_bytes()),
        mtime_ns: stamp,
    })
}
