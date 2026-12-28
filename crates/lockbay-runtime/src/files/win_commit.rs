use crate::artifacts::{ArtifactError as E, Result};
use cap_std::fs::{Dir, File};
use std::{
    ffi::{OsStr, c_void},
    io,
    os::windows::{ffi::OsStrExt, io::AsRawHandle},
};
use windows_sys::Win32::{
    Foundation::{HANDLE, RtlNtStatusToDosError},
    Storage::FileSystem::{
        FILE_DISPOSITION_FLAG_DELETE, FILE_DISPOSITION_FLAG_POSIX_SEMANTICS, FILE_DISPOSITION_INFO,
        FILE_DISPOSITION_INFO_EX, FileDispositionInfo, FileDispositionInfoEx,
        SetFileInformationByHandle,
    },
};

// Win32 FileRenameInfo rejects a non-null RootDirectory. The native equivalent
// accepts a pinned parent and one relative component, even for long paths.
#[link(name = "ntdll")]
unsafe extern "system" {
    fn NtSetInformationFile(
        file: HANDLE,
        status: *mut [usize; 2],
        info: *const c_void,
        len: u32,
        class: i32,
    ) -> i32;
}

#[repr(C)]
struct RenameInfo {
    replace: u32,
    root: HANDLE,
    bytes: u32,
    name: [u16; 255],
}

fn rename(file: &impl AsRawHandle, dir: &Dir, name: &OsStr) -> io::Result<()> {
    const FILE_RENAME_INFORMATION: i32 = 10;
    let mut info = RenameInfo {
        replace: 0,
        root: dir.as_raw_handle(),
        bytes: 0,
        name: [0; 255],
    };
    for (i, unit) in name.encode_wide().enumerate() {
        *info.name.get_mut(i).ok_or(io::ErrorKind::InvalidInput)? = unit;
        info.bytes += 2;
    }
    // SAFETY: both handles are live and synchronous; the native IO_STATUS_BLOCK
    // is two pointer-sized words. The bounded UTF-16 tail is counted in bytes.
    let status = unsafe {
        NtSetInformationFile(
            file.as_raw_handle(),
            &mut [0; 2],
            (&raw const info).cast(),
            size_of::<RenameInfo>() as u32,
            FILE_RENAME_INFORMATION,
        )
    };
    if status < 0 {
        // SAFETY: the conversion takes only the returned NTSTATUS value.
        return Err(io::Error::from_raw_os_error(unsafe {
            RtlNtStatusToDosError(status) as i32
        }));
    }
    Ok(())
}

fn discard(dir: &Dir, backup: &str, old: File) -> io::Result<()> {
    let ex = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    let basic = FILE_DISPOSITION_INFO { DeleteFile: true };
    // SAFETY: each class receives its matching structure and a live DELETE handle.
    unsafe {
        if SetFileInformationByHandle(
            old.as_raw_handle(),
            FileDispositionInfoEx,
            (&raw const ex).cast(),
            size_of_val(&ex) as u32,
        ) != 0
        {
            return Ok(());
        }
        if SetFileInformationByHandle(
            old.as_raw_handle(),
            FileDispositionInfo,
            (&raw const basic).cast(),
            size_of_val(&basic) as u32,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    drop(old);
    match dir.symlink_metadata(backup) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(_) => Err(io::Error::other("Backup deletion still pending")),
    }
}

pub(super) fn publish(dir: &Dir, name: &OsStr, old: File, prepared: &std::fs::File) -> Result<()> {
    let backup = format!(".lockbay-bak-{}", uuid::Uuid::new_v4());
    rename(&old, dir, OsStr::new(&backup))?;
    install(dir, name, old, &backup, prepared)
}

fn install(
    dir: &Dir,
    name: &OsStr,
    old: File,
    backup: &str,
    prepared: &std::fs::File,
) -> Result<()> {
    // Never retry after moving the original. A new occupant wins even during rollback.
    let result = rename(prepared, dir, name);
    if let Err(e) = &result
        && e.kind() != io::ErrorKind::AlreadyExists
    {
        match rename(&old, dir, name) {
            Ok(()) => return Err(io::Error::other(format!("Publish failed: {e}")).into()),
            Err(r) if r.kind() == io::ErrorKind::AlreadyExists => {}
            Err(r) => {
                return Err(io::Error::other(format!(
                    "Publish failed: {e}; rollback failed: {r}; original retained at {backup}"
                ))
                .into());
            }
        }
    }
    discard(dir, backup, old)
        .map_err(|e| io::Error::other(format!("Cannot remove {backup}: {e}")))?;
    result.map_err(|_| E::Conflict("File was modified on disk; reload or force overwrite".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::windows::fs::OpenOptionsExt};
    use windows_sys::Win32::Storage::FileSystem::{DELETE, FILE_GENERIC_WRITE};

    #[test]
    fn guard_blocks_replacement_and_install_never_clobbers_a_new_occupant() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = Dir::open_ambient_dir(root.path(), cap_std::ambient_authority())?;
        let name = OsStr::new("note.txt");
        let target = root.path().join(name);
        let external = root.path().join("external");
        let edit = super::super::Edit {
            content: "editor".into(),
            expected_etag: Some(lockbay_core::content_etag(b"old")),
            force_overwrite: false,
        };
        for collision in [false, true] {
            fs::write(&target, "old")?;
            fs::write(&external, "external")?;
            let options = super::super::commit_options(&edit);
            let old = dir.open_with(name, &options)?;
            assert!(fs::rename(&external, &target).is_err());
            rename(&old, &dir, OsStr::new("backup"))?;
            let mut opts = fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            if collision {
                fs::rename(&external, &target)?;
                opts.access_mode(FILE_GENERIC_WRITE | DELETE);
            }
            // Without DELETE, installation must fail and restore the original.
            let file = opts.open(root.path().join("prepared"))?;
            let result = install(&dir, name, old, "backup", &file);
            if collision {
                assert!(matches!(result, Err(E::Conflict(s)) if s.contains("modified on disk")));
                assert_eq!(fs::read(&target)?, b"external");
            } else {
                assert!(matches!(result, Err(E::Io(_))));
                assert_eq!(fs::read(&target)?, b"old");
            }
            assert!(!root.path().join("backup").try_exists()?);
        }
        Ok(())
    }
}
