use crate::file_lock::FileLock;
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, OpenOptions},
};
use std::{io, path::Path};

/// Shares the Python sidecar's OS lock; an isolated daemon data-dir is not a workspace lock.
pub struct WorkspaceLease {
    _file: FileLock,
    root: same_file::Handle,
}
impl WorkspaceLease {
    pub fn acquire(root: &Path) -> io::Result<Self> {
        let dir = Dir::open_ambient_dir(root, ambient_authority())?;
        match dir.create_dir(".harness") {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
            _ => (),
        }
        let state = dir.open_dir_nofollow(".harness")?;
        let mut opts = OpenOptions::new();
        opts.read(true)
            .write(true)
            .create(true)
            .follow(FollowSymlinks::No);
        let file = state.open_with("workspace.lock", &opts)?.into_std();
        let file = FileLock::acquire(file).map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => io::ErrorKind::WouldBlock.into(),
            std::fs::TryLockError::Error(e) => e,
        })?;
        Ok(Self {
            _file: file,
            root: same_file::Handle::from_file(dir.into_std_file())?,
        })
    }
    pub fn still_at(&self, path: &Path) -> bool {
        same_file::Handle::from_path(path).is_ok_and(|current| current == self.root)
    }
}
