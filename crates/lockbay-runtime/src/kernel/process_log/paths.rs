use super::{ProcessLogBinding, ProcessLogLimits, ProcessLogStore, StoreState};
use crate::artifacts::{ArtifactError as E, Result};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

static FILE_LOCKS: [Mutex<()>; 32] = [const { Mutex::new(()) }; 32];
static DIR_LOCK: Mutex<()> = Mutex::new(());

pub(super) fn is_reparse(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        meta.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    {
        let _ = meta;
        false
    }
}

fn require_existing_dir(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(E::Io(err)),
        Ok(meta) if meta.is_symlink() || is_reparse(&meta) || !meta.is_dir() => {
            Err(E::Forbidden("unsafe process log directory".into()))
        }
        Ok(_) => Ok(true),
    }
}

fn ensure_private(dir: &Path) -> Result<()> {
    if require_existing_dir(dir)? {
        return Ok(());
    }
    let _guard = DIR_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if require_existing_dir(dir)? {
        return Ok(());
    }
    crate::personal::ensure_private_dir(dir).map_err(E::Io)
}

pub(super) fn lock_for(path: &Path) -> MutexGuard<'static, ()> {
    let mut hash = 0u32;
    for byte in path.as_os_str().to_string_lossy().bytes() {
        hash = hash.wrapping_mul(31).wrapping_add(u32::from(byte));
    }
    FILE_LOCKS[(hash as usize) % FILE_LOCKS.len()]
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

impl ProcessLogStore {
    pub fn new(data_dir: &Path) -> Result<Self> {
        Self::with_limits(data_dir, ProcessLogLimits::default())
    }

    pub fn with_limits(data_dir: &Path, limits: ProcessLogLimits) -> Result<Self> {
        let root = data_dir.join("process-logs");
        ensure_private(&root)?;
        Ok(Self {
            root,
            limits,
            state: Arc::new(Mutex::new(StoreState::default())),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(super) fn target_path(
        &self,
        binding: &ProcessLogBinding,
        create: bool,
    ) -> Result<Option<(PathBuf, PathBuf)>> {
        let ws_dir = self.root.join(&binding.workspace_id);
        let goal_dir = ws_dir.join(&binding.goal_id);
        if create {
            for dir in [&self.root, &ws_dir, &goal_dir] {
                ensure_private(dir)?;
            }
        } else {
            for dir in [&self.root, &ws_dir, &goal_dir] {
                if !require_existing_dir(dir)? {
                    return Ok(None);
                }
            }
        }
        let target = goal_dir.join(format!("{}.log", binding.process_id));
        match fs::symlink_metadata(&target) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if create {
                    Ok(Some((goal_dir, target)))
                } else {
                    Ok(None)
                }
            }
            Err(err) => Err(E::Io(err)),
            Ok(meta) if meta.is_symlink() || is_reparse(&meta) || !meta.is_file() => {
                Err(E::Forbidden("unsafe process log path".into()))
            }
            Ok(_) => Ok(Some((goal_dir, target))),
        }
    }
}
