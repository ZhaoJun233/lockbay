use std::fs::{File, TryLockError};

pub(crate) struct FileLock(File);

impl FileLock {
    pub(crate) fn acquire(file: File) -> Result<Self, TryLockError> {
        file.try_lock()?;
        Ok(Self(file))
    }

    pub(crate) fn file(&self) -> &File {
        &self.0
    }
}

#[cfg(unix)]
impl Drop for FileLock {
    fn drop(&mut self) {
        // A concurrent fork can keep the flock alive until exec even with CLOEXEC.
        if let Err(err) = self.0.unlock() {
            eprintln!("failed to release file lock: {err}");
        }
    }
}
