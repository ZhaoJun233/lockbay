use super::{ProcessLogLimits, is_reparse, retry};
use crate::artifacts::{ArtifactError as E, Result};
use std::{
    fs, io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

fn read_dir_safe(dir: &Path) -> Result<Vec<fs::DirEntry>> {
    match retry(|| fs::read_dir(dir)) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(E::Io(err)),
        Ok(entries) => entries.map(|entry| entry.map_err(E::Io)).collect(),
    }
}

fn walk_logs(dir: &Path, out: &mut Vec<(PathBuf, SystemTime, u64)>) -> Result<()> {
    for entry in read_dir_safe(dir)? {
        let path = entry.path();
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_symlink() {
            continue;
        }
        if kind.is_dir() {
            walk_logs(&path, out)?;
            continue;
        }
        if path.extension().and_then(|ext| ext.to_str()) != Some("log") {
            continue;
        }
        if let Ok(meta) = retry(|| fs::symlink_metadata(&path))
            && meta.is_file()
            && !meta.is_symlink()
            && !is_reparse(&meta)
        {
            out.push((path, meta.modified().unwrap_or(UNIX_EPOCH), meta.len()));
        }
    }
    Ok(())
}

pub(in crate::kernel::process_log) fn collect_logs(
    root: &Path,
) -> Result<Vec<(PathBuf, SystemTime, u64)>> {
    let mut out = Vec::new();
    walk_logs(root, &mut out)?;
    out.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    Ok(out)
}

fn evict_sorted(
    logs: &[(PathBuf, SystemTime, u64)],
    keep: Option<&Path>,
    cap: usize,
    mut total: u64,
) {
    if total <= cap as u64 {
        return;
    }
    for (path, _, len) in logs {
        if total <= cap as u64 {
            break;
        }
        if keep.is_some_and(|keep| keep == path.as_path()) {
            continue;
        }
        if retry(|| fs::remove_file(path)).is_ok() {
            total = total.saturating_sub(*len);
        }
    }
}

pub(in crate::kernel::process_log) fn evict_logs(
    dir: &Path,
    keep: Option<&Path>,
    cap: usize,
) -> Result<()> {
    let logs = collect_logs(dir)?;
    let total: u64 = logs.iter().map(|(_, _, len)| *len).sum();
    evict_sorted(&logs, keep, cap, total);
    Ok(())
}

pub(in crate::kernel::process_log) fn enforce_goal(
    dir: &Path,
    keep: Option<&Path>,
    limits: &ProcessLogLimits,
) -> Result<()> {
    evict_logs(dir, keep, limits.max_goal_bytes)
}

pub(in crate::kernel::process_log) fn enforce_global(
    root: &Path,
    keep: Option<&Path>,
    limits: &ProcessLogLimits,
    purge_expired: bool,
) -> Result<()> {
    let mut logs = collect_logs(root)?;
    let mut total = 0u64;
    if purge_expired {
        let now = SystemTime::now();
        logs.retain(|(path, modified, len)| {
            if now
                .duration_since(*modified)
                .is_ok_and(|age| age > limits.ttl)
            {
                let _ = retry(|| fs::remove_file(path));
                false
            } else {
                total = total.saturating_add(*len);
                true
            }
        });
    } else {
        total = logs.iter().map(|(_, _, len)| *len).sum();
    }
    evict_sorted(&logs, keep, limits.max_total_bytes, total);
    Ok(())
}
