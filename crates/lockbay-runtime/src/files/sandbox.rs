use super::Files;
use crate::artifacts::{ArtifactError as E, Result};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};
use lockbay_core::ConfinedRelPath;
use std::{
    fs, io,
    path::{Component, Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) fn pointer(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        meta.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    {
        meta.is_symlink()
    }
}

pub(super) fn pinned_dir(dir: &Dir, rel: &Path) -> io::Result<Dir> {
    let mut pinned = dir.try_clone()?;
    for c in rel.components() {
        let Component::Normal(name) = c else {
            return Err(io::Error::other("non-normal path"));
        };
        pinned = pinned.open_dir_nofollow(name)?;
    }
    Ok(pinned)
}

pub(super) fn nofollow() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).follow(FollowSymlinks::No);
    #[cfg(unix)]
    {
        use cap_fs_ext::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    options
}

pub(super) struct Target {
    pub relative: PathBuf,
    pub meta: fs::Metadata,
    pub linked: bool,
    pub sensitive: bool,
}

pub(super) fn target(scope: &Files, path: &ConfinedRelPath, directory: bool) -> Result<Target> {
    let kind = if directory { "Directory" } else { "File" };
    let raw = Path::new(path.as_str());
    let mut cursor = scope.root.clone();
    let mut linked = false;
    for part in raw.components() {
        cursor.push(part);
        if let Ok(m) = fs::symlink_metadata(&cursor) {
            linked |= pointer(&m);
        }
    }
    if raw.as_os_str().is_empty() && !directory {
        return Err(E::Missing(format!("File not found: {path}")));
    }
    let resolved = dunce::canonicalize(&cursor).map_err(|e| match e.kind() {
        io::ErrorKind::NotFound => E::Missing(format!("{kind} not found: {path}")),
        io::ErrorKind::PermissionDenied => E::Forbidden(format!("Permission denied: {path}")),
        _ => E::Missing(format!("Invalid path: {path}")),
    })?;
    let relative = resolved.strip_prefix(&scope.root);
    // A long Windows child keeps its verbatim prefix even when its short root
    // was simplified. Compare the same canonical ancestor, never re-open the root.
    #[cfg(windows)]
    let relative = relative.or_else(|err| {
        let ancestor = resolved
            .ancestors()
            .find(|p| dunce::simplified(p) == scope.root)
            .ok_or(err)?;
        resolved.strip_prefix(ancestor)
    });
    let relative = relative
        .map_err(|_| E::Forbidden("Path escapes workspace root".into()))?
        .to_owned();
    let checked: ConfinedRelPath = relative
        .to_str()
        .ok_or_else(|| E::Invalid("Invalid UTF-8 path".into()))?
        .parse()?;
    let meta = fs::metadata(resolved)?;
    Ok(Target {
        relative,
        meta,
        linked,
        sensitive: path.is_sensitive() || checked.is_sensitive(),
    })
}

pub(super) fn mtime(value: SystemTime) -> Result<i64> {
    let ns = match value.duration_since(UNIX_EPOCH) {
        Ok(d) => i128::try_from(d.as_nanos()),
        Err(e) => i128::try_from(e.duration().as_nanos()).map(|n| -n),
    }
    .map_err(io::Error::other)?;
    Ok(i64::try_from(ns).map_err(io::Error::other)?)
}

pub(crate) fn lines(text: &str) -> impl Iterator<Item = &str> {
    // Python str.splitlines: CRLF is one break, Unicode line separators are breaks too.
    let mut rest = text;
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let index = rest.find([
            '\n', '\r', '\u{b}', '\u{c}', '\u{1c}', '\u{1d}', '\u{1e}', '\u{85}', '\u{2028}',
            '\u{2029}',
        ]);
        let (line, tail) = rest.split_at(index.unwrap_or(rest.len()));
        rest = tail
            .strip_prefix("\r\n")
            .or_else(|| tail.get(tail.chars().next()?.len_utf8()..))
            .unwrap_or("");
        Some(line)
    })
}
