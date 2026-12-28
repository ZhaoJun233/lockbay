use super::{Worktree, git};
use crate::artifacts::{ArtifactError as E, Result};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub(super) fn link(meta: &fs::Metadata) -> bool {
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

pub(super) fn exists(p: &Path) -> Result<bool> {
    match p.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn plain(p: &Path) -> Result<()> {
    match p.symlink_metadata() {
        Ok(m) if link(&m) => Err(E::Conflict(format!(
            "Worktree path '{}' contains a redirect",
            p.display()
        ))),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn guard(t: &Worktree) -> Result<PathBuf> {
    for p in [
        t.repo.clone(),
        t.repo.join(t.zone),
        t.repo.join(t.zone).join("worktrees"),
        t.path.clone(),
        t.path.join(".git"),
        t.repo.join(t.zone).join("env-links"),
        t.manifest_path(),
    ] {
        plain(&p)?;
    }
    let paths = git::text(
        &t.repo,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--show-toplevel",
            "--git-common-dir",
        ],
    )?;
    let mut lines = paths.lines();
    let (Some(top), Some(common), None) = (lines.next(), lines.next(), lines.next()) else {
        return Err(E::Conflict("Invalid Git workspace paths".into()));
    };
    if dunce::canonicalize(top)? != t.repo {
        return Err(E::Conflict("Workspace root changed".into()));
    }
    Ok(dunce::canonicalize(common)?)
}

fn marker(parent: &Path, raw: &str) -> PathBuf {
    let p = Path::new(raw.trim());
    if p.is_absolute() {
        p.into()
    } else {
        parent.join(p)
    }
}

pub(super) fn backlinks(t: &Worktree, common: &Path) -> Result<bool> {
    let entry = t.path.join(".git");
    let expected = common.join("worktrees");
    plain(&expected)?;
    let read = |p: &Path| -> Result<String> {
        plain(p)?;
        let meta = p.symlink_metadata()?;
        if !meta.is_file() || meta.len() > 16384 {
            return Err(E::Conflict("Invalid gitdir marker".into()));
        }
        Ok(fs::read_to_string(p)?)
    };
    let Ok(raw) = read(&entry) else {
        return Ok(false);
    };
    let Some(line) = raw.trim_end_matches(['\r', '\n']).strip_prefix("gitdir: ") else {
        return Ok(false);
    };
    let admin = marker(&t.path, line);
    plain(&admin)?;
    let Ok(admin) = dunce::canonicalize(admin) else {
        return Ok(false);
    };
    if admin.parent() != Some(expected.as_path()) {
        return Ok(false);
    }
    let Ok(back) = read(&admin.join("gitdir")) else {
        return Ok(false);
    };
    Ok(dunce::canonicalize(marker(&admin, &back)).is_ok_and(|p| p == entry))
}
