use super::{Worktree, git, layout};
use crate::artifacts::{ArtifactError as E, Result};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, OpenOptions},
};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Read, Write},
    path::Path,
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub(super) struct Manifest {
    pub worktree_id: String,
    pub base_commit: String,
    pub links: Vec<String>,
    pub copied_files: Vec<String>,
    pub branch_owned: bool,
    pub teardown_oid: String,
    pub links_known: bool,
    pub receipts: Vec<super::PrepareReceipt>,
    pub pending: Option<super::detached::Pending>,
}
impl Default for Manifest {
    fn default() -> Self {
        Self {
            worktree_id: String::new(),
            base_commit: String::new(),
            links: vec![],
            copied_files: vec![],
            branch_owned: false,
            teardown_oid: String::new(),
            links_known: true,
            receipts: Vec::new(),
            pending: None,
        }
    }
}

fn directory(t: &Worktree, create: bool) -> Result<Dir> {
    let root = Dir::open_ambient_dir(&t.repo, ambient_authority())?;
    let zone = root.open_dir_nofollow(t.zone)?;
    if create {
        match zone.create_dir("env-links") {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e.into()),
            _ => (),
        }
    }
    Ok(zone.open_dir_nofollow("env-links")?)
}

fn safe_entry(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && !s.contains(['/', '\\', '*', '?', '[', ']', ':', '\n', '\r', '\0'])
        && !s.ends_with(['.', ' '])
        && !matches!(
            s.to_ascii_lowercase().as_str(),
            ".git" | ".harness" | ".lockbay"
        )
}

pub(super) fn load(t: &Worktree) -> Result<Option<Manifest>> {
    read_manifest(t, true)
}
pub(super) fn load_checked(t: &Worktree) -> Result<Option<Manifest>> {
    read_manifest(t, false)
}
fn read_manifest(t: &Worktree, legacy: bool) -> Result<Option<Manifest>> {
    if !layout::exists(&t.manifest_path())? {
        return Ok(None);
    }
    let dir = directory(t, false)?;
    let mut opts = OpenOptions::new();
    opts.read(true).follow(FollowSymlinks::No);
    let f = dir.open_with(format!("{}.json", t.id), &opts)?;
    if !f.metadata()?.is_file() || f.metadata()?.len() > 65536 {
        return Err(E::Conflict("Invalid environment manifest".into()));
    }
    let mut raw = Vec::new();
    f.take(65537).read_to_end(&mut raw)?;
    // A truncated legacy manifest carries no ownership evidence. Discover local grafts
    // conservatively; in particular it cannot authorize deletion of a leftover ref.
    let m: Manifest = match serde_json::from_slice(&raw) {
        Ok(m) => m,
        Err(_) if legacy => Manifest {
            links_known: false,
            ..Default::default()
        },
        Err(e) => return Err(E::Conflict(format!("Invalid environment manifest: {e}"))),
    };
    if (!m.worktree_id.is_empty() && m.worktree_id != t.id.to_string())
        || (!m.base_commit.is_empty() && !git::oid(&m.base_commit))
        || (!m.teardown_oid.is_empty() && !git::oid(&m.teardown_oid))
        || !m.links.iter().chain(&m.copied_files).all(|s| safe_entry(s))
    {
        return Err(E::Conflict("Invalid environment manifest".into()));
    }
    Ok(Some(m))
}

pub(super) fn save(t: &Worktree, m: &Manifest) -> Result<()> {
    let dir = directory(t, true)?;
    let name = format!(".{}.tmp", uuid::Uuid::new_v4());
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    let mut file = dir.open_with(&name, &opts)?;
    let result = (|| -> Result<()> {
        let bytes = serde_json::to_vec(m).map_err(io::Error::other)?;
        if bytes.len() > 65536 {
            return Err(E::Conflict("Environment manifest too large".into()));
        }
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        dir.rename(&name, &dir, format!("{}.json", t.id))?;
        Ok(())
    })();
    if let Err(primary) = &result
        && let Err(e) = dir.remove_file(&name)
    {
        return Err(E::Conflict(format!("{primary}; manifest cleanup: {e}")));
    }
    result
}

pub(super) fn erase(t: &Worktree) -> Result<()> {
    if layout::exists(&t.manifest_path())? {
        directory(t, false)?.remove_file(format!("{}.json", t.id))?;
    }
    Ok(())
}

pub(super) fn exclusions(t: &Worktree, m: Option<&Manifest>) -> Result<Vec<String>> {
    if let Some(m) = m.filter(|m| m.links_known) {
        return Ok(m.links.iter().chain(&m.copied_files).cloned().collect());
    }
    let mut names = vec!["node_modules".into()];
    for e in Path::new(&t.path).read_dir()? {
        let e = e?;
        if let Some(name) = e.file_name().to_str()
            && lockbay_core::private_env(name)
        {
            names.push(name.into());
        }
    }
    Ok(names)
}
