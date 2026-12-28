use super::{Worktree, git, layout};
use crate::artifacts::{ArtifactError as E, Result};
use std::path::{Path, PathBuf};

pub(super) struct Registration {
    common: PathBuf,
    pub found: bool,
    pub locked: bool,
    pub prunable: bool,
    pub branch: Option<String>,
    pub elsewhere: bool,
}

pub(super) fn registration(t: &Worktree) -> Result<Registration> {
    let mut result = Registration {
        common: layout::guard(t)?,
        found: false,
        locked: false,
        prunable: false,
        branch: None,
        elsewhere: false,
    };
    let out = git::run(&t.repo, &["worktree", "list", "--porcelain", "-z"])?;
    if !out.status.success() || !out.stderr.is_empty() {
        return Err(E::Conflict(format!(
            "Cannot safely verify worktree '{}' ownership",
            t.id
        )));
    }
    let data = std::str::from_utf8(&out.stdout)
        .map_err(|_| E::Conflict("Invalid Git worktree registration".into()))?;
    for record in data.trim_end_matches('\0').split("\0\0") {
        let mut fields = record.split('\0');
        let Some(name) = fields.next().and_then(|s| s.strip_prefix("worktree ")) else {
            return Err(E::Conflict("Invalid Git worktree registration".into()));
        };
        let mut branch = None;
        let mut locked = false;
        let mut prunable = false;
        for f in fields {
            if let Some(b) = f.strip_prefix("branch ") {
                branch = Some(b.to_owned())
            }
            locked |= f == "locked" || f.starts_with("locked ");
            prunable |= f == "prunable" || f.starts_with("prunable ");
        }
        if Path::new(name) == t.path {
            result.found = true;
            result.branch = branch;
            result.locked = locked;
            result.prunable = prunable;
        } else if branch
            .as_ref()
            .is_some_and(|b| b.eq_ignore_ascii_case(&t.reference()))
        {
            result.elsewhere = true;
        }
    }
    Ok(result)
}

pub(super) fn active(t: &Worktree, mutating: bool) -> Result<Registration> {
    let r = registration(t)?;
    if !r.found || r.prunable || r.elsewhere || (mutating && r.locked) {
        return Err(E::Conflict(format!(
            "Cannot safely verify worktree '{}' ownership",
            t.id
        )));
    }
    if r.branch.as_ref().is_some_and(|b| b != &t.reference()) {
        return Err(E::Conflict(format!(
            "Worktree '{}' points to unmanaged ref '{}'",
            t.id,
            r.branch.as_deref().unwrap_or("")
        )));
    }
    if !layout::backlinks(t, &r.common)? {
        return Err(E::Conflict(format!(
            "Worktree '{}' failed gitdir ownership check",
            t.path.display()
        )));
    }
    Ok(r)
}

pub(super) fn branch_oid(t: &Worktree) -> Result<Option<String>> {
    let target = t.reference();
    let out = git::run(
        &t.repo,
        &[
            "for-each-ref",
            "--format=%(refname)%09%(objectname)%09%(symref)",
            &format!("refs/heads/{}", t.prefix()),
        ],
    )?;
    if !out.status.success() || !out.stderr.is_empty() {
        return Err(E::Conflict(format!(
            "Failed to verify branch '{}'",
            t.branch()
        )));
    }
    let mut found = None;
    let records =
        std::str::from_utf8(&out.stdout).map_err(|_| E::Conflict("Invalid branch query".into()))?;
    for line in records.lines() {
        let mut fields = line.split('\t');
        let (Some(r), Some(oid), Some(symbolic)) = (fields.next(), fields.next(), fields.next())
        else {
            return Err(E::Conflict("Invalid branch query".into()));
        };
        if r == target {
            if !git::oid(oid) || !symbolic.is_empty() || found.is_some() {
                return Err(E::Conflict(format!(
                    "Cannot verify direct branch ref: {target}"
                )));
            }
            found = Some(oid.to_owned());
        } else if cfg!(any(windows, target_os = "macos")) && r.eq_ignore_ascii_case(&target) {
            return Err(E::Conflict(format!("Case-colliding branch exists: {r}")));
        }
    }
    if found.is_none() && layout::exists(&git::common(&t.repo)?.join(&target))? {
        return Err(E::Conflict(format!("Corrupt loose ref: {target}")));
    }
    Ok(found)
}
