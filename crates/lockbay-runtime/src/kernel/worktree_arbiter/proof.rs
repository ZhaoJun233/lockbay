use crate::{
    artifacts::{ArtifactError as E, Result},
    git_exec::{self, GitPolicy},
};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, OpenOptions},
};
use lockbay_store::WorktreeRecord;
use serde::Deserialize;
use std::{io::Read, path::Path, process::Command, time::Duration};

#[derive(Deserialize)]
struct Manifest {
    worktree_id: String,
    base_commit: String,
    branch_owned: bool,
    #[serde(default)]
    teardown_oid: String,
}

fn proof(root: &Path, row: &WorktreeRecord) -> Result<Manifest> {
    let folder = Dir::open_ambient_dir(root, ambient_authority())?
        .open_dir_nofollow(".lockbay")?
        .open_dir_nofollow("env-links")?;
    let mut opts = OpenOptions::new();
    opts.read(true).follow(FollowSymlinks::No);
    let file = folder
        .open_with(format!("{}.json", row.worktree_id), &opts)
        .map_err(|e| E::Conflict(format!("worktree manifest unavailable: {e}")))?;
    if !file.metadata()?.is_file() || file.metadata()?.len() > 65536 {
        return Err(E::Conflict("invalid worktree manifest".into()));
    }
    let m: Manifest = serde_json::from_reader(file.take(65537))
        .map_err(|e| E::Conflict(format!("invalid worktree manifest: {e}")))?;
    if !m.branch_owned
        || m.worktree_id != row.worktree_id
        || !crate::kernel::review_bundle::is_valid_sha40(&m.base_commit)
        || row
            .base_oid
            .as_ref()
            .is_some_and(|base| base != &m.base_commit)
    {
        return Err(E::Conflict("worktree manifest mismatch".into()));
    }
    Ok(m)
}

pub(super) fn verify(root: &Path, path: &Path, row: &WorktreeRecord, head: &str) -> Result<()> {
    let m = proof(root, row)?;
    if (!m.teardown_oid.is_empty() && m.teardown_oid != head)
        || row
            .snapshot_oid
            .as_deref()
            .is_some_and(|snapshot| snapshot != head)
    {
        return Err(E::Conflict("worktree snapshot changed".into()));
    }
    let mut git = Command::new("git");
    git.current_dir(root)
        .env_clear()
        .envs(crate::child_env::inherited())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .args(["worktree", "list", "--porcelain", "-z"]);
    let out = git_exec::run(
        &mut git,
        GitPolicy {
            timeout: Duration::from_secs(10),
            stdout_limit: 16 * 1024 * 1024,
            stderr_limit: 1024,
            truncate_stdout: false,
            cancel: Some(git_exec::shutdown_flag()),
        },
    )
    .map_err(|err| E::Conflict(format!("git worktree lookup failed: {err:?}")))?;
    let listing = std::str::from_utf8(&out.stdout)
        .map_err(|_| E::Conflict("invalid Git registration".into()))?;
    let branch = format!("branch refs/heads/{}", row.branch);
    let oid = format!("HEAD {head}");
    if out.status.success()
        && out.stderr.is_empty()
        && listing.split("\0\0").any(|record| {
            let mut fields = record.split('\0');
            fields
                .next()
                .and_then(|field| field.strip_prefix("worktree "))
                .is_some_and(|name| Path::new(name) == path)
                && fields.clone().any(|f| f == oid)
                && fields.clone().any(|f| f == branch)
                && !fields.any(|f| f.starts_with("locked") || f.starts_with("prunable"))
        })
    {
        return Ok(());
    }
    Err(E::Conflict(
        "unverified Git worktree registration or branch OID".into(),
    ))
}
