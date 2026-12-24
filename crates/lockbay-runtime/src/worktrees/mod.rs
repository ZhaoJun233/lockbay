mod detached;
mod diff;
mod execution;
mod git;
mod graft;
mod history;
mod hooks;
mod outcome;
mod snapshot;
pub use detached::with_detached;
pub use hooks::{
    DetachedState, NodeEnvGraftHook, PrepareContext, PrepareOperation, PrepareReceipt,
    WorktreePrepareHook, default_prepare_hooks,
};
pub use outcome::{MergeFailure, MergeReport, MergeState};
mod inventory;
pub(crate) use inventory::inventory;
mod layout;
mod manifest;
mod manual;
mod merge;
mod ownership;
mod pointers;
mod prunable;
mod recovery;
mod tasks;
pub use tasks::Removal;
mod teardown;
mod wire;
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::SafeId;
use std::path::{Path, PathBuf};
pub use wire::{Diff, DiffFile, Merged, Removed};
pub(crate) fn exclude_runtime(repo: &Path) -> Result<()> {
    if repo.join(".git").exists() {
        graft::exclude_at(repo, &[])?;
    }
    Ok(())
}

pub struct Worktree {
    repo: PathBuf,
    path: PathBuf,
    zone: &'static str,
    id: SafeId,
}

impl Worktree {
    pub fn locate(repo: &Path, id: &SafeId) -> Result<Self> {
        let repo = dunce::canonicalize(repo)?;
        let mut found = None;
        for zone in [".lockbay", ".harness"] {
            let t = Self {
                path: repo.join(zone).join("worktrees").join(id.to_string()),
                repo: repo.clone(),
                zone,
                id: id.clone(),
            };
            for p in [
                repo.join(zone),
                repo.join(zone).join("worktrees"),
                repo.join(zone).join("env-links"),
            ] {
                layout::plain(&p)?;
            }
            if layout::exists(&t.path)? || layout::exists(&t.manifest_path())? {
                if found.is_some() {
                    return Err(E::Conflict(format!("Ambiguous worktree layout: {id}")));
                }
                found = Some(t);
            }
        }
        if let Some(t) = found {
            return Ok(t);
        }
        // New worktrees use .lockbay; an existing legacy branch is never claimed as new.
        let mut t = Self {
            path: repo.join(".lockbay").join("worktrees").join(id.to_string()),
            repo,
            zone: ".lockbay",
            id: id.clone(),
        };
        if t.repo.join(".git").exists()
            && git::run(
                &t.repo,
                &[
                    "show-ref",
                    "--verify",
                    "--quiet",
                    &format!("refs/heads/harness/{id}"),
                ],
            )?
            .status
            .success()
        {
            t.zone = ".harness";
            t.path = t
                .repo
                .join(".harness")
                .join("worktrees")
                .join(id.to_string());
        }
        Ok(t)
    }
    fn prefix(&self) -> &'static str {
        if self.zone == ".harness" {
            "harness"
        } else {
            "lockbay"
        }
    }
    fn branch(&self) -> String {
        format!("{}/{}", self.prefix(), self.id)
    }
    fn reference(&self) -> String {
        format!("refs/heads/{}", self.branch())
    }
    fn manifest_path(&self) -> PathBuf {
        self.repo
            .join(self.zone)
            .join("env-links")
            .join(format!("{}.json", self.id))
    }
    fn require(&self) -> Result<()> {
        if !layout::exists(&self.path)? {
            return Err(E::Missing(format!("Worktree not found: {}", self.id)));
        }
        ownership::active(self, false)?;
        Ok(())
    }

    pub(crate) fn file_scope(&self) -> Result<(PathBuf, Vec<String>)> {
        self.require()?;
        Ok((
            self.path.clone(),
            manifest::exclusions(self, manifest::load(self)?.as_ref())?,
        ))
    }

    pub fn create(&self, base: Option<&str>) -> Result<()> {
        self.create_with_hooks(base, default_prepare_hooks())
    }
    pub fn diff(&self) -> Result<Diff> {
        self.require()?;
        diff::read(self)
    }
    pub fn merge(&self) -> Result<Merged> {
        self.merge_with_hooks(None, default_prepare_hooks())
            .map(|r| r.merged)
            .map_err(Into::into)
    }
    pub fn remove(&self) -> Result<(Removed, Vec<serde_json::Value>)> {
        self.prepare_remove()?.publish()
    }

    pub(crate) fn remove_for_retry(&self) -> Result<()> {
        let _guard = tasks::Tasks::guard(self, false)?;
        teardown::remove(self)
    }

    pub(crate) fn has_owned_artifact(repo: &Path, id: &SafeId) -> Result<bool> {
        let t = Self::locate(repo, id)?;
        if layout::exists(&t.path)? || layout::exists(&t.manifest_path())? {
            return Ok(true);
        }
        if !t.repo.join(".git").exists() {
            return Ok(false);
        }
        Ok(ownership::branch_oid(&t)?.is_some() || ownership::registration(&t)?.found)
    }

    pub(crate) fn validate_parent_inheritable(
        repo: &Path,
        task_id: &str,
        snapshot: Option<&str>,
        worktree_id: Option<&str>,
    ) -> Result<()> {
        let Some(snap) = snapshot.filter(|s| !s.is_empty()) else {
            return Err(E::Conflict(format!(
                "Parent task '{task_id}' lacks a verified completion snapshot"
            )));
        };
        let rev = format!("{snap}^{{commit}}");
        if !git::oid(snap)
            || !git::run(
                repo,
                &["rev-parse", "--verify", "--quiet", "--end-of-options", &rev],
            )?
            .status
            .success()
        {
            return Err(E::Conflict(format!(
                "Parent task '{task_id}' snapshot commit '{snap}' is missing"
            )));
        }
        if git::run(repo, &["merge-base", "--is-ancestor", snap, "HEAD"])?
            .status
            .success()
        {
            return Ok(());
        }
        if let Some(wt_id) = worktree_id.filter(|s| !s.is_empty()) {
            for prefix in ["harness", "lockbay"] {
                let branch_ref = format!("refs/heads/{prefix}/{wt_id}");
                if git::run(repo, &["rev-parse", "--verify", "--quiet", &branch_ref])?
                    .status
                    .success()
                    && git::run(repo, &["merge-base", "--is-ancestor", snap, &branch_ref])?
                        .status
                        .success()
                {
                    return Ok(());
                }
            }
        }
        Err(E::Conflict(format!(
            "Parent task '{task_id}' has unmerged changes whose worktree branch is missing"
        )))
    }
}
