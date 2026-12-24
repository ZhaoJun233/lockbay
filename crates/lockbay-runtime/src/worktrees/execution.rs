use super::{
    PrepareContext, PrepareOperation, Worktree, WorktreePrepareHook, default_prepare_hooks, git,
    history, hooks, layout, manifest, ownership, teardown, with_detached,
};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_store::TaskRecord;

pub(super) fn ancestor(t: &Worktree, left: &str, right: &str) -> Result<bool> {
    let output = git::run(&t.repo, &["merge-base", "--is-ancestor", left, right])?;
    match output.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(E::Git(format!(
            "Cannot verify commit ancestry: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))),
    }
}
impl Worktree {
    /// Divergent parent snapshots may converge after a merge. Invalid history is terminal.
    pub(crate) fn execution_base(&self, parents: &[TaskRecord]) -> Result<Option<String>> {
        let main = git::checked_oid(&self.repo, "HEAD")?;
        let mut refs = Vec::new();
        let mut unmerged = false;
        for p in parents {
            Self::validate_parent_inheritable(
                &self.repo,
                &p.task_id,
                p.snapshot_commit.as_deref(),
                p.worktree_id.as_deref(),
            )?;
            let sha = p
                .snapshot_commit
                .as_deref()
                .ok_or_else(|| E::Conflict("Missing parent snapshot".into()))?;
            unmerged |= !ancestor(self, sha, &main)?;
            refs.push(sha);
        }
        if !unmerged {
            return Ok(Some(main));
        }
        for &tip in &refs {
            let mut covers = true;
            for &other in &refs {
                if !ancestor(self, other, tip)? {
                    covers = false;
                    break;
                }
            }
            if covers {
                history::guard_range(self, &main, tip, &[])?;
                return Ok(Some(tip.into()));
            }
        }
        Ok(None)
    }
    pub(crate) fn complete_snapshot(&self) -> Result<String> {
        self.complete_snapshot_with_hooks(default_prepare_hooks())
    }
    pub fn complete_snapshot_with_hooks(
        &self,
        hooks: &[&dyn WorktreePrepareHook],
    ) -> Result<String> {
        let ctx = PrepareContext::new(self, PrepareOperation::Snapshot)?;
        let extra = manifest::exclusions(self, Some(&ctx.baseline))?;
        with_detached(hooks, &ctx, || {
            super::snapshot::snapshot(self, &extra)?;
            history::guard(self, &extra)?;
            git::checked_oid(&self.repo, &self.reference())
        })
    }
    pub fn create_with_hooks(
        &self,
        base: Option<&str>,
        hooks: &[&dyn WorktreePrepareHook],
    ) -> Result<()> {
        hooks::validate(hooks)?;
        layout::guard(self)?;
        if layout::exists(&self.path)? {
            return Err(E::Conflict(format!("Worktree already exists: {}", self.id)));
        }
        if self.zone != ".lockbay"
            || ownership::registration(self)?.found
            || ownership::branch_oid(self)?.is_some()
            || manifest::load(self)?.is_some()
        {
            return Err(E::Conflict("Worktree or branch already exists".into()));
        }
        let commit = git::checked_oid(&self.repo, base.unwrap_or("HEAD"))?;
        teardown::init_dirs(&self.repo, self.zone)?;
        git::text(
            &self.repo,
            &[
                "worktree",
                "add",
                "-b",
                &self.branch(),
                self.path
                    .to_str()
                    .ok_or_else(|| E::Invalid("Invalid UTF-8 path".into()))?,
                &commit,
            ],
        )?;
        let result = hooks::install(self, &commit, hooks);
        if let Err(install) = result {
            let cleanup = ownership::branch_oid(self).and_then(|oid| {
                if oid.as_deref() == Some(&commit) {
                    teardown::remove(self)
                } else {
                    Err(E::Conflict("Creation branch changed".into()))
                }
            });
            return match cleanup {
                Ok(()) => Err(install),
                Err(e) => Err(E::Conflict(format!("{install}; cleanup: {e}"))),
            };
        }
        Ok(())
    }
}
