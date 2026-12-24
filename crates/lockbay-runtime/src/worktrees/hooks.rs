use super::{
    Worktree, git, graft,
    manifest::{self, Manifest},
    ownership,
};
use crate::artifacts::{ArtifactError as E, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PrepareOperation {
    Install,
    Snapshot,
    Merge { snapshot_oid: Option<String> },
}

pub struct PrepareContext<'a> {
    pub(super) tree: &'a Worktree,
    pub(super) baseline: Manifest,
    pub(super) original: Option<Manifest>,
    identity: same_file::Handle,
    branch: Option<String>,
    pub(super) recovery_blocked: std::cell::Cell<bool>,
    pub(super) operation: PrepareOperation,
}
impl<'a> PrepareContext<'a> {
    pub fn new(tree: &'a Worktree, operation: PrepareOperation) -> Result<Self> {
        let branch = ownership::active(tree, true)?.branch;
        let original = manifest::load_checked(tree)?;
        if original.is_none() && operation == PrepareOperation::Snapshot {
            return Err(E::Conflict("Task worktree manifest missing".into()));
        }
        let mut baseline = original.clone().unwrap_or(Manifest {
            links_known: false,
            ..Default::default()
        });
        if baseline.base_commit.is_empty() {
            baseline.base_commit = git::checked_oid(&tree.path, "HEAD")?;
        }
        Ok(Self {
            tree,
            baseline,
            original,
            operation,
            branch,
            recovery_blocked: false.into(),
            identity: same_file::Handle::from_path(&tree.path)?,
        })
    }
    pub fn path(&self) -> &Path {
        &self.tree.path
    }
    pub fn repo(&self) -> &Path {
        &self.tree.repo
    }
    pub fn operation(&self) -> &PrepareOperation {
        &self.operation
    }
    pub fn base_commit(&self) -> &str {
        &self.baseline.base_commit
    }
    pub(super) fn verify(&self, expected: Option<&Manifest>) -> Result<()> {
        if ownership::active(self.tree, true)?.branch != self.branch
            || self.identity != same_file::Handle::from_path(self.path())?
            || manifest::load_checked(self.tree)?.as_ref() != expected
        {
            return Err(E::Conflict("Worktree identity or manifest changed".into()));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrepareReceipt {
    pub hook_id: String,
    /// Stored in the manifest. Keep secrets out of this field.
    pub data: String,
}
#[derive(Default)]
pub struct DetachedState {
    pub data: String,
    pub(super) files: Vec<String>,
    pub(super) link: bool,
}
impl DetachedState {
    pub fn new(data: String) -> Self {
        Self {
            data,
            ..Default::default()
        }
    }
}

/// Detach must undo its own partial changes before returning an error.
pub trait WorktreePrepareHook: Send + Sync {
    fn id(&self) -> &'static str;
    fn install(&self, ctx: &PrepareContext) -> Result<PrepareReceipt>;
    fn detach(&self, ctx: &PrepareContext, receipt: &PrepareReceipt) -> Result<DetachedState>;
    fn restore(&self, ctx: &PrepareContext, detached: &DetachedState) -> Result<()>;
}

pub struct NodeEnvGraftHook;
impl WorktreePrepareHook for NodeEnvGraftHook {
    fn id(&self) -> &'static str {
        "node-env"
    }
    fn install(&self, ctx: &PrepareContext) -> Result<PrepareReceipt> {
        ctx.verify(ctx.original.as_ref())?;
        graft::install(ctx.tree, ctx.base_commit())?;
        Ok(PrepareReceipt {
            hook_id: self.id().into(),
            data: String::new(),
        })
    }
    fn detach(&self, ctx: &PrepareContext, receipt: &PrepareReceipt) -> Result<DetachedState> {
        if receipt.hook_id != self.id() {
            return Err(E::Conflict("Wrong graft receipt".into()));
        }
        let current = manifest::load_checked(ctx.tree)?;
        ctx.verify(current.as_ref())?;
        graft::detach_env(ctx, current.as_ref())
    }
    fn restore(&self, ctx: &PrepareContext, detached: &DetachedState) -> Result<()> {
        ctx.verify(manifest::load_checked(ctx.tree)?.as_ref())?;
        if detached.link
            && let Err(e) = super::layout::plain(&ctx.repo().join("node_modules"))
        {
            ctx.recovery_blocked.set(true);
            return Err(e);
        }
        if detached.link && super::layout::exists(&ctx.path().join("node_modules"))? {
            ctx.recovery_blocked.set(true);
            return Err(E::Conflict("Graft destination changed".into()));
        }
        for name in &detached.files {
            if let Err(e) = super::layout::plain(&ctx.repo().join(name)) {
                ctx.recovery_blocked.set(true);
                return Err(e);
            }
            if super::layout::exists(&ctx.path().join(name))? {
                ctx.recovery_blocked.set(true);
                return Err(E::Conflict(format!("Graft destination changed: {name}")));
            }
        }
        graft::restore(ctx.tree, detached)
    }
}
pub fn default_prepare_hooks() -> &'static [&'static dyn WorktreePrepareHook] {
    &[&NodeEnvGraftHook]
}

pub(super) fn validate(hooks: &[&dyn WorktreePrepareHook]) -> Result<()> {
    let mut ids = std::collections::HashSet::new();
    if hooks.is_empty()
        || hooks
            .iter()
            .any(|h| h.id().is_empty() || !ids.insert(h.id()))
    {
        return Err(E::Invalid(
            "Prepare hooks require nonempty, unique IDs".into(),
        ));
    }
    Ok(())
}
pub(super) fn install(
    tree: &Worktree,
    base: &str,
    hooks: &[&dyn WorktreePrepareHook],
) -> Result<()> {
    let mut ctx = PrepareContext::new(tree, PrepareOperation::Install)?;
    ctx.baseline.base_commit = base.into();
    let mut receipts = Vec::new();
    for hook in hooks {
        ownership::active(tree, true)?;
        let receipt = hook.install(&ctx)?;
        if receipt.hook_id != hook.id() {
            return Err(E::Invalid("Wrong prepare receipt".into()));
        }
        receipts.push(receipt);
    }
    ownership::active(tree, true)?;
    let mut m = match manifest::load_checked(tree)? {
        Some(m) => m,
        None => {
            graft::exclude_at(&tree.repo, &[])?;
            Manifest {
                worktree_id: tree.id.to_string(),
                base_commit: base.into(),
                branch_owned: true,
                ..Default::default()
            }
        }
    };
    m.receipts = receipts;
    manifest::save(tree, &m)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hooks_must_be_unique_and_legacy_defaults_are_stable() {
        let hooks = default_prepare_hooks();
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0].id(), "node-env");
        assert!(validate(hooks).is_ok());
        assert!(validate(&[hooks[0], hooks[0]]).is_err());
    }
}
