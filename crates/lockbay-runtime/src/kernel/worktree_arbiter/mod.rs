mod checks;
pub(super) use checks::{admitted, physical};
mod merge;
mod proof;
mod remove;
mod wire;
use super::{
    AgentOsKernel, WorktreeOwner,
    gc_worktree::{repo_workspace, snapshot, snapshot_at},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::existing_db_path, map_board_err},
};
use lockbay_store::WorktreeRecordState as State;
use std::{path::Path, sync::MutexGuard};
impl super::service::KernelInner {
    pub(super) fn lock_worktree_arbiter(&self) -> Result<MutexGuard<'_, ()>> {
        self.worktree_arbiter
            .lock()
            .map_err(|_| E::Conflict("worktree arbiter poisoned".into()))
    }
}
pub use wire::{TeardownRequest, TeardownResponse};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    Merge,
    Manual,
    Gc,
}
impl Action {
    pub(super) fn admits(self, state: State, terminal_goal: bool, due: bool) -> bool {
        use State::*;
        match state {
            SnapshotReady => self == Self::Merge && !terminal_goal,
            ConflictRetained => match self {
                Self::Merge => !terminal_goal,
                Self::Manual => terminal_goal,
                Self::Gc => due,
            },
            FailedRetained | CrashRetained | CancelledRetained => {
                self == Self::Manual || (self == Self::Gc && due)
            }
            GcEligible => self != Self::Merge,
            Prepared | Running | Merging | Merged | TearingDown | Removed | Unresolved => false,
        }
    }
}

pub(super) struct WorktreeProvisioner<'a> {
    kernel: &'a AgentOsKernel,
    root: &'a Path,
    lease: Option<u64>,
    _guard: MutexGuard<'a, ()>,
}
impl<'a> WorktreeProvisioner<'a> {
    pub(super) fn acquire(
        kernel: &'a AgentOsKernel,
        root: &'a Path,
        ws: &str,
        lease: Option<u64>,
    ) -> Result<Self> {
        if repo_workspace(root)? != ws {
            return Err(E::Conflict("workspace mismatch".into()));
        }
        let guard = kernel.inner.lock_worktree_arbiter()?;
        let this = Self {
            kernel,
            root,
            lease,
            _guard: guard,
        };
        this.check_lease(ws)?;
        Ok(this)
    }
    fn check_lease(&self, ws: &str) -> Result<()> {
        if self.kernel.inner.is_shutting_down() {
            return Err(E::Conflict("daemon shutting down".into()));
        }
        if let Some(generation) = self.lease
            && (self.kernel.inner.lease_for(ws)? != generation
                || !self
                    .kernel
                    .inner
                    .reconcile_gate
                    .is_reconciled(ws, generation))
        {
            return Err(E::Conflict("stale or unreconciled workspace lease".into()));
        }
        Ok(())
    }
}

impl AgentOsKernel {
    pub fn classify_worktree_owner(
        &self,
        workspace_id: &str,
        worktree_id: &str,
    ) -> Result<WorktreeOwner> {
        let root = self
            .inner
            .workspace_leases
            .lock()
            .map_err(|_| E::Conflict("workspace lease table poisoned".into()))?
            .get(workspace_id)
            .map(|entry| entry.1.clone())
            .ok_or_else(|| E::Conflict("no workspace lease".into()))?;
        self.classify_worktree_owner_at(&root, workspace_id, worktree_id)
    }
    pub fn classify_worktree_owner_at(
        &self,
        root: &Path,
        workspace_id: &str,
        worktree_id: &str,
    ) -> Result<WorktreeOwner> {
        if repo_workspace(root)? != workspace_id {
            return Err(E::Conflict("workspace mismatch".into()));
        }
        let Some(db) = existing_db_path(root)? else {
            return Ok(WorktreeOwner::Unknown);
        };
        Ok(snapshot_at(&db)?
            .worktree_owner(workspace_id, worktree_id)
            .map_err(map_board_err)?
            .0)
    }
    /// Checks manual terminal occupancy under the caller's outer worktree guard.
    pub fn prepare_worktree_teardown(
        &self,
        root: &Path,
        terminals: &crate::manual::Terminals,
        id: &lockbay_core::SafeId,
        request: TeardownRequest,
    ) -> Result<TeardownResponse> {
        if terminals.is_closed() {
            return Err(E::Conflict("workspace session closed".into()));
        }
        terminals.ensure_worktree_idle(id)?;
        self.teardown_worktree(root, &repo_workspace(root)?, id.as_str(), request)
    }
    /// For callers that already verified terminal occupancy. HTTP should use prepare_worktree_teardown.
    pub fn teardown_worktree(
        &self,
        root: &Path,
        workspace_id: &str,
        worktree_id: &str,
        request: TeardownRequest,
    ) -> Result<TeardownResponse> {
        request.validate()?;
        let lease = self.inner.lease_for(workspace_id)?;
        self.inner
            .reconcile_gate
            .wait_until_ready(workspace_id, lease)?;
        let provisioner = WorktreeProvisioner::acquire(self, root, workspace_id, Some(lease))?;
        let Some(db) = existing_db_path(root)? else {
            return Err(E::Conflict("unknown worktree".into()));
        };
        let (owner, row) = snapshot_at(&db)?
            .worktree_owner(workspace_id, worktree_id)
            .map_err(map_board_err)?;
        if owner != WorktreeOwner::KernelManaged {
            return Err(E::Conflict(format!("cannot teardown {owner:?} worktree")));
        }
        provisioner.manual(
            row.ok_or_else(|| E::Conflict("missing worktree".into()))?,
            request,
        )
    }
}
