use super::{Action, WorktreeOwner, WorktreeProvisioner, admitted, physical, snapshot};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::ProcessClaims,
    tasks::{logs::db_path, map_board_err},
    worktrees::Worktree,
};
use lockbay_core::{PermissionMode, ProcessId, ProcessKind};
use lockbay_store::BoardError;

impl WorktreeProvisioner<'_> {
    pub(in crate::kernel) fn prepare_merge(
        &self,
        claims: &ProcessClaims,
        pid: &ProcessId,
        oid: &str,
        now: &str,
    ) -> Result<(Worktree, lockbay_store::WorktreeRecord)> {
        let ws = &claims.workspace_id;
        let (owner, row) = snapshot(self.root)?
            .worktree_owner(ws, pid.as_str())
            .map_err(map_board_err)?;
        let row = row.ok_or_else(|| E::Conflict("missing merge reservation candidate".into()))?;
        if owner != WorktreeOwner::KernelManaged
            || !Action::Merge.admits(row.state, false, false)
            || row.snapshot_oid.as_deref() != Some(oid)
            || self.busy(&row)?
        {
            return Err(E::Conflict("worktree unavailable for merge".into()));
        }
        let (tree, true) = physical(self.root, &row)? else {
            return Err(E::Conflict("missing merge worktree".into()));
        };
        let operation = format!("merge-{}", uuid::Uuid::new_v4());
        let reserved = self
            .kernel
            .inner
            .with_board(&db_path(self.root)?, |board| {
                board
                    .reserve_worktree_merge(&row, &operation, now, |b| {
                        let worker = b
                            .get_process(pid)?
                            .ok_or_else(|| BoardError::Conflict("missing worker".into()))?;
                        let goal = b
                            .get_goal(&claims.goal_id)?
                            .ok_or_else(|| BoardError::Conflict("missing goal".into()))?;
                        self.check_lease(ws)
                            .map_err(|e| BoardError::Conflict(e.to_string()))?;
                        if worker.kind != ProcessKind::Worker
                            || worker.goal_id != claims.goal_id
                            || worker.snapshot_commit.as_deref() != Some(oid)
                            || goal.permission_mode == PermissionMode::Ask
                            || !admitted(b, self.root, &row, Action::Merge)
                                .map_err(|e| BoardError::Conflict(e.to_string()))?
                        {
                            return Err(BoardError::Conflict("merge admission changed".into()));
                        }
                        Ok(())
                    })
                    .map_err(map_board_err)
            })?;
        Ok((tree, reserved))
    }
}
