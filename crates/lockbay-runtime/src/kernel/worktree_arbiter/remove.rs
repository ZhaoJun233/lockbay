use super::{
    Action, State, TeardownRequest, TeardownResponse, WorktreeProvisioner, admitted, physical,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::{
        gc_worktree::snapshot,
        worktree_archive::{Step, TransitionFields, apply_step, now_utc_rfc3339},
    },
    tasks::{logs::db_path, map_board_err},
};
use lockbay_store::{BoardError, WorktreeRecord, worktree_records::WorktreeReservation};

impl WorktreeProvisioner<'_> {
    pub(super) fn manual(
        &self,
        row: WorktreeRecord,
        request: TeardownRequest,
    ) -> Result<TeardownResponse> {
        let operation = request.operation_id;
        let same = row.operation_id.as_deref() == Some(&operation);
        let already_removed = row.state == State::Removed && same;
        let now = now_utc_rfc3339()?;
        let result = match row.state {
            State::Removed if same => row,
            State::TearingDown if same => {
                if self.busy(&row)?
                    || !admitted(&snapshot(self.root)?, self.root, &row, Action::Manual)?
                    || physical(self.root, &row)?.1
                {
                    return Err(E::Conflict("teardown still in progress".into()));
                }
                self.check_lease(&row.workspace_id)?;
                self.finish(&row, State::Removed, None, &now)?
            }
            State::Merging if same => return Err(E::Conflict("merge still in progress".into())),
            _ if row.revision != request.expected_revision => {
                return Err(E::Conflict("stale worktree revision".into()));
            }
            _ => {
                self.remove(&row, Action::Manual, &operation, &now)?
                    .ok_or_else(|| {
                        E::Conflict(format!(
                            "cannot teardown worktree in {}",
                            row.state.as_str()
                        ))
                    })?
                    .0
            }
        };
        Ok(TeardownResponse {
            worktree_id: result.worktree_id,
            state: result.state.as_str(),
            revision: result.revision,
            operation_id: operation,
            already_removed,
        })
    }

    pub(in crate::kernel) fn remove(
        &self,
        row: &WorktreeRecord,
        action: Action,
        operation: &str,
        now: &str,
    ) -> Result<Option<(WorktreeRecord, bool)>> {
        if !action.admits(row.state, true, true) || self.busy(row)? {
            return Ok(None);
        }
        let goal = row
            .goal_id
            .as_deref()
            .ok_or_else(|| E::Conflict("missing worktree goal".into()))?
            .parse()
            .map_err(|_| E::Conflict("invalid worktree goal".into()))?;
        let lock = self.kernel.inner.coord.cleanup_lock(&goal);
        let _guard = lock
            .lock()
            .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
        if !admitted(&snapshot(self.root)?, self.root, row, action)? {
            return Ok(None);
        }
        let (tree, present) = physical(self.root, row)?;
        if !present && action == Action::Manual {
            return Err(E::Conflict("worktree absent before teardown".into()));
        }
        if self.busy(row)? {
            return Ok(None);
        }
        let reservation = self
            .kernel
            .inner
            .with_board(&db_path(self.root)?, |board| {
                board
                    .reserve_worktree(row, operation, now, |b| {
                        self.check_lease(&row.workspace_id)
                            .map_err(|e| BoardError::Conflict(e.to_string()))?;
                        if !admitted(b, self.root, row, action)
                            .map_err(|e| BoardError::Conflict(e.to_string()))?
                        {
                            return Err(BoardError::Conflict("worktree no longer eligible".into()));
                        }
                        Ok(())
                    })
                    .map_err(map_board_err)
            })?;
        let tearing = match reservation {
            WorktreeReservation::Claimed(row) => row,
            WorktreeReservation::Existing(_) => {
                return Err(E::Conflict("teardown already reserved".into()));
            }
        };
        if tearing.state != State::TearingDown
            || tearing.revision != row.revision + 1
            || tearing.operation_id.as_deref() != Some(operation)
        {
            return Err(E::Conflict("reservation changed".into()));
        }
        let outcome = self.check_lease(&row.workspace_id).and_then(|_| {
            if self.busy(row)? {
                return Err(E::Conflict("worktree became busy".into()));
            }
            {
                let b = snapshot(self.root)?;
                let (owner, current) = b
                    .worktree_owner(&row.workspace_id, &row.worktree_id)
                    .map_err(map_board_err)?;
                if owner != super::WorktreeOwner::KernelManaged
                    || current.as_ref() != Some(&tearing)
                    || !admitted(&b, self.root, row, action)?
                {
                    return Err(E::Conflict("worktree reservation no longer safe".into()));
                }
            }
            if present {
                tree.remove_for_retry()
            } else {
                Ok(())
            }
        });
        if let Err(error) = outcome {
            return Err(
                match self.finish(&tearing, row.state, Some(&error.to_string()), now) {
                    Ok(_) => error,
                    Err(archive) => E::Conflict(format!("{error}; archive failed: {archive}")),
                },
            );
        }
        Ok(Some((
            self.finish(&tearing, State::Removed, None, now)?,
            present,
        )))
    }

    fn finish(
        &self,
        row: &WorktreeRecord,
        next: State,
        error: Option<&str>,
        now: &str,
    ) -> Result<WorktreeRecord> {
        self.kernel.inner.with_board(&db_path(self.root)?, |board| {
            apply_step(
                board,
                row,
                &Step {
                    next,
                    allowed_from: &[State::TearingDown],
                    expected_revision: Some(row.revision),
                    fields: TransitionFields {
                        last_error: error,
                        operation_id: row.operation_id.as_deref(),
                        ..Default::default()
                    },
                },
                now,
            )
        })
    }
}
