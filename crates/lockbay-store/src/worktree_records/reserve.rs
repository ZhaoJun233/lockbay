use super::{
    WorktreeOwner, WorktreeRecord, WorktreeRecordState as State,
    store::{immediate, require_record},
    timestamp::canonical_utc_millis,
};
use crate::{Blackboard, BoardError, StoreError};
use rusqlite::params;

#[derive(Debug, PartialEq, Eq)]
pub enum WorktreeReservation {
    Claimed(WorktreeRecord),
    Existing(WorktreeRecord),
}

impl Blackboard {
    /// Recheck ownership and the caller's process/goal predicate in the CAS transaction.
    pub fn reserve_worktree(
        &self,
        expected: &WorktreeRecord,
        operation: &str,
        now: &str,
        check: impl FnOnce(&Blackboard) -> Result<(), BoardError>,
    ) -> Result<WorktreeReservation, BoardError> {
        self.reserve(expected, (State::TearingDown, operation), now, check)
    }
    pub fn reserve_worktree_merge(
        &self,
        expected: &WorktreeRecord,
        operation: &str,
        now: &str,
        check: impl FnOnce(&Blackboard) -> Result<(), BoardError>,
    ) -> Result<WorktreeRecord, BoardError> {
        match self.reserve(expected, (State::Merging, operation), now, check)? {
            WorktreeReservation::Claimed(row) => Ok(row),
            WorktreeReservation::Existing(_) => {
                Err(BoardError::Conflict("merge already reserved".into()))
            }
        }
    }
    fn reserve(
        &self,
        expected: &WorktreeRecord,
        (target, operation): (State, &str),
        now: &str,
        check: impl FnOnce(&Blackboard) -> Result<(), BoardError>,
    ) -> Result<WorktreeReservation, BoardError> {
        if !(1..=128).contains(&operation.len())
            || !operation.bytes().all(|b| (32..=126).contains(&b))
        {
            return Err(BoardError::Validation("invalid operation_id".into()));
        }
        let now = canonical_utc_millis(now, "updated_at")?;
        let tx = immediate(&self.conn)?;
        let (ws, id) = (&expected.workspace_id, &expected.worktree_id);
        let (owner, record) = self.worktree_owner(ws, id)?;
        if owner != WorktreeOwner::KernelManaged {
            return Err(BoardError::Conflict(
                "ambiguous or unmanaged worktree".into(),
            ));
        }
        let current = record.ok_or_else(|| BoardError::Conflict("missing worktree".into()))?;
        if target == State::TearingDown
            && matches!(current.state, State::TearingDown | State::Removed)
            && current.operation_id.as_deref() == Some(operation)
        {
            return Ok(WorktreeReservation::Existing(current));
        }
        let allowed = if target == State::Merging {
            matches!(
                current.state,
                State::SnapshotReady | State::ConflictRetained
            )
        } else {
            current.state.is_retained() || current.state == State::GcEligible
        };
        if current != *expected || !allowed {
            return Err(BoardError::Conflict(
                "worktree state or revision changed".into(),
            ));
        }
        check(self)?;
        let revision = super::cas::revision_i64(current.revision)?;
        if revision > i64::MAX - if target == State::Merging { 4 } else { 2 } {
            return Err(BoardError::Conflict("worktree revision exhausted".into()));
        }
        let changed = tx
            .execute(
                "UPDATE worktree_records SET state=?7, operation_id=?1, revision=revision+1,
             updated_at=?2, last_error=NULL WHERE workspace_id=?3 AND worktree_id=?4
             AND revision=?5 AND state=?6",
                params![
                    operation,
                    now,
                    ws,
                    id,
                    revision,
                    current.state.as_str(),
                    target.as_str()
                ],
            )
            .map_err(StoreError::from)?;
        if changed != 1 {
            return Err(BoardError::Conflict("worktree reservation failed".into()));
        }
        let result = require_record(&tx, ws, id)?;
        if result.state != target
            || result.revision != current.revision + 1
            || result.operation_id.as_deref() != Some(operation)
        {
            return Err(BoardError::Conflict(
                "worktree reservation changed during update".into(),
            ));
        }
        tx.commit().map_err(StoreError::from)?;
        Ok(WorktreeReservation::Claimed(result))
    }
}
