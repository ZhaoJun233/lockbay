use super::canonicalize_timestamp;
use super::prepared::ensure_record_for_key;
use super::transition::{Step, TransitionFields, apply_step};
use super::types::{UnresolvedSpec, WorktreeKey};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_store::{Blackboard, NewWorktreeRecord, WorktreeRecord, WorktreeRecordState};

pub(crate) fn mark_worktree_unresolved(
    board: &Blackboard,
    spec: &UnresolvedSpec<'_>,
) -> Result<WorktreeRecord> {
    let now = canonicalize_timestamp(spec.now_rfc3339)?;
    let existing = board
        .get_worktree_record(spec.workspace_id, spec.worktree_id)
        .map_err(map_board_err)?;
    if let Some(existing) = existing {
        if existing.state == WorktreeRecordState::Unresolved {
            return Ok(existing);
        }
        return Err(E::Conflict(format!(
            "cannot mark known worktree unresolved: {} state={}",
            spec.worktree_id,
            existing.state.as_str()
        )));
    }
    let rec = NewWorktreeRecord {
        workspace_id: spec.workspace_id.to_owned(),
        worktree_id: spec.worktree_id.to_owned(),
        process_id: None,
        goal_id: None,
        generation: None,
        branch: spec.branch.to_owned(),
        base_oid: None,
        snapshot_oid: None,
        state: WorktreeRecordState::Unresolved,
        retained_at: None,
        expires_at: None,
        reason: Some(spec.reason.to_owned()),
        operation_id: None,
        last_error: None,
        created_at: now.clone(),
        updated_at: now,
    };
    board.insert_worktree_record(&rec).map_err(map_board_err)
}

pub(crate) fn mark_worktree_running(
    board: &Blackboard,
    key: WorktreeKey<'_>,
    now_rfc3339: &str,
) -> Result<WorktreeRecord> {
    let now = canonicalize_timestamp(now_rfc3339)?;
    let existing = ensure_record_for_key(board, key, &now)?;
    match existing.state {
        WorktreeRecordState::Prepared => apply_step(
            board,
            &existing,
            &Step {
                next: WorktreeRecordState::Running,
                allowed_from: &[WorktreeRecordState::Prepared],
                expected_revision: Some(existing.revision),
                fields: TransitionFields::default(),
            },
            &now,
        ),
        WorktreeRecordState::Running => Ok(existing),
        other => Err(E::Conflict(format!(
            "cannot mark worktree running from {}",
            other.as_str()
        ))),
    }
}

pub(crate) fn mark_worktree_snapshot_ready(
    board: &Blackboard,
    key: WorktreeKey<'_>,
    snapshot_oid: &str,
    now_rfc3339: &str,
) -> Result<WorktreeRecord> {
    if snapshot_oid.trim().is_empty() {
        return Err(E::Invalid("snapshot_oid must be non-empty".into()));
    }
    let now = canonicalize_timestamp(now_rfc3339)?;
    let existing = ensure_record_for_key(board, key, &now)?;
    let fields = TransitionFields {
        snapshot_oid: Some(snapshot_oid),
        ..TransitionFields::default()
    };
    match existing.state {
        WorktreeRecordState::Prepared | WorktreeRecordState::Running => apply_step(
            board,
            &existing,
            &Step {
                next: WorktreeRecordState::SnapshotReady,
                allowed_from: &[existing.state],
                expected_revision: Some(existing.revision),
                fields,
            },
            &now,
        ),
        WorktreeRecordState::SnapshotReady => {
            if existing.snapshot_oid.as_deref() == Some(snapshot_oid) {
                return Ok(existing);
            }
            apply_step(
                board,
                &existing,
                &Step {
                    next: WorktreeRecordState::SnapshotReady,
                    allowed_from: &[WorktreeRecordState::SnapshotReady],
                    expected_revision: Some(existing.revision),
                    fields,
                },
                &now,
            )
        }
        other => Err(E::Conflict(format!(
            "cannot mark worktree snapshot_ready from {}",
            other.as_str()
        ))),
    }
}

pub(crate) fn mark_worktree_merging(
    board: &Blackboard,
    key: WorktreeKey<'_>,
    snapshot_oid: &str,
    now_rfc3339: &str,
) -> Result<WorktreeRecord> {
    if snapshot_oid.trim().is_empty() {
        return Err(E::Invalid("snapshot_oid must be non-empty".into()));
    }
    let now = canonicalize_timestamp(now_rfc3339)?;
    let existing = ensure_record_for_key(board, key, &now)?;
    let fields = TransitionFields {
        snapshot_oid: Some(snapshot_oid),
        ..TransitionFields::default()
    };
    match existing.state {
        WorktreeRecordState::Merging => Ok(existing),
        WorktreeRecordState::SnapshotReady => apply_step(
            board,
            &existing,
            &Step {
                next: WorktreeRecordState::Merging,
                allowed_from: &[WorktreeRecordState::SnapshotReady],
                expected_revision: Some(existing.revision),
                fields,
            },
            &now,
        ),
        WorktreeRecordState::ConflictRetained => apply_step(
            board,
            &existing,
            &Step {
                next: WorktreeRecordState::Merging,
                allowed_from: &[WorktreeRecordState::ConflictRetained],
                expected_revision: Some(existing.revision),
                fields,
            },
            &now,
        ),
        WorktreeRecordState::Prepared | WorktreeRecordState::Running => {
            let ready = apply_step(
                board,
                &existing,
                &Step {
                    next: WorktreeRecordState::SnapshotReady,
                    allowed_from: &[existing.state],
                    expected_revision: Some(existing.revision),
                    fields,
                },
                &now,
            )?;
            apply_step(
                board,
                &ready,
                &Step {
                    next: WorktreeRecordState::Merging,
                    allowed_from: &[WorktreeRecordState::SnapshotReady],
                    expected_revision: Some(ready.revision),
                    fields,
                },
                &now,
            )
        }
        other => Err(E::Conflict(format!(
            "cannot mark worktree merging from {}",
            other.as_str()
        ))),
    }
}
