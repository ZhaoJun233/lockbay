use super::{
    gc_records::GcScope,
    gc_worktree::{all_processes, retained_by_references, snapshot, validate_owner},
    worktree_archive::{
        Step, TransitionFields, apply_step, parse_timestamp, verify_teardown_ownership,
    },
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
    worktrees::Worktree,
};
use lockbay_core::{ProcessId, SafeId};
use lockbay_store::{WorktreeRecord, WorktreeRecordState};

pub(super) fn reclaim_expired(scope: &GcScope<'_>) -> Result<usize> {
    let board = crate::kernel::board_pool::checkout(&scope.db_path).map_err(map_board_err)?;
    let records = board
        .list_worktree_records(&scope.workspace)
        .map_err(map_board_err)?;
    drop(board);
    let mut removed = 0usize;
    for record in records {
        if !reclaimable(record.state) || !is_due(scope, &record)? {
            continue;
        }
        if reclaim_one(scope, &record)? {
            removed += 1;
        }
    }
    Ok(removed)
}

fn reclaimable(state: WorktreeRecordState) -> bool {
    state.is_retained() || state == WorktreeRecordState::GcEligible
}

fn is_due(scope: &GcScope<'_>, record: &WorktreeRecord) -> Result<bool> {
    if record.state.is_retained() {
        let expires = record.expires_at.as_deref().ok_or_else(|| {
            E::Conflict(format!(
                "retained worktree missing expires_at: {}",
                record.worktree_id
            ))
        })?;
        return Ok(scope.now_dt >= parse_timestamp(expires)?);
    }
    match record.expires_at.as_deref() {
        Some(expires) => Ok(scope.now_dt >= parse_timestamp(expires)?),
        None => Ok(true),
    }
}

fn begin_teardown(scope: &GcScope<'_>, record: &WorktreeRecord) -> Result<WorktreeRecord> {
    let board = crate::kernel::board_pool::checkout(&scope.db_path).map_err(map_board_err)?;
    let existing = board
        .get_worktree_record(&record.workspace_id, &record.worktree_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("worktree record vanished: {}", record.worktree_id)))?;
    if existing.revision != record.revision || existing.state != record.state {
        return Err(E::Conflict(format!(
            "worktree record changed during GC: {}",
            record.worktree_id
        )));
    }
    apply_step(
        &board,
        &existing,
        &Step {
            next: WorktreeRecordState::TearingDown,
            allowed_from: &[record.state],
            expected_revision: Some(existing.revision),
            fields: TransitionFields::default(),
        },
        &scope.now,
    )
}

fn finish_teardown(
    scope: &GcScope<'_>,
    tearing: &WorktreeRecord,
    result: Result<()>,
    previous: WorktreeRecordState,
    removed: bool,
) -> Result<bool> {
    let board = crate::kernel::board_pool::checkout(&scope.db_path).map_err(map_board_err)?;
    match result {
        Ok(()) => {
            apply_step(
                &board,
                tearing,
                &Step {
                    next: WorktreeRecordState::Removed,
                    allowed_from: &[WorktreeRecordState::TearingDown],
                    expected_revision: Some(tearing.revision),
                    fields: TransitionFields::default(),
                },
                &scope.now,
            )?;
            Ok(removed)
        }
        Err(error) => {
            let message = error.to_string();
            let update = apply_step(
                &board,
                tearing,
                &Step {
                    next: previous,
                    allowed_from: &[WorktreeRecordState::TearingDown],
                    expected_revision: Some(tearing.revision),
                    fields: TransitionFields {
                        last_error: Some(&message),
                        ..TransitionFields::default()
                    },
                },
                &scope.now,
            );
            match update {
                Ok(_) => Err(error),
                Err(archive) => Err(E::Conflict(format!("{error}; archive failed: {archive}"))),
            }
        }
    }
}

fn reclaim_one(scope: &GcScope<'_>, record: &WorktreeRecord) -> Result<bool> {
    let raw_pid = record
        .process_id
        .as_deref()
        .unwrap_or(record.worktree_id.as_str());
    let pid: ProcessId = raw_pid
        .parse()
        .map_err(|_| E::Invalid(format!("invalid worktree process id: {raw_pid}")))?;
    if scope.live.contains(&pid) {
        return Ok(false);
    }
    let board = crate::kernel::board_pool::checkout(&scope.db_path).map_err(map_board_err)?;
    let proc = board
        .get_process(&pid)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("worktree process missing: {pid}")))?;
    if proc.state.is_live() {
        return Ok(false);
    }
    if let Some(record_goal) = record.goal_id.as_deref()
        && record_goal != proc.goal_id.as_str()
    {
        return Err(E::Conflict(format!(
            "worktree goal mismatch: {}",
            record.worktree_id
        )));
    }
    if proc.worktree_path.is_none() {
        return Err(E::Conflict(format!("process not bound to worktree: {pid}")));
    }
    let goal = board
        .get_goal(&proc.goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("goal not found: {}", proc.goal_id)))?;
    if goal.workspace_id != scope.workspace {
        return Err(E::Conflict(format!(
            "worktree goal workspace mismatch: {}",
            record.worktree_id
        )));
    }
    drop(board);
    let lock = scope.kernel.inner.coord.cleanup_lock(&proc.goal_id);
    let _guard = lock
        .lock()
        .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
    let fresh = snapshot(scope.repo_root)?;
    validate_owner(scope.repo_root, &fresh, &proc)?;
    let records = all_processes(&fresh)?;
    if retained_by_references(&fresh, &proc, &records)? {
        return Ok(false);
    }
    drop(fresh);
    let safe: SafeId = record
        .worktree_id
        .parse()
        .map_err(|_| E::Invalid(format!("invalid worktree id: {}", record.worktree_id)))?;
    let wt = Worktree::locate(scope.repo_root, &safe)?;
    let has_artifact = Worktree::has_owned_artifact(scope.repo_root, &safe)?;
    if has_artifact {
        verify_teardown_ownership(&wt)?;
    }
    let previous = record.state;
    let tearing = begin_teardown(scope, record)?;
    let result = if has_artifact {
        wt.remove_for_retry()
    } else {
        Ok(())
    };
    finish_teardown(scope, &tearing, result, previous, has_artifact)
}
