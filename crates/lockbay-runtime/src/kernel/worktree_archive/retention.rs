use super::effective_ttl_ms;
use super::prepared::ensure_record_for_key;
use super::transition::{Step, TransitionFields, apply_step};
use super::types::WorktreeKey;
use super::{ArchiveContext, canonicalize_timestamp, deadline_after, now_utc_rfc3339};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_store::{Blackboard, WorktreeRecord, WorktreeRecordState};
use std::path::Path;

pub(crate) struct RetainRequest<'a> {
    pub workspace_id: &'a str,
    pub worktree_id: &'a str,
    pub state: WorktreeRecordState,
    pub now_rfc3339: &'a str,
    pub ttl_ms: u64,
    pub reason: &'a str,
    pub last_error: Option<&'a str>,
}

fn check_retained_timestamps(record: &WorktreeRecord) -> Result<()> {
    let retained = record.retained_at.as_deref().ok_or_else(|| {
        E::Conflict(format!(
            "retained worktree missing retained_at: {}",
            record.worktree_id
        ))
    })?;
    let expires = record.expires_at.as_deref().ok_or_else(|| {
        E::Conflict(format!(
            "retained worktree missing expires_at: {}",
            record.worktree_id
        ))
    })?;
    canonicalize_timestamp(retained)?;
    canonicalize_timestamp(expires)?;
    Ok(())
}

/// 单次起算写入保留态；已有 retained_at/expires_at 绝不刷新。
pub(crate) fn retain_worktree_once(
    board: &Blackboard,
    req: &RetainRequest<'_>,
) -> Result<WorktreeRecord> {
    if !req.state.is_retained() {
        return Err(E::Invalid(format!(
            "retain requires a retained state, got {}",
            req.state.as_str()
        )));
    }
    let now = canonicalize_timestamp(req.now_rfc3339)?;
    let expires = deadline_after(&now, req.ttl_ms)?;
    let key = WorktreeKey {
        workspace_id: req.workspace_id,
        worktree_id: req.worktree_id,
    };
    let existing = ensure_record_for_key(board, key, &now)?;
    match existing.state {
        WorktreeRecordState::Removed | WorktreeRecordState::Unresolved => Ok(existing),
        WorktreeRecordState::Merging => Err(E::Conflict("merge reservation active".into())),
        WorktreeRecordState::TearingDown => Err(E::Conflict(format!(
            "worktree is tearing down: {}",
            req.worktree_id
        ))),
        WorktreeRecordState::Merged => Err(E::Conflict(format!(
            "merged worktree must be removed: {}",
            req.worktree_id
        ))),
        state if state.is_retained() => {
            check_retained_timestamps(&existing)?;
            if state == req.state {
                return Ok(existing);
            }
            apply_step(
                board,
                &existing,
                &Step {
                    next: req.state,
                    allowed_from: &[state],
                    expected_revision: Some(existing.revision),
                    fields: TransitionFields {
                        reason: Some(req.reason),
                        last_error: req.last_error,
                        ..TransitionFields::default()
                    },
                },
                &now,
            )
        }
        state => apply_step(
            board,
            &existing,
            &Step {
                next: req.state,
                allowed_from: &[state],
                expected_revision: Some(existing.revision),
                fields: TransitionFields {
                    retained_at: Some(&now),
                    expires_at: Some(&expires),
                    reason: Some(req.reason),
                    last_error: req.last_error,
                    ..TransitionFields::default()
                },
            },
            &now,
        ),
    }
}

pub(crate) fn retain_worktree_at(
    ctx: &ArchiveContext<'_>,
    reservation: &WorktreeRecord,
    state: WorktreeRecordState,
    reason: &str,
    error: Option<&str>,
) -> Result<WorktreeRecord> {
    let board = crate::kernel::board_pool::checkout(ctx.db_path).map_err(map_board_err)?;
    let retained = state.is_retained().then_some(ctx.now_rfc3339);
    let expires = retained
        .map(|now| deadline_after(now, ctx.ttl_ms))
        .transpose()?;
    apply_step(
        &board,
        reservation,
        &Step {
            next: state,
            allowed_from: &[
                WorktreeRecordState::Merging,
                WorktreeRecordState::TearingDown,
            ],
            expected_revision: Some(reservation.revision),
            fields: TransitionFields {
                retained_at: retained,
                expires_at: expires.as_deref(),
                reason: Some(reason),
                last_error: error,
                operation_id: reservation.operation_id.as_deref(),
                ..Default::default()
            },
        },
        ctx.now_rfc3339,
    )
}

/// 启动前失败回滚：仅空准备物允许删除墓碑；删除失败则转入保留态供 GC 受检重试。
pub(crate) fn finish_spawn_rollback(
    db_path: &Path,
    workspace_id: &str,
    proc_id: &str,
    outcome: Result<()>,
) -> Result<()> {
    let now = now_utc_rfc3339()?;
    let board = crate::kernel::board_pool::checkout(db_path).map_err(map_board_err)?;
    match outcome {
        Ok(()) => {
            let Some(existing) = board
                .get_worktree_record(workspace_id, proc_id)
                .map_err(map_board_err)?
            else {
                return Ok(());
            };
            let state = existing.state;
            if !matches!(
                state,
                WorktreeRecordState::Prepared | WorktreeRecordState::Running
            ) {
                return Ok(());
            }
            let tearing = apply_step(
                &board,
                &existing,
                &Step {
                    next: WorktreeRecordState::TearingDown,
                    allowed_from: &[state],
                    expected_revision: Some(existing.revision),
                    fields: TransitionFields::default(),
                },
                &now,
            )?;
            apply_step(
                &board,
                &tearing,
                &Step {
                    next: WorktreeRecordState::Removed,
                    allowed_from: &[WorktreeRecordState::TearingDown],
                    expected_revision: Some(tearing.revision),
                    fields: TransitionFields::default(),
                },
                &now,
            )?;
            Ok(())
        }
        Err(error) => {
            let message = error.to_string();
            let request = RetainRequest {
                workspace_id,
                worktree_id: proc_id,
                state: WorktreeRecordState::FailedRetained,
                now_rfc3339: &now,
                ttl_ms: effective_ttl_ms()?,
                reason: "spawn_rollback_delete_failed",
                last_error: Some(&message),
            };
            match retain_worktree_once(&board, &request) {
                Ok(_) => Err(error),
                Err(archive) => Err(E::Conflict(format!("{error}; archive failed: {archive}"))),
            }
        }
    }
}
