use super::prepared::ensure_record_for_key;
use super::transition::{Step, TransitionFields, apply_step};
use super::types::WorktreeKey;
use super::{ArchiveContext, canonicalize_timestamp, deadline_after};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
    worktrees::Worktree,
};
use lockbay_core::SafeId;
use lockbay_store::WorktreeRecordState;

pub(crate) fn verify_teardown_ownership(wt: &Worktree) -> Result<()> {
    match wt.planned_path().symlink_metadata() {
        Ok(meta) if meta.is_dir() => {
            wt.file_scope()?;
            Ok(())
        }
        Ok(_) => Err(E::Conflict(format!(
            "worktree path is not a directory: {}",
            wt.planned_path().display()
        ))),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Err(E::Conflict(format!(
            "worktree directory missing: {}",
            wt.planned_path().display()
        ))),
        Err(err) => Err(E::Io(err)),
    }
}

/// 仅在确认合并成功或无新提交后调用：merged -> tearing_down -> removed，失败落 last_error。
pub(crate) fn mark_worktree_merged_removed(
    ctx: &ArchiveContext<'_>,
    worktree_id: &str,
    reason: &str,
) -> Result<bool> {
    let now = canonicalize_timestamp(ctx.now_rfc3339)?;
    let deadline = deadline_after(&now, ctx.ttl_ms)?;
    let key = WorktreeKey {
        workspace_id: ctx.workspace_id,
        worktree_id,
    };
    let initial = {
        let board = crate::kernel::board_pool::checkout(ctx.db_path).map_err(map_board_err)?;
        let record = ensure_record_for_key(&board, key, &now)?;
        match record.state {
            WorktreeRecordState::Removed => return Ok(false),
            WorktreeRecordState::SnapshotReady
            | WorktreeRecordState::Merging
            | WorktreeRecordState::Merged
            | WorktreeRecordState::TearingDown => record,
            other => {
                return Err(E::Conflict(format!(
                    "cannot remove worktree from {}",
                    other.as_str()
                )));
            }
        }
    };
    let safe: SafeId = worktree_id
        .parse()
        .map_err(|_| E::Invalid(format!("invalid worktree id: {worktree_id}")))?;
    let wt = Worktree::locate(ctx.repo_root, &safe)?;
    let has_artifact = Worktree::has_owned_artifact(ctx.repo_root, &safe)?;
    if has_artifact {
        verify_teardown_ownership(&wt)?;
    }
    let tearing = {
        let board = crate::kernel::board_pool::checkout(ctx.db_path).map_err(map_board_err)?;
        if initial.state == WorktreeRecordState::TearingDown {
            initial
        } else {
            let merged = if initial.state == WorktreeRecordState::Merged {
                initial
            } else {
                apply_step(
                    &board,
                    &initial,
                    &Step {
                        next: WorktreeRecordState::Merged,
                        allowed_from: &[initial.state],
                        expected_revision: Some(initial.revision),
                        fields: TransitionFields::default(),
                    },
                    &now,
                )?
            };
            apply_step(
                &board,
                &merged,
                &Step {
                    next: WorktreeRecordState::TearingDown,
                    allowed_from: &[WorktreeRecordState::Merged],
                    expected_revision: Some(merged.revision),
                    fields: TransitionFields {
                        reason: Some(reason),
                        ..TransitionFields::default()
                    },
                },
                &now,
            )?
        }
    };
    let outcome = if has_artifact {
        wt.remove_for_retry()
    } else {
        Ok(())
    };
    let board = crate::kernel::board_pool::checkout(ctx.db_path).map_err(map_board_err)?;
    match outcome {
        Ok(()) => {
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
            Ok(has_artifact)
        }
        Err(error) => {
            let message = error.to_string();
            let update = apply_step(
                &board,
                &tearing,
                &Step {
                    next: WorktreeRecordState::FailedRetained,
                    allowed_from: &[WorktreeRecordState::TearingDown],
                    expected_revision: Some(tearing.revision),
                    fields: TransitionFields {
                        retained_at: Some(&now),
                        expires_at: Some(&deadline),
                        reason: Some(reason),
                        last_error: Some(&message),
                        ..TransitionFields::default()
                    },
                },
                &now,
            );
            match update {
                Ok(_) => Err(error),
                Err(archive) => Err(E::Conflict(format!("{error}; archive failed: {archive}"))),
            }
        }
    }
}
