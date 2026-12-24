use super::transition::{Step, TransitionFields, apply_step};
use super::{ArchiveContext, retain_worktree_at};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
    worktrees::Worktree,
};
use lockbay_store::{WorktreeRecord, WorktreeRecordState as State};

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

/// A confirmed merge owns this exact reservation, even if cleanup fails.
pub(crate) fn mark_worktree_merged_removed(
    ctx: &ArchiveContext<'_>,
    reserved: &WorktreeRecord,
    reason: &str,
) -> Result<bool> {
    if reserved.state != State::Merging
        || reserved.workspace_id != ctx.workspace_id
        || reserved.operation_id.is_none()
    {
        return Err(E::Conflict("missing merge reservation".into()));
    }
    let now = ctx.now_rfc3339;
    let tearing = {
        let board = crate::kernel::board_pool::checkout(ctx.db_path).map_err(map_board_err)?;
        let merged = apply_step(
            &board,
            reserved,
            &Step {
                next: State::Merged,
                allowed_from: &[State::Merging],
                expected_revision: Some(reserved.revision),
                fields: TransitionFields {
                    operation_id: reserved.operation_id.as_deref(),
                    reason: Some(reason),
                    ..Default::default()
                },
            },
            now,
        )?;
        apply_step(
            &board,
            &merged,
            &Step {
                next: State::TearingDown,
                allowed_from: &[State::Merged],
                expected_revision: Some(merged.revision),
                fields: TransitionFields {
                    operation_id: merged.operation_id.as_deref(),
                    ..Default::default()
                },
            },
            now,
        )?
    };
    let outcome = (|| -> Result<bool> {
        let (owner, current) = crate::kernel::gc_worktree::snapshot(ctx.repo_root)?
            .worktree_owner(ctx.workspace_id, &tearing.worktree_id)
            .map_err(map_board_err)?;
        if owner != crate::kernel::WorktreeOwner::KernelManaged
            || current.as_ref() != Some(&tearing)
        {
            return Err(E::Conflict("merge cleanup reservation changed".into()));
        }
        let (tree, present) = crate::kernel::worktree_arbiter::physical(ctx.repo_root, &tearing)?;
        if present {
            tree.remove_for_retry()?;
        }
        Ok(present)
    })();
    match outcome {
        Ok(present) => {
            let board = crate::kernel::board_pool::checkout(ctx.db_path).map_err(map_board_err)?;
            apply_step(
                &board,
                &tearing,
                &Step {
                    next: State::Removed,
                    allowed_from: &[State::TearingDown],
                    expected_revision: Some(tearing.revision),
                    fields: TransitionFields {
                        operation_id: tearing.operation_id.as_deref(),
                        ..Default::default()
                    },
                },
                now,
            )?;
            Ok(present)
        }
        Err(error) => Err(
            match retain_worktree_at(
                ctx,
                &tearing,
                State::FailedRetained,
                reason,
                Some(&error.to_string()),
            ) {
                Ok(_) => error,
                Err(archive) => E::Conflict(format!("{error}; archive failed: {archive}")),
            },
        ),
    }
}
