use super::{
    gc_records::GcScope,
    worktree_archive::{self, PreparedWorktreeSpec, RetainRequest, WorktreeKey},
};
use crate::{artifacts::Result, tasks::map_board_err};
use lockbay_core::{ProcessKind, ProcessState};
use lockbay_store::{Blackboard, GoalRecord, ProcessRecord, WorktreeRecordState};

pub(super) struct Backfill<'a> {
    pub proc: &'a ProcessRecord,
    pub goal: &'a GoalRecord,
    pub raw: &'a str,
    pub worktree_id: &'a str,
}

fn retain_scoped(
    board: &Blackboard,
    scope: &GcScope<'_>,
    worktree_id: &str,
    state: WorktreeRecordState,
    reason: &str,
) -> Result<()> {
    worktree_archive::retain_worktree_once(
        board,
        &RetainRequest {
            workspace_id: &scope.workspace,
            worktree_id,
            state,
            now_rfc3339: &scope.now,
            ttl_ms: scope.ttl_ms,
            reason,
            last_error: None,
        },
    )?;
    Ok(())
}

fn key_for<'a>(scope: &'a GcScope<'_>, worktree_id: &'a str) -> WorktreeKey<'a> {
    WorktreeKey {
        workspace_id: &scope.workspace,
        worktree_id,
    }
}

fn apply_terminal_state(
    board: &Blackboard,
    scope: &GcScope<'_>,
    proc: &ProcessRecord,
    goal: &GoalRecord,
    worktree_id: &str,
) -> Result<()> {
    let terminal = goal.state.is_terminal();
    match proc.state {
        ProcessState::Cancelled => retain_scoped(
            board,
            scope,
            worktree_id,
            WorktreeRecordState::CancelledRetained,
            "legacy_cancelled",
        ),
        ProcessState::Failed => retain_scoped(
            board,
            scope,
            worktree_id,
            WorktreeRecordState::FailedRetained,
            "legacy_failed",
        ),
        ProcessState::Completed | ProcessState::Reaped => {
            let snapshot = proc
                .snapshot_commit
                .as_deref()
                .filter(|sha| super::review_bundle::is_valid_sha40(sha));
            if proc.kind == ProcessKind::Worker {
                match snapshot {
                    Some(sha) if !terminal => {
                        worktree_archive::mark_worktree_snapshot_ready(
                            board,
                            key_for(scope, worktree_id),
                            sha,
                            &scope.now,
                        )?;
                        Ok(())
                    }
                    Some(_) => retain_scoped(
                        board,
                        scope,
                        worktree_id,
                        WorktreeRecordState::FailedRetained,
                        "legacy_terminal_unmerged",
                    ),
                    None => retain_scoped(
                        board,
                        scope,
                        worktree_id,
                        WorktreeRecordState::FailedRetained,
                        "legacy_missing_snapshot",
                    ),
                }
            } else {
                retain_scoped(
                    board,
                    scope,
                    worktree_id,
                    WorktreeRecordState::FailedRetained,
                    if terminal {
                        "legacy_terminal"
                    } else {
                        "legacy_non_worker"
                    },
                )
            }
        }
        _ => Ok(()),
    }
}

pub(super) fn backfill_process_record(
    board: &Blackboard,
    scope: &GcScope<'_>,
    item: &Backfill<'_>,
) -> Result<()> {
    let branch = worktree_archive::branch_from_path(item.worktree_id, item.raw);
    worktree_archive::record_prepared_worktree(
        board,
        &PreparedWorktreeSpec {
            workspace_id: &scope.workspace,
            worktree_id: item.worktree_id,
            process_id: Some(item.proc.process_id.as_str()),
            goal_id: Some(item.goal.goal_id.as_str()),
            generation: Some(item.proc.generation),
            branch: Some(&branch),
            base_oid: None,
            now_rfc3339: &scope.now,
        },
    )?;
    if item.proc.state.is_live() {
        worktree_archive::mark_worktree_running(
            board,
            key_for(scope, item.worktree_id),
            &scope.now,
        )?;
        return Ok(());
    }
    apply_terminal_state(board, scope, item.proc, item.goal, item.worktree_id)
}

/// 已有记录若停留 prepared/running 而进程已终态（如计量失败直落 Reaped），启动/周期扫盘补做归档。
pub(super) fn reconcile_existing_record(
    board: &Blackboard,
    scope: &GcScope<'_>,
    proc: &ProcessRecord,
    goal: &GoalRecord,
    worktree_id: &str,
) -> Result<()> {
    let Some(record) = board
        .get_worktree_record(&scope.workspace, worktree_id)
        .map_err(map_board_err)?
    else {
        return Ok(());
    };
    if proc.state.is_live() {
        if record.state == WorktreeRecordState::Prepared {
            worktree_archive::mark_worktree_running(
                board,
                key_for(scope, worktree_id),
                &scope.now,
            )?;
        }
        return Ok(());
    }
    if matches!(
        record.state,
        WorktreeRecordState::Prepared | WorktreeRecordState::Running
    ) {
        apply_terminal_state(board, scope, proc, goal, worktree_id)?;
    }
    Ok(())
}
