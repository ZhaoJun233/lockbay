use super::{
    handoff::record_status_event,
    phase2b_wire::{MergeWorkerRequest, MergeWorkerResponse},
    review_bundle::is_valid_sha40,
    service::AgentOsKernel,
    token::ProcessClaims,
    worktree_archive::{
        ArchiveContext, effective_ttl_ms, mark_worktree_merged_removed, now_utc_rfc3339,
        retain_worktree_at,
    },
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::worktree_arbiter::WorktreeProvisioner,
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
    worktrees::{MergeState, default_prepare_hooks},
};
use lockbay_core::{CapMask, ProcessId, ProcessKind};
use lockbay_store::WorktreeRecordState;
use serde_json::json;
use std::path::Path;

pub(super) fn archive_merge_failure(
    ctx: &ArchiveContext<'_>,
    reserved: &lockbay_store::WorktreeRecord,
    failure: crate::worktrees::MergeFailure,
) -> E {
    let (state, reason) = match failure.state {
        MergeState::HeadUnknown => (WorktreeRecordState::Unresolved, "merge_head_unknown"),
        MergeState::Merged { .. } | MergeState::AlreadyMerged { .. } => {
            (WorktreeRecordState::FailedRetained, "merged_restore_failed")
        }
        MergeState::NotMerged => (WorktreeRecordState::FailedRetained, "merge_failed"),
    };
    let error = E::from(failure);
    match retain_worktree_at(ctx, reserved, state, reason, Some(&error.to_string())) {
        Ok(_) => error,
        Err(archive) => E::Conflict(format!("{error}; archive failed: {archive}")),
    }
}

impl AgentOsKernel {
    /// 顺序合入指定 Worker 的冻结 `snapshot_commit`：
    /// 干净合入或无新提交时推进 tearing_down -> removed；冲突/失败转入对应保留态。
    pub fn merge_worker(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        terminals: &Terminals,
        req: MergeWorkerRequest,
    ) -> Result<MergeWorkerResponse> {
        self.inner.ensure_reconciled(&claims.workspace_id)?;
        if !claims.cap_mask.contains(CapMask::MERGE) {
            return Err(E::Forbidden("process lacks MERGE capability".into()));
        }
        let worker_id: ProcessId = req
            .worker_process_id
            .trim()
            .parse()
            .map_err(|err| E::Invalid(format!("invalid worker_process_id: {err}")))?;
        let lease = self.inner.lease_for(&claims.workspace_id)?;
        let provisioner =
            WorktreeProvisioner::acquire(self, repo_root, &claims.workspace_id, Some(lease))?;
        terminals.ensure_worktree_idle(worker_id.as_safe_id())?;
        let cleanup = self.inner.coord.cleanup_lock(&claims.goal_id);
        let cleanup_guard = cleanup
            .lock()
            .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
        let db = db_path(repo_root)?;
        let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let worker = board
            .get_process(&worker_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Worker process not found: {worker_id}")))?;
        let goal = board
            .get_goal(&claims.goal_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Goal not found: {}", claims.goal_id)))?;
        if goal.permission_mode == lockbay_core::PermissionMode::Ask {
            return Err(E::Forbidden(
                "merge requires approval in ask mode; direct merge refused".into(),
            ));
        }
        if goal.state.is_terminal() {
            return Err(E::Conflict(format!("Goal {} is terminal", claims.goal_id)));
        }
        if worker.goal_id != claims.goal_id {
            return Err(E::Forbidden("Worker does not belong to this goal".into()));
        }
        if worker.kind != ProcessKind::Worker {
            return Err(E::Invalid("Only worker processes can be merged".into()));
        }
        if worker.state.is_live() {
            return Err(E::Conflict(format!(
                "Worker {worker_id} is still live; await completion before merging"
            )));
        }
        let snapshot_commit = worker
            .snapshot_commit
            .as_deref()
            .filter(|sha| is_valid_sha40(sha))
            .ok_or_else(|| {
                E::Conflict(format!(
                    "Worker {worker_id} lacks a valid 40-hex frozen snapshot_commit"
                ))
            })?
            .to_owned();
        drop(board);

        let now = now_utc_rfc3339()?;
        let ttl_ms = effective_ttl_ms()?;
        let (wt, reserved) =
            provisioner.prepare_merge(claims, &worker_id, &snapshot_commit, &now)?;
        let ctx = ArchiveContext {
            repo_root,
            db_path: &db,
            workspace_id: &claims.workspace_id,
            now_rfc3339: &now,
            ttl_ms,
        };
        let (report, worktree_removed) = {
            let report = match wt.merge_with_hooks(Some(&snapshot_commit), default_prepare_hooks())
            {
                Ok(report) => report,
                Err(failure) => return Err(archive_merge_failure(&ctx, &reserved, failure)),
            };
            let removed = match report.state {
                MergeState::Merged { .. } | MergeState::AlreadyMerged { .. } => {
                    mark_worktree_merged_removed(&ctx, &reserved, "merged")?
                }
                MergeState::NotMerged if !report.conflicts.is_empty() => {
                    retain_worktree_at(
                        &ctx,
                        &reserved,
                        WorktreeRecordState::ConflictRetained,
                        "merge_conflict",
                        None,
                    )?;
                    false
                }
                ref state => {
                    let next = if *state == MergeState::HeadUnknown {
                        WorktreeRecordState::Unresolved
                    } else {
                        WorktreeRecordState::FailedRetained
                    };
                    retain_worktree_at(
                        &ctx,
                        &reserved,
                        next,
                        "merge_failed",
                        Some(&report.merged.detail),
                    )?;
                    false
                }
            };
            (report, removed)
        };

        drop(cleanup_guard);
        drop(provisioner);
        let response = MergeWorkerResponse {
            worker_process_id: worker_id.to_string(),
            merged: report.merged.merged,
            target_branch: report.merged.target_branch,
            merge_commit: report.merged.merge_commit,
            conflicts: report.conflicts,
            detail: report.merged.detail,
            worktree_removed,
        };
        let event_name = if response.merged {
            "worker_merged"
        } else if !response.conflicts.is_empty() {
            "worker_merge_conflict"
        } else {
            "worker_merge_noop"
        };
        record_status_event(
            &self.inner,
            &db,
            &claims.goal_id,
            &claims.process_id,
            json!({
                "event": event_name,
                "worker_process_id": response.worker_process_id,
                "merge_commit": response.merge_commit,
                "conflicts": response.conflicts,
                "worktree_removed": response.worktree_removed,
            }),
        );
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{CapMask, GoalId, ProcessId, ProcessKind};

    #[test]
    fn merge_worker_fails_closed_without_reconciled_lease()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;
        let kernel = AgentOsKernel::new(temp.path().join("data"), 0, None);
        let claims = ProcessClaims {
            workspace_id: "ws-unreconciled".into(),
            goal_id: "goal-merge1".parse::<GoalId>()?,
            process_id: "proc-root1".parse::<ProcessId>()?,
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            depth: 0,
            generation: 1,
            exec_seq: 1,
            issued_at: chrono::Utc::now(),
        };
        let error = kernel
            .merge_worker(
                &claims,
                Path::new("."),
                &Terminals::default(),
                MergeWorkerRequest {
                    worker_process_id: "proc-worker1".into(),
                },
            )
            .err()
            .ok_or("unreconciled merge must fail")?;
        assert!(
            error.to_string().contains("no active reconciled lease"),
            "{error}"
        );
        Ok(())
    }
}
