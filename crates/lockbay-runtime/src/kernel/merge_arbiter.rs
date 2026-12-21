use super::{
    gc_worktree::cleanup_process_worktree,
    handoff::record_status_event,
    phase2b_wire::{MergeWorkerRequest, MergeWorkerResponse},
    review_bundle::is_valid_sha40,
    service::AgentOsKernel,
    token::ProcessClaims,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
    worktrees::Worktree,
};
use lockbay_core::{CapMask, ProcessId, ProcessKind};
use serde_json::json;
use std::path::Path;

impl AgentOsKernel {
    /// 顺序合入指定 Worker 的冻结 `snapshot_commit`：
    /// 干净合入立即触发 Stage-2 拆解 Worktree 与分支；冲突则安全回退主仓并返回结构化冲突文件列表。
    pub fn merge_worker(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        terminals: &Terminals,
        req: MergeWorkerRequest,
    ) -> Result<MergeWorkerResponse> {
        if !claims.cap_mask.contains(CapMask::MERGE) {
            return Err(E::Forbidden("process lacks MERGE capability".into()));
        }
        let worker_id: ProcessId = req
            .worker_process_id
            .trim()
            .parse()
            .map_err(|err| E::Invalid(format!("invalid worker_process_id: {err}")))?;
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

        let _serial = self
            .inner
            .merge_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (report, worktree_removed) = terminals.with_board(|| {
            let wt = Worktree::locate(repo_root, worker_id.as_safe_id())?;
            let report = wt.merge_commit_report(&snapshot_commit)?;
            let clean = report.conflicts.is_empty()
                && (report.merged.merged || report.merged.detail == "No new commits to merge");
            let removed = if clean {
                cleanup_process_worktree(repo_root, &worker_id)?
            } else {
                false
            };
            Ok::<_, E>((report, removed))
        })?;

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
