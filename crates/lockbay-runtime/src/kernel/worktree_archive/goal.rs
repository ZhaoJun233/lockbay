use super::retention::{RetainRequest, retain_worktree_once};
use super::{canonicalize_timestamp, effective_ttl_ms, now_utc_rfc3339};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::GoalId;
use lockbay_store::WorktreeRecordState;
use std::{collections::BTreeSet, path::Path};

fn collect_goal_worktrees(
    repo_root: &Path,
    workspace: &str,
    goal_id: &GoalId,
) -> Result<BTreeSet<String>> {
    let board = super::super::gc_worktree::snapshot(repo_root)?;
    let goal = board
        .get_goal(goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(goal_id.to_string()))?;
    if !super::super::gc_worktree::workspace_matches(repo_root, &goal.workspace_id)? {
        return Err(E::Conflict(format!("workspace mismatch: {goal_id}")));
    }
    let records = board.list_processes(goal_id).map_err(map_board_err)?;
    let mut ids = BTreeSet::new();
    for proc in &records {
        let Some(path) = proc.worktree_path.as_ref() else {
            continue;
        };
        let owner = records
            .iter()
            .find(|r| {
                r.worktree_path.as_ref() == Some(path)
                    && Path::new(path).file_name() == Some(r.process_id.as_str().as_ref())
            })
            .ok_or_else(|| E::Conflict("unknown inherited worktree".into()))?;
        super::super::gc_worktree::validate_owner(repo_root, &board, owner)?;
        canonicalize_timestamp(&proc.updated_at)?;
        ids.insert(owner.process_id.as_str().to_owned());
    }
    for record in board
        .list_worktree_records(workspace)
        .map_err(map_board_err)?
    {
        if record.goal_id.as_deref() == Some(goal_id.as_str()) {
            ids.insert(record.worktree_id);
        }
    }
    Ok(ids)
}

/// 将 Goal 名下所有 Worktree 转入指定保留态（单次起算 TTL），随后清理 goal 运行时目录。
pub(crate) fn archive_goal_worktrees(
    repo_root: &Path,
    goal_id: &GoalId,
    state: WorktreeRecordState,
    reason: &str,
) -> Result<()> {
    if !state.is_retained() {
        return Err(E::Invalid(format!(
            "goal archive requires a retained state, got {}",
            state.as_str()
        )));
    }
    let workspace = super::super::gc_worktree::repo_workspace(repo_root)?;
    let ids = collect_goal_worktrees(repo_root, &workspace, goal_id)?;
    if !ids.is_empty() {
        let db = db_path(repo_root)?;
        let now = now_utc_rfc3339()?;
        let ttl_ms = effective_ttl_ms()?;
        let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        for worktree_id in &ids {
            retain_worktree_once(
                &board,
                &RetainRequest {
                    workspace_id: &workspace,
                    worktree_id,
                    state,
                    now_rfc3339: &now,
                    ttl_ms,
                    reason,
                    last_error: None,
                },
            )?;
        }
    }
    super::super::gc_worktree::remove_runtime(repo_root, goal_id)?;
    Ok(())
}
