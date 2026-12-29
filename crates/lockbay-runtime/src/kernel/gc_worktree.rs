use super::worktree_archive::{
    RetainRequest, archive_goal_worktrees, effective_ttl_ms, now_utc_rfc3339, retain_worktree_once,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{GoalId, ProcessId, ProcessState, WorkspaceId};
use lockbay_store::{Blackboard, ProcessRecord, WorktreeRecordState};
use std::{
    fs,
    path::{Path, PathBuf},
};

pub(super) fn snapshot(repo: &Path) -> Result<Blackboard> {
    snapshot_at(&db_path(repo)?)
}
pub(super) fn snapshot_at(db: &Path) -> Result<Blackboard> {
    Blackboard::read_snapshot(db).map_err(|err| {
        let kind = super::worktree_ledger::warn_snapshot("cleanup_snapshot", err.safe_summary());
        E::Conflict(format!("cleanup database unavailable ({kind})"))
    })
}
pub(super) fn repo_workspace(repo: &Path) -> Result<String> {
    let root = dunce::canonicalize(repo).map_err(|e| {
        let io_kind = crate::tasks::logs::io_kind_str(e.kind());
        let os_error = e.raw_os_error();
        tracing::warn!(
            stage = "repo_workspace",
            file_kind = "repo_root",
            os_error,
            io_kind
        );
        std::io::Error::new(e.kind(), "repo_workspace failed")
    })?;
    Ok(WorkspaceId::for_resolved_root(&root.to_string_lossy()).to_string())
}
pub(super) fn workspace_matches(repo: &Path, workspace_id: &str) -> Result<bool> {
    Ok(repo_workspace(repo)? == workspace_id)
}
fn resolve_existing_prefix(path: &Path) -> Result<PathBuf> {
    let failure = |e: std::io::Error| {
        E::Conflict(format!(
            "worktree path resolution failed: {}: {e}",
            path.display()
        ))
    };
    let mut current = std::path::absolute(path).map_err(failure)?;
    let mut suffix = Vec::new();
    loop {
        match dunce::canonicalize(&current) {
            Ok(mut base) => {
                for part in suffix.iter().rev() {
                    base.push(part);
                }
                return Ok(base);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let unresolved = || {
                    E::Conflict(format!(
                        "worktree path resolution failed: {}",
                        path.display()
                    ))
                };
                let name = current.file_name().ok_or_else(unresolved)?;
                suffix.push(name.to_os_string());
                if !current.pop() {
                    return Err(unresolved());
                }
            }
            Err(e) => return Err(failure(e)),
        }
    }
}
pub(super) fn normalized_path(path: &Path) -> Result<PathBuf> {
    let canonical = match dunce::canonicalize(path) {
        Ok(path) => path,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => resolve_existing_prefix(path)?,
        Err(e) => {
            return Err(E::Conflict(format!(
                "worktree path resolution failed: {}: {e}",
                path.display()
            )));
        }
    };
    #[cfg(windows)]
    {
        Ok(PathBuf::from(canonical.to_string_lossy().to_lowercase()))
    }
    #[cfg(not(windows))]
    {
        Ok(canonical)
    }
}
pub(super) fn all_processes(board: &Blackboard) -> Result<Vec<ProcessRecord>> {
    board.list_all_processes().map_err(map_board_err)
}

pub(super) fn validate_owner(repo: &Path, board: &Blackboard, proc: &ProcessRecord) -> Result<()> {
    let pid = proc.process_id.as_str();
    if super::reap::task_owns_worktree(board, pid, proc.worktree_path.as_deref())? {
        return Err(E::Conflict(format!("ambiguous task ownership: {pid}")));
    }
    let expected = normalized_path(
        &dunce::canonicalize(repo)?
            .join(".lockbay/worktrees")
            .join(pid),
    )?;
    let actual = proc
        .worktree_path
        .as_deref()
        .map(|raw| normalized_path(Path::new(raw)))
        .transpose()?;
    if !pid.starts_with("proc-") || actual.as_deref() != Some(expected.as_path()) {
        return Err(E::Conflict(format!("unverified worktree path: {pid}")));
    }
    let goal = board
        .get_goal(&proc.goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(proc.goal_id.to_string()))?;
    if !workspace_matches(repo, &goal.workspace_id)? {
        return Err(E::Conflict(format!("workspace mismatch: {pid}")));
    }
    Ok(())
}
pub(super) fn retained_by_references(
    board: &Blackboard,
    proc: &ProcessRecord,
    records: &[ProcessRecord],
) -> Result<bool> {
    let Some(raw) = proc.worktree_path.as_deref() else {
        return Ok(false);
    };
    let owner = normalized_path(Path::new(raw))?;
    let active_goal = board
        .get_goal(&proc.goal_id)
        .map_err(map_board_err)?
        .is_some_and(|goal| !goal.state.is_terminal());
    let mut same_goal_live = false;
    for other in records {
        let Some(other_raw) = other.worktree_path.as_deref() else {
            continue;
        };
        if other.process_id == proc.process_id {
            continue;
        }
        if normalized_path(Path::new(other_raw))? != owner {
            continue;
        }
        if board
            .get_goal(&other.goal_id)
            .map_err(map_board_err)?
            .is_none()
        {
            return Err(E::Conflict(format!(
                "dangling goal worktree reference: {}",
                other.process_id
            )));
        }
        if other.goal_id != proc.goal_id {
            return Err(E::Conflict(format!(
                "cross-goal worktree reference: {}",
                other.process_id
            )));
        }
        if other.state.is_live() || active_goal {
            same_goal_live = true;
        }
    }
    Ok(same_goal_live)
}

pub(super) fn ensure_worktree_unreferenced(board: &Blackboard, proc: &ProcessRecord) -> Result<()> {
    let records = all_processes(board)?;
    if retained_by_references(board, proc, &records)? {
        return Err(E::Conflict(format!(
            "worktree has live references: {}",
            proc.process_id
        )));
    }
    Ok(())
}

/// 已执行 Worktree 禁止物理直删，委托统一归档台账转保留态。
pub(super) fn cleanup_process_worktree(repo: &Path, pid: &ProcessId) -> Result<bool> {
    let board = snapshot(repo)?;
    let proc = board
        .get_process(pid)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(pid.to_string()))?;
    if proc.worktree_path.is_none() {
        return Ok(false);
    }
    let state = if proc.state == ProcessState::Cancelled {
        WorktreeRecordState::CancelledRetained
    } else {
        WorktreeRecordState::FailedRetained
    };
    let workspace = repo_workspace(repo)?;
    drop(board);
    let now = now_utc_rfc3339()?;
    let ttl_ms = effective_ttl_ms()?;
    let writer = crate::kernel::board_pool::checkout(&db_path(repo)?).map_err(map_board_err)?;
    retain_worktree_once(
        &writer,
        &RetainRequest {
            workspace_id: &workspace,
            worktree_id: pid.as_str(),
            state,
            now_rfc3339: &now,
            ttl_ms,
            reason: "process_cleanup",
            last_error: None,
        },
    )?;
    Ok(false)
}
pub(super) fn cleanup_goal_worktrees(repo: &Path, goal: &GoalId) -> Result<()> {
    let board = snapshot(repo)?;
    let record = board
        .get_goal(goal)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(goal.to_string()))?;
    if !workspace_matches(repo, &record.workspace_id)? {
        return Err(E::Conflict(format!("workspace mismatch: {goal}")));
    }
    drop(board);
    let state = if record.state == lockbay_core::GoalState::Cancelled {
        WorktreeRecordState::CancelledRetained
    } else {
        WorktreeRecordState::FailedRetained
    };
    archive_goal_worktrees(repo, goal, state, "goal_terminal")
}
pub(super) fn remove_runtime(repo: &Path, goal: &GoalId) -> Result<()> {
    let dir = repo.join(".lockbay/runtime").join(goal.as_str());
    for p in [repo.join(".lockbay/runtime"), dir.clone()] {
        match p.symlink_metadata() {
            Ok(m) if m.is_dir() && !m.is_symlink() && dunce::canonicalize(&p)? == p => (),
            Ok(_) => return Err(E::Conflict("unsafe runtime path".into())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        }
    }
    fs::remove_dir_all(dir)?;
    Ok(())
}
