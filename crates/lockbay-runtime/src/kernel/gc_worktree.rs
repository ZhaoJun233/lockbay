use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
    worktrees::Worktree,
};
use chrono::{DateTime, Utc};
use lockbay_core::{GoalId, ProcessId, WorkspaceId};
use lockbay_store::{Blackboard, ProcessRecord};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

pub(super) fn snapshot(repo: &Path) -> Result<Blackboard> {
    Blackboard::read_snapshot(&db_path(repo)?)
        .map_err(|e| E::Conflict(format!("cleanup database unavailable: {e}")))
}
pub(super) fn repo_workspace(repo: &Path) -> Result<String> {
    let root = dunce::canonicalize(repo)?;
    Ok(WorkspaceId::for_resolved_root(&root.to_string_lossy()).to_string())
}
pub(super) fn workspace_matches(repo: &Path, workspace_id: &str) -> Result<bool> {
    Ok(repo_workspace(repo)? == workspace_id)
}
fn resolve_existing_prefix(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path).map_err(|e| {
        E::Conflict(format!(
            "worktree path resolution failed: {}: {e}",
            path.display()
        ))
    })?;
    let mut suffix = Vec::new();
    let mut current = absolute;
    loop {
        match dunce::canonicalize(&current) {
            Ok(mut base) => {
                for part in suffix.iter().rev() {
                    base.push(part);
                }
                return Ok(base);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = current.file_name() else {
                    return Err(E::Conflict(format!(
                        "worktree path resolution failed: {}",
                        path.display()
                    )));
                };
                suffix.push(name.to_os_string());
                if !current.pop() {
                    return Err(E::Conflict(format!(
                        "worktree path resolution failed: {}",
                        path.display()
                    )));
                }
            }
            Err(e) => {
                return Err(E::Conflict(format!(
                    "worktree path resolution failed: {}: {e}",
                    path.display()
                )));
            }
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
fn retained_by_references(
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
pub(super) fn cleanup_process_worktree(repo: &Path, pid: &ProcessId) -> Result<bool> {
    let board = snapshot(repo)?;
    let proc = board
        .get_process(pid)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(pid.to_string()))?;
    if proc.state.is_live() || proc.worktree_path.is_none() {
        return Ok(false);
    }
    validate_owner(repo, &board, &proc)?;
    let records = all_processes(&board)?;
    if retained_by_references(&board, &proc, &records)? {
        return Ok(false);
    }
    is_expired(&proc.updated_at, Duration::ZERO)?;
    drop(board);
    let wt = Worktree::locate(repo, pid.as_safe_id())?;
    if Some(wt.planned_path()) != proc.worktree_path.as_deref().map(Path::new) {
        return Err(E::Conflict("worktree layout changed".into()));
    }
    wt.remove_for_retry()?;
    Ok(true)
}
pub(super) fn cleanup_goal_worktrees(repo: &Path, goal: &GoalId) -> Result<()> {
    let board = snapshot(repo)?;
    let goal_record = board
        .get_goal(goal)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(goal.to_string()))?;
    if !workspace_matches(repo, &goal_record.workspace_id)? {
        return Err(E::Conflict(format!("workspace mismatch: {goal}")));
    }
    let records = board.list_processes(goal).map_err(map_board_err)?;
    let mut owners = std::collections::BTreeSet::new();
    for proc in &records {
        if let Some(path) = &proc.worktree_path {
            let owner = records
                .iter()
                .find(|r| {
                    r.worktree_path.as_ref() == Some(path)
                        && Path::new(path).file_name() == Some(r.process_id.as_str().as_ref())
                })
                .ok_or_else(|| E::Conflict("unknown inherited worktree".into()))?;
            validate_owner(repo, &board, owner)?;
            is_expired(&proc.updated_at, Duration::ZERO)?;
            owners.insert(owner.process_id.clone());
        }
    }
    drop(board);
    for pid in owners {
        cleanup_process_worktree(repo, &pid)?;
    }
    remove_runtime(repo, goal)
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
pub(super) fn is_expired(updated: &str, ttl: Duration) -> Result<bool> {
    let ts = DateTime::parse_from_rfc3339(updated)
        .map_err(|e| E::Conflict(format!("invalid process timestamp: {e}")))?;
    let delta = chrono::Duration::from_std(ttl).map_err(|e| E::Invalid(e.to_string()))?;
    Ok(Utc::now().signed_duration_since(ts.with_timezone(&Utc)) >= delta)
}
