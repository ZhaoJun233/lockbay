use super::{
    gc_worktree::{
        ensure_worktree_unreferenced, normalized_path, validate_owner, workspace_matches,
    },
    handoff::state_only,
    redaction::redact_text,
    rpc_wire::KernelNotice,
    service::KernelInner,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
    worktrees::Worktree,
};
use lockbay_core::{GoalId, ProcessId, ProcessState};
use lockbay_store::{Blackboard, ProcessRecord, ProcessStatePatch};
use std::{path::Path, sync::Arc};

/// 仅把存活进程落为非存活终态（不提前标记 Reaped），便于先核验/清理后再确认回收。
pub(super) fn mark_failed_in_db(
    inner: &Arc<KernelInner>,
    board: &mut Blackboard,
    ws_id: &str,
    proc_id: &ProcessId,
    terminal: (ProcessState, String),
) -> Result<bool> {
    let (next_state, summary) = terminal;
    if let Some(proc_rec) = board.get_process(proc_id).map_err(map_board_err)?
        && proc_rec.state.is_live()
    {
        let patch = ProcessStatePatch {
            next_state,
            worktree_path: None,
            snapshot_commit: None,
            exit_summary: Some(redact_text(&summary)),
        };
        super::control_events::update_process_state(inner, board, ws_id, proc_id, &patch)?;
        return Ok(true);
    }
    Ok(false)
}

pub(super) fn mark_reaped_in_db(
    inner: &Arc<KernelInner>,
    board: &mut Blackboard,
    ws_id: &str,
    proc_id: &ProcessId,
) -> Result<()> {
    let reaped = super::control_events::reap_process_state(
        inner,
        board,
        ws_id,
        proc_id,
        &state_only(ProcessState::Reaped),
    )?;
    if reaped.state != ProcessState::Reaped {
        return Err(E::Conflict(format!("process not reaped: {proc_id}")));
    }
    inner.emit(KernelNotice::ProcessReaped {
        workspace_id: ws_id.to_owned(),
        payload: ProcessView::from(reaped),
    });
    Ok(())
}

pub(super) fn reap_in_db(
    inner: &Arc<KernelInner>,
    board: &mut Blackboard,
    ws_id: &str,
    proc_id: &ProcessId,
    terminal: (ProcessState, String),
) -> Result<()> {
    if mark_failed_in_db(inner, board, ws_id, proc_id, terminal)? {
        mark_reaped_in_db(inner, board, ws_id, proc_id)?;
    }
    Ok(())
}

pub(super) struct TargetCheck<'a> {
    pub repo: &'a Path,
    pub workspace_id: &'a str,
    pub goal_id: &'a GoalId,
    pub proc_id: &'a ProcessId,
    pub wt: Option<&'a Worktree>,
}

fn rollback_record(board: &Blackboard, check: &TargetCheck<'_>) -> Result<ProcessRecord> {
    if !workspace_matches(check.repo, check.workspace_id)? {
        return Err(E::Conflict("rollback workspace mismatch".into()));
    }
    let proc = board
        .get_process(check.proc_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Conflict(format!("rollback target missing: {}", check.proc_id)))?;
    if proc.process_id != *check.proc_id || proc.goal_id != *check.goal_id {
        return Err(E::Conflict(format!(
            "rollback ownership mismatch: {}",
            check.proc_id
        )));
    }
    let goal = board
        .get_goal(check.goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Conflict(format!("rollback goal missing: {}", check.goal_id)))?;
    if !workspace_matches(check.repo, &goal.workspace_id)?
        || goal.workspace_id != check.workspace_id
    {
        return Err(E::Conflict("rollback goal workspace mismatch".into()));
    }
    Ok(proc)
}

pub(super) fn validate_rollback_target(
    board: &Blackboard,
    check: &TargetCheck<'_>,
) -> Result<ProcessRecord> {
    let proc = rollback_record(board, check)?;
    if let Some(worktree) = check.wt {
        validate_owner(check.repo, board, &proc)?;
        let raw = proc
            .worktree_path
            .as_deref()
            .ok_or_else(|| E::Conflict("rollback process has no worktree path".into()))?;
        let expected = normalized_path(worktree.planned_path())?;
        let repo_root = normalized_path(check.repo)?;
        if !expected.starts_with(&repo_root) || normalized_path(Path::new(raw))? != expected {
            return Err(E::Conflict("rollback worktree path mismatch".into()));
        }
    } else if proc.worktree_path.is_some() {
        validate_inherited_worktree(check.repo, board, &proc)?;
    }
    Ok(proc)
}

pub(super) fn validate_inherited_worktree(
    repo: &Path,
    board: &Blackboard,
    proc: &ProcessRecord,
) -> Result<()> {
    let Some(raw) = proc.worktree_path.as_deref() else {
        return Ok(());
    };
    let actual = normalized_path(Path::new(raw))?;
    let root = normalized_path(&dunce::canonicalize(repo)?.join(".lockbay/worktrees"))?;
    let leaf_ok = actual
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("proc-"));
    if actual.parent() != Some(root.as_path()) || !leaf_ok {
        return Err(E::Conflict(format!(
            "inherited worktree outside repository: {}",
            proc.process_id
        )));
    }
    let mut owned = false;
    for other in board.list_processes(&proc.goal_id).map_err(map_board_err)? {
        if other.process_id == proc.process_id {
            continue;
        }
        if let Some(other_raw) = other.worktree_path.as_deref()
            && normalized_path(Path::new(other_raw))? == actual
        {
            owned = true;
            break;
        }
    }
    if !owned {
        return Err(E::Conflict(format!(
            "unverified inherited worktree: {}",
            proc.process_id
        )));
    }
    Ok(())
}

pub(super) fn task_owns_worktree(
    board: &Blackboard,
    pid: &str,
    raw_path: Option<&str>,
) -> Result<bool> {
    let owner_path = raw_path
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
        .map(|raw| normalized_path(Path::new(raw)))
        .transpose()?;
    for task in board
        .task_worktree_refs()
        .map_err(|e| E::Conflict(e.to_string()))?
    {
        if task
            .worktree_id
            .as_deref()
            .is_some_and(|id| id.eq_ignore_ascii_case(pid))
        {
            return Ok(true);
        }
        if let (Some(expected), Some(raw)) = (
            owner_path.as_deref(),
            task.worktree_path
                .as_deref()
                .map(str::trim)
                .filter(|path| !path.is_empty()),
        ) && normalized_path(Path::new(raw))?.as_path() == expected
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn verify_reaped_unreferenced(
    board: &Blackboard,
    check: &TargetCheck<'_>,
) -> Result<()> {
    let proc = rollback_record(board, check)?;
    if proc.state != ProcessState::Reaped {
        return Err(E::Conflict(format!(
            "process not reaped: {} state={}",
            check.proc_id,
            proc.state.as_str()
        )));
    }
    if let Some(worktree) = check.wt {
        let target = normalized_path(worktree.planned_path())?;
        let raw = proc.worktree_path.as_deref().ok_or_else(|| {
            E::Conflict(format!("reaped worktree path cleared: {}", check.proc_id))
        })?;
        if normalized_path(Path::new(raw))? != target {
            return Err(E::Conflict(format!(
                "reaped worktree path changed: {}",
                check.proc_id
            )));
        }
        validate_owner(check.repo, board, &proc)?;
        ensure_worktree_unreferenced(board, &proc)?;
    } else if proc.worktree_path.is_some() {
        validate_inherited_worktree(check.repo, board, &proc)?;
    }
    Ok(())
}
