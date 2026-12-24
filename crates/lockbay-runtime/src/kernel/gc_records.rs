use super::{
    gc_backfill::{Backfill, backfill_process_record, reconcile_existing_record},
    gc_worktree::{repo_workspace, snapshot},
    service::AgentOsKernel,
    worktree_archive::{self, UnresolvedSpec},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use chrono::{DateTime, Utc};
use lockbay_core::{ProcessId, SafeId};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    time::Duration,
};

pub(super) struct GcScope<'a> {
    pub kernel: &'a AgentOsKernel,
    pub repo_root: &'a Path,
    pub db_path: std::path::PathBuf,
    pub workspace: String,
    pub now: String,
    pub now_dt: DateTime<Utc>,
    pub ttl_ms: u64,
    pub live: HashSet<ProcessId>,
}

pub(super) fn run_gc(
    kernel: &AgentOsKernel,
    repo_root: &Path,
    ttl: Duration,
    now_rfc3339: &str,
    lease: Option<u64>,
) -> Result<usize> {
    let workspace = repo_workspace(repo_root)?;
    let provisioner = super::worktree_arbiter::WorktreeProvisioner::acquire(
        kernel, repo_root, &workspace, lease,
    )?;
    let now = worktree_archive::canonicalize_timestamp(now_rfc3339)?;
    let now_dt = worktree_archive::parse_timestamp(&now)?;
    let ttl_ms = worktree_archive::duration_to_ms(ttl)?;
    let path = db_path(repo_root)?;
    let candidates = crate::worktrees::inventory(repo_root)?;
    let live = kernel.live_process_ids()?;
    if !path.try_exists()? {
        let orphan_live = candidates
            .keys()
            .any(|id| id.starts_with("proc-") && !live.iter().any(|pid| pid.as_str() == id));
        if orphan_live {
            return Err(E::Missing("worktree database missing".into()));
        }
        return Ok(0);
    }
    let scope = GcScope {
        kernel,
        repo_root,
        db_path: path,
        workspace,
        now,
        now_dt,
        ttl_ms,
        live,
    };
    reconcile_records(&scope, &candidates)?;
    let removed = super::gc_reclaim::reclaim_expired(&scope, &provisioner)?;
    drop(provisioner);
    cleanup_terminal_runtime(&scope)?;
    Ok(removed)
}

fn path_worktree_id(raw: &str) -> Result<String> {
    let name = Path::new(raw)
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| E::Conflict(format!("invalid worktree path: {raw}")))?;
    name.parse::<SafeId>()
        .map_err(|err| E::Conflict(format!("invalid worktree id '{name}': {err}")))?;
    Ok(name.to_owned())
}

fn has_worktree_dir(repo_root: &Path, worktree_id: &str) -> Result<bool> {
    for zone in [".lockbay", ".harness"] {
        if repo_root
            .join(zone)
            .join("worktrees")
            .join(worktree_id)
            .try_exists()?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn reconcile_records(scope: &GcScope<'_>, candidates: &BTreeMap<String, String>) -> Result<()> {
    let board = crate::kernel::board_pool::checkout(&scope.db_path).map_err(map_board_err)?;
    let mut existing: HashSet<String> = board
        .list_worktree_records(&scope.workspace)
        .map_err(map_board_err)?
        .into_iter()
        .map(|record| record.worktree_id)
        .collect();
    let processes = board.list_all_processes().map_err(map_board_err)?;

    for proc in &processes {
        let Some(raw) = proc.worktree_path.as_deref() else {
            continue;
        };
        let goal = board
            .get_goal(&proc.goal_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("dangling goal reference: {}", proc.process_id)))?;
        if goal.workspace_id != scope.workspace {
            continue;
        }
        let worktree_id = path_worktree_id(raw)?;
        if existing.contains(&worktree_id) {
            reconcile_existing_record(&board, scope, proc, &goal, &worktree_id)?;
            continue;
        }
        backfill_process_record(
            &board,
            scope,
            &Backfill {
                proc,
                goal: &goal,
                raw,
                worktree_id: &worktree_id,
            },
        )?;
        existing.insert(worktree_id);
    }
    for (id, branch) in candidates {
        if existing.contains(id)
            || !id.starts_with("proc-")
            || board
                .worktree_owner(&scope.workspace, id)
                .map_err(map_board_err)?
                .0
                != super::WorktreeOwner::Unknown
        {
            continue;
        }
        if let Ok(pid) = id.parse::<ProcessId>() {
            if scope.live.contains(&pid) {
                continue;
            }
            if let Some(proc) = board.get_process(&pid).map_err(map_board_err)?
                && proc.worktree_path.is_some()
            {
                continue;
            }
        }
        let reason = if has_worktree_dir(scope.repo_root, id)? {
            "unregistered worktree directory"
        } else {
            "orphan worktree branch"
        };
        worktree_archive::mark_worktree_unresolved(
            &board,
            &UnresolvedSpec {
                workspace_id: &scope.workspace,
                worktree_id: id,
                branch,
                reason,
                now_rfc3339: &scope.now,
            },
        )?;
        existing.insert(id.clone());
    }
    Ok(())
}

fn cleanup_terminal_runtime(scope: &GcScope<'_>) -> Result<()> {
    let board = snapshot(scope.repo_root)?;
    let terminal = board.list_goals(None).map_err(map_board_err)?;
    drop(board);
    for goal in terminal.into_iter().filter(|goal| goal.state.is_terminal()) {
        if goal.workspace_id != scope.workspace {
            tracing::warn!(goal_id = %goal.goal_id, "foreign workspace runtime retained");
            continue;
        }
        let lock = scope.kernel.inner.coord.cleanup_lock(&goal.goal_id);
        let _guard = lock
            .lock()
            .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
        let fresh = snapshot(scope.repo_root)?;
        let Some(current) = fresh.get_goal(&goal.goal_id).map_err(map_board_err)? else {
            continue;
        };
        if !current.state.is_terminal() || current.workspace_id != scope.workspace {
            continue;
        }
        super::gc_worktree::remove_runtime(scope.repo_root, &goal.goal_id)?;
    }
    Ok(())
}
