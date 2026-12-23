use super::{
    budget_children::{kill_over_budget_children, mark_victim_failed},
    budget_tracker::{flush_usage_state, total_goal_exec_ms},
    gc_worktree::workspace_matches,
    handoff::record_status_event,
    rpc_wire::{KernelNotice, ProcessUsageView},
    service::{AgentOsKernel, KernelInner},
    worktree_archive::archive_goal_worktrees,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{GoalId, ProcessId};
use lockbay_store::WorktreeRecordState;
use lockbay_store::usage::{Charge, UsageApply, UsageRequest};
use serde_json::json;
use std::{path::Path, sync::Arc};

/// 原子级联终止整个 Goal 进程树（Root + 全量活跃子进程），吊销令牌、落盘审计并清理 Worktree。
pub(super) fn cascade_kill_goal(
    inner: &Arc<KernelInner>,
    repo_root: &Path,
    goal_id: &GoalId,
    reason: &str,
) -> Result<()> {
    let lock = inner.coord.cleanup_lock(goal_id);
    let _guard = lock
        .lock()
        .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
    let summary = format!("Cascade killed: {reason}");
    let db = db_path(repo_root)?;
    let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
    let goal = board
        .get_goal(goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(goal_id.to_string()))?;
    if !workspace_matches(repo_root, &goal.workspace_id)? {
        return Err(E::Conflict(format!("workspace mismatch: {goal_id}")));
    }
    let mut child_arcs = Vec::new();
    for arc in inner.children.all_handles() {
        let matched = {
            let child = arc
                .lock()
                .map_err(|_| E::Conflict("child lock poisoned".into()))?;
            child.goal_id == *goal_id
        };
        if matched {
            child_arcs.push(arc);
        }
    }
    let mut root_arc = inner
        .roots
        .lock()
        .map_err(|_| E::Conflict("root registry poisoned".into()))?
        .get(goal_id)
        .cloned();
    for arc in &child_arcs {
        let pid = arc
            .lock()
            .map_err(|_| E::Conflict("child lock poisoned".into()))?
            .process_id
            .clone();
        flush_usage_state(&db, goal_id, &pid)?;
    }
    if let Some(arc) = &root_arc {
        let pid = arc
            .lock()
            .map_err(|_| E::Conflict("root lock poisoned".into()))?
            .process_id
            .clone();
        flush_usage_state(&db, goal_id, &pid)?;
    }
    let failed = super::control_events::fail_goal_with_session_meta(
        inner,
        &mut board,
        goal_id,
        "budget_exhausted",
        false,
    )?;
    drop(board);
    inner.tokens.revoke_goal(goal_id);
    let mut ws_id = String::new();
    let mut deactivate: Vec<(String, ProcessId)> = Vec::new();
    for arc in child_arcs {
        let (ws, pid) = {
            let mut child = arc
                .lock()
                .map_err(|_| E::Conflict("child lock poisoned".into()))?;
            child.kill_tree();
            (child.workspace_id.clone(), child.process_id.clone())
        };
        let _ = inner.children.remove(&pid);
        ws_id = ws.clone();
        deactivate.push((ws, pid));
    }
    let mut root_pid = None;
    if let Some(arc) = root_arc.take() {
        let (ws, pid, terminals) = {
            let mut root = arc
                .lock()
                .map_err(|_| E::Conflict("root lock poisoned".into()))?;
            root.kill_tree();
            (
                root.config.workspace_id.clone(),
                root.process_id.clone(),
                root.config.terminals.clone(),
            )
        };
        let mut roots = inner
            .roots
            .lock()
            .map_err(|_| E::Conflict("root registry poisoned".into()))?;
        if roots.get(goal_id).is_some_and(|cur| Arc::ptr_eq(cur, &arc)) {
            roots.remove(goal_id);
        }
        drop(roots);
        ws_id = ws.clone();
        terminals.mark_process_channel_ended(pid.as_safe_id());
        deactivate.push((ws, pid.clone()));
        root_pid = Some(pid);
    }
    let mut deferred_reaps: Vec<(String, ProcessId)> = Vec::new();
    for (ws, pid) in deactivate {
        if mark_victim_failed(inner, &db, &ws, &pid, &summary)? {
            deferred_reaps.push((ws, pid));
        }
    }
    if let Some(pid) = root_pid {
        record_status_event(
            inner,
            &db,
            goal_id,
            &pid,
            json!({ "event": "budget_exhausted", "goal_id": goal_id.as_str(), "reason": reason }),
        );
    }
    archive_goal_worktrees(
        repo_root,
        goal_id,
        WorktreeRecordState::FailedRetained,
        reason,
    )?;
    for (ws, pid) in deferred_reaps {
        inner.with_board(&db, |board| {
            super::reap::mark_reaped_in_db(inner, board, &ws, &pid)
        })?;
    }
    inner.budgets.clear_goal(goal_id);
    inner.prune_transcript_if_idle(goal_id);
    inner.children.notify_changed();
    let view = super::session_meta::goal_view_with_meta_db(&db, failed, None)?;
    let ws = if ws_id.is_empty() {
        view.workspace_id.clone()
    } else {
        ws_id
    };
    inner.emit(KernelNotice::GoalUpdated {
        workspace_id: ws,
        payload: view,
    });
    Ok(())
}
impl AgentOsKernel {
    pub fn record_process_usage(
        &self,
        repo_root: &Path,
        process_id: &ProcessId,
        request_id: &str,
        usage: (Option<i64>, Option<Charge>),
    ) -> Result<ProcessUsageView> {
        let db = db_path(repo_root)?;
        let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let proc = board
            .get_process(process_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Process not found: {process_id}")))?;
        let applied = board
            .apply_process_usage(&UsageRequest {
                goal_id: &proc.goal_id,
                process_id,
                request_id,
                tokens: usage.0,
                cost: usage.1,
            })
            .map_err(map_board_err)?;
        if matches!(applied, UsageApply::Duplicate(_)) {
            return Err(E::Conflict("Usage request or settlement conflict".into()));
        }
        let proc_usage = board
            .process_usage_report(process_id)
            .map_err(map_board_err)?;
        drop(board);
        self.enforce_budgets(repo_root)?;
        Ok(ProcessUsageView::from_process(&proc, proc_usage))
    }

    /// 检查单子进程执行时长配额与 Goal 级总预算（Token / 费用 / 累计运行时间），超限即时强杀回收。
    pub fn enforce_budgets(&self, repo_root: &Path) -> Result<usize> {
        let db = db_path(repo_root)?;
        if !db.try_exists()? {
            return Ok(0);
        }
        let (mut active_goals, mut kills) = kill_over_budget_children(&self.inner, repo_root, &db)?;
        let guard = self.inner.roots.lock().unwrap_or_else(|e| e.into_inner());
        let handles: Vec<_> = guard.values().cloned().collect();
        drop(guard);
        for arc in handles {
            let live = arc
                .lock()
                .map_err(|_| E::Conflict("budget root lock poisoned".into()))?;
            if live.config.db_path == db {
                active_goals.insert(live.config.goal_id.clone());
            }
        }
        let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let mut to_kill: Vec<(GoalId, &'static str)> = Vec::new();
        for gid in active_goals {
            let usage = board.goal_usage_report(&gid).map_err(map_board_err)?;
            if super::budget_tracker::goal_usage_exhausted(&self.inner, &db, &gid, &usage)? {
                to_kill.push((gid, "Goal usage budget exhausted"));
                continue;
            }
            if let Some(limit_ms) = self.inner.budgets.goal_exec_limit(&gid)
                && total_goal_exec_ms(&self.inner, &gid)? >= limit_ms
            {
                to_kill.push((gid, "Goal execution time budget exhausted"));
            }
        }
        drop(board);
        for (gid, reason) in to_kill {
            cascade_kill_goal(&self.inner, repo_root, &gid, reason)?;
            kills += 1;
        }
        Ok(kills)
    }
}
