use super::{ShutdownFailure, ShutdownTarget, WorkspaceShutdownReport, open_board};
use crate::{
    kernel::{
        control_events,
        service::{AgentOsKernel, KernelInner},
    },
    manual::Notify,
};
use lockbay_core::{GoalId, ProcessId};
use lockbay_store::Blackboard;
use std::collections::HashSet;

fn add_failure(report: &mut WorkspaceShutdownReport, target_id: &str, reason: impl Into<String>) {
    report.failed.push(ShutdownFailure {
        workspace_id: report.workspace_id.clone(),
        target_id: target_id.to_owned(),
        reason: reason.into(),
    });
    report.remaining += 1;
}

fn collect_goal_ids(
    inner: &KernelInner,
    target: &ShutdownTarget,
    board: Option<&Blackboard>,
    report: &mut WorkspaceShutdownReport,
) -> Vec<GoalId> {
    let mut ids: Vec<GoalId> = Vec::new();
    if let Some(board) = board {
        match board.list_goals(Some(&target.workspace_id)) {
            Ok(goals) => {
                for goal in goals {
                    if !goal.state.is_terminal() && !ids.contains(&goal.goal_id) {
                        ids.push(goal.goal_id);
                    }
                }
            }
            Err(err) => add_failure(report, "ledger", format!("list goals failed: {err}")),
        }
    }
    let roots = inner.roots.lock().unwrap_or_else(|e| e.into_inner());
    for (gid, arc) in roots.iter() {
        if arc
            .lock()
            .is_ok_and(|live| live.config.workspace_id == target.workspace_id)
            && !ids.contains(gid)
        {
            ids.push(gid.clone());
        }
    }
    ids
}

fn cancel_goal_asks(
    inner: &KernelInner,
    ws_id: &str,
    board: &mut Blackboard,
    goal_id: &GoalId,
) -> Result<(), String> {
    let procs = board
        .list_processes(goal_id)
        .map_err(|e| format!("list processes failed for {goal_id}: {e}"))?;
    for rec in procs {
        if rec.state.is_live() {
            control_events::cancel_open_asks(inner, board, ws_id, &rec.process_id)
                .map_err(|e| format!("cancel ask failed for {}: {e}", rec.process_id))?;
        }
    }
    Ok(())
}

fn live_root_goals(inner: &KernelInner, workspace_id: &str) -> Vec<GoalId> {
    let roots = inner.roots.lock().unwrap_or_else(|e| e.into_inner());
    roots
        .iter()
        .filter(|(_, arc)| {
            arc.lock()
                .is_ok_and(|live| live.config.workspace_id == workspace_id)
        })
        .map(|(gid, _)| gid.clone())
        .collect()
}

fn live_child_ids(inner: &KernelInner, workspace_id: &str) -> Vec<ProcessId> {
    inner
        .children
        .all_handles()
        .into_iter()
        .filter_map(|arc| {
            let child = arc.lock().ok()?;
            (child.workspace_id == workspace_id).then(|| child.process_id.clone())
        })
        .collect()
}

fn nonterminal_goals(
    board: &Blackboard,
    workspace_id: &str,
    report: &mut WorkspaceShutdownReport,
) -> Vec<GoalId> {
    match board.list_goals(Some(workspace_id)) {
        Ok(goals) => goals
            .into_iter()
            .filter(|g| !g.state.is_terminal())
            .map(|g| g.goal_id)
            .collect(),
        Err(err) => {
            add_failure(report, "ledger", format!("list goals failed: {err}"));
            Vec::new()
        }
    }
}

fn push_remaining_failure(
    report: &mut WorkspaceShutdownReport,
    failed_ids: &HashSet<String>,
    target_id: &str,
    reason: &str,
) {
    if !failed_ids.contains(target_id) {
        report.failed.push(ShutdownFailure {
            workspace_id: report.workspace_id.clone(),
            target_id: target_id.to_owned(),
            reason: reason.to_owned(),
        });
    }
}

pub(super) fn shutdown_workspace(
    kernel: &AgentOsKernel,
    target: &ShutdownTarget,
    notify: &Notify,
) -> WorkspaceShutdownReport {
    let inner = &kernel.inner;
    let mut report = WorkspaceShutdownReport {
        workspace_id: target.workspace_id.clone(),
        stopped_goals: 0,
        stopped_slots: 0,
        failed: Vec::new(),
        remaining: 0,
    };
    let mut board = match open_board(&target.repo_root) {
        Ok(board) => board,
        Err(err) => {
            add_failure(&mut report, "ledger", err);
            None
        }
    };
    for gid in collect_goal_ids(inner, target, board.as_deref(), &mut report) {
        if let Some(board) = board.as_mut()
            && let Err(err) = cancel_goal_asks(inner, &target.workspace_id, board, &gid)
        {
            add_failure(
                &mut report,
                gid.as_str(),
                format!("cancel asks failed: {err}"),
            );
        }
        match kernel.cancel_goal(&target.repo_root, &gid) {
            Ok(_) => report.stopped_goals += 1,
            Err(err) => add_failure(
                &mut report,
                gid.as_str(),
                format!("cancel goal failed: {err}"),
            ),
        }
    }
    let before = target.terminals.snapshot();
    report.stopped_slots = target.terminals.counts().0 + usize::from(before.orchestrator_running);
    let _ = target.terminals.stop_schedule(notify.clone());
    let after = target.terminals.snapshot();
    let (after_runs, after_pending) = target.terminals.counts();
    let remaining_slots = after_runs + usize::from(after.orchestrator_running) + after_pending;
    if remaining_slots > 0 {
        report.failed.push(ShutdownFailure {
            workspace_id: report.workspace_id.clone(),
            target_id: "slots".into(),
            reason: format!("{remaining_slots} slot runtime(s) still active"),
        });
    }
    let remaining_goal_ids = match board.as_ref() {
        Some(board) => nonterminal_goals(board, &target.workspace_id, &mut report),
        None => Vec::new(),
    };
    let failed_ids: HashSet<String> = report.failed.iter().map(|f| f.target_id.clone()).collect();
    let remaining_roots = live_root_goals(inner, &report.workspace_id);
    let remaining_children = live_child_ids(inner, &report.workspace_id);
    for gid in &remaining_roots {
        push_remaining_failure(
            &mut report,
            &failed_ids,
            gid.as_str(),
            "goal root still active after shutdown",
        );
    }
    for pid in &remaining_children {
        push_remaining_failure(
            &mut report,
            &failed_ids,
            pid.as_str(),
            "child process still active after shutdown",
        );
    }
    let listed: HashSet<GoalId> = remaining_goal_ids.iter().cloned().collect();
    let extra_roots = remaining_roots
        .iter()
        .filter(|gid| !listed.contains(*gid))
        .count();
    report.remaining +=
        remaining_slots + remaining_children.len() + remaining_goal_ids.len() + extra_roots;
    report
}
