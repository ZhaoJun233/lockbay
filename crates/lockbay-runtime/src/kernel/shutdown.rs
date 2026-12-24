use super::service::{AgentOsKernel, KernelInner};
use crate::{
    manual::{Notify, Terminals},
    tasks::logs::db_path,
};
use lockbay_core::{GoalId, ProcessId};
use lockbay_store::Blackboard;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

static GLOBAL_SHUTDOWN: AtomicBool = AtomicBool::new(false);
/// 进程级全局停机封锁标志：手动槽/调度槽/派生入口共享，置位后拒绝任何新启动。
pub fn shutdown_blocked() -> bool {
    GLOBAL_SHUTDOWN.load(Ordering::Acquire)
}
/// 私有归属挑战证明：`hex(sha256(challenge + ":" + nonce))`，供受管桌面壳校验实例归属。
#[rustfmt::skip]
pub fn ownership_proof(secret: &str, nonce: &str) -> String {
    let mut h = Sha256::new(); h.update(secret.as_bytes()); h.update(b":"); h.update(nonce.as_bytes()); format!("{:x}", h.finalize())
}

#[rustfmt::skip]
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct ShutdownFailure { pub workspace_id: String, pub target_id: String, pub reason: String }
#[rustfmt::skip]
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct WorkspaceShutdownReport { pub workspace_id: String, pub stopped_goals: usize, pub stopped_slots: usize, pub failed: Vec<ShutdownFailure>, pub remaining: usize }
#[rustfmt::skip]
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct ShutdownActiveResponse {
    pub can_exit: bool, pub all_stopped: bool, pub stopped_goals: usize, pub stopped_slots: usize,
    pub failed: Vec<ShutdownFailure>, pub remaining: usize, pub workspaces: Vec<WorkspaceShutdownReport>,
}
/// 单个已挂载工作区的真实停机目标（工作区根与手动/调度槽位句柄）。
#[rustfmt::skip]
pub struct ShutdownTarget { pub workspace_id: String, pub repo_root: PathBuf, pub terminals: Terminals }

#[rustfmt::skip]
impl KernelInner {
    pub(super) fn is_shutting_down(&self) -> bool { self.spawning.is_blocked() }
    fn begin_shutdown_block(&self) {
        GLOBAL_SHUTDOWN.store(true, Ordering::Release);
        self.spawning.block();
        self.policy_approvals.cancel_all();
    }
}

#[rustfmt::skip]
fn open_board(root: &Path) -> Result<Option<super::board_pool::Lease>, String> {
    let db = db_path(root).map_err(|e| format!("ledger path error: {e}"))?;
    match db.try_exists() { Ok(false) => return Ok(None), Ok(true) => {}, Err(e) => return Err(format!("ledger access error: {e}")) }
    crate::kernel::board_pool::checkout(&db).map(Some).map_err(|e| format!("ledger open error: {e}"))
}
#[rustfmt::skip]
fn add_failure(report: &mut WorkspaceShutdownReport, target_id: &str, reason: impl Into<String>) {
    report.failed.push(ShutdownFailure { workspace_id: report.workspace_id.clone(), target_id: target_id.to_owned(), reason: reason.into() });
    report.remaining += 1;
}
#[rustfmt::skip]
fn collect_goal_ids(inner: &KernelInner, target: &ShutdownTarget, board: Option<&Blackboard>, report: &mut WorkspaceShutdownReport) -> Vec<GoalId> {
    let mut ids: Vec<GoalId> = Vec::new();
    if let Some(board) = board {
        match board.list_goals(Some(&target.workspace_id)) {
            Ok(goals) => for goal in goals { if !goal.state.is_terminal() && !ids.contains(&goal.goal_id) { ids.push(goal.goal_id); } },
            Err(err) => add_failure(report, "ledger", format!("list goals failed: {err}")),
        }
    }
    let roots = inner.roots.lock().unwrap_or_else(|e| e.into_inner());
    for (gid, arc) in roots.iter() {
        if arc.lock().is_ok_and(|live| live.config.workspace_id == target.workspace_id) && !ids.contains(gid) { ids.push(gid.clone()); }
    }
    ids
}
#[rustfmt::skip]
fn cancel_goal_asks(inner: &KernelInner, ws_id: &str, board: &mut Blackboard, goal_id: &GoalId) -> Result<(), String> {
    let procs = board.list_processes(goal_id).map_err(|e| format!("list processes failed for {goal_id}: {e}"))?;
    for rec in procs {
        if rec.state.is_live() {
            super::control_events::cancel_open_asks(inner, board, ws_id, &rec.process_id)
                .map_err(|e| format!("cancel ask failed for {}: {e}", rec.process_id))?;
        }
    }
    Ok(())
}
#[rustfmt::skip]
fn drain_spawning(inner: &KernelInner, timeout: Duration) -> Vec<(ProcessId, GoalId)> {
    let deadline = Instant::now() + timeout;
    loop {
        let pending = inner.spawning.reservations();
        if pending.is_empty() || Instant::now() >= deadline { return pending; }
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[rustfmt::skip]
fn live_root_goals(inner: &KernelInner, workspace_id: &str) -> Vec<GoalId> {
    let roots = inner.roots.lock().unwrap_or_else(|e| e.into_inner());
    roots.iter().filter(|(_, arc)| arc.lock().is_ok_and(|live| live.config.workspace_id == workspace_id)).map(|(gid, _)| gid.clone()).collect()
}
#[rustfmt::skip]
fn live_child_ids(inner: &KernelInner, workspace_id: &str) -> Vec<ProcessId> {
    inner.children.all_handles().into_iter().filter_map(|arc| {
        let child = arc.lock().ok()?;
        (child.workspace_id == workspace_id).then(|| child.process_id.clone())
    }).collect()
}
#[rustfmt::skip]
fn nonterminal_goals(board: &Blackboard, workspace_id: &str, report: &mut WorkspaceShutdownReport) -> Vec<GoalId> {
    match board.list_goals(Some(workspace_id)) {
        Ok(goals) => goals.into_iter().filter(|g| !g.state.is_terminal()).map(|g| g.goal_id).collect(),
        Err(err) => { add_failure(report, "ledger", format!("list goals failed: {err}")); Vec::new() }
    }
}
#[rustfmt::skip]
fn push_remaining_failure(report: &mut WorkspaceShutdownReport, failed_ids: &HashSet<String>, target_id: &str, reason: &str) {
    if !failed_ids.contains(target_id) {
        report.failed.push(ShutdownFailure { workspace_id: report.workspace_id.clone(), target_id: target_id.to_owned(), reason: reason.to_owned() });
    }
}
#[rustfmt::skip]
fn shutdown_workspace(kernel: &AgentOsKernel, target: &ShutdownTarget, notify: &Notify) -> WorkspaceShutdownReport {
    let inner = &kernel.inner;
    let mut report = WorkspaceShutdownReport { workspace_id: target.workspace_id.clone(), stopped_goals: 0, stopped_slots: 0, failed: Vec::new(), remaining: 0 };
    let mut board = match open_board(&target.repo_root) { Ok(board) => board, Err(err) => { add_failure(&mut report, "ledger", err); None } };
    for gid in collect_goal_ids(inner, target, board.as_deref(), &mut report) {
        if let Some(board) = board.as_mut() && let Err(err) = cancel_goal_asks(inner, &target.workspace_id, board, &gid) {
            add_failure(&mut report, gid.as_str(), format!("cancel asks failed: {err}"));
        }
        match kernel.cancel_goal(&target.repo_root, &gid) {
            Ok(_) => report.stopped_goals += 1,
            Err(err) => add_failure(&mut report, gid.as_str(), format!("cancel goal failed: {err}")),
        }
    }
    let before = target.terminals.snapshot();
    report.stopped_slots = target.terminals.counts().0 + usize::from(before.orchestrator_running);
    let _ = target.terminals.stop_schedule(notify.clone());
    let after = target.terminals.snapshot();
    let (after_runs, after_pending) = target.terminals.counts();
    let remaining_slots = after_runs + usize::from(after.orchestrator_running) + after_pending;
    if remaining_slots > 0 {
        report.failed.push(ShutdownFailure { workspace_id: report.workspace_id.clone(), target_id: "slots".into(), reason: format!("{remaining_slots} slot runtime(s) still active") });
    }
    let remaining_goal_ids = match board.as_ref() { Some(board) => nonterminal_goals(board, &target.workspace_id, &mut report), None => Vec::new() };
    let failed_ids: HashSet<String> = report.failed.iter().map(|f| f.target_id.clone()).collect();
    let remaining_roots = live_root_goals(inner, &report.workspace_id);
    let remaining_children = live_child_ids(inner, &report.workspace_id);
    for gid in &remaining_roots { push_remaining_failure(&mut report, &failed_ids, gid.as_str(), "goal root still active after shutdown"); }
    for pid in &remaining_children { push_remaining_failure(&mut report, &failed_ids, pid.as_str(), "child process still active after shutdown"); }
    let listed: HashSet<GoalId> = remaining_goal_ids.iter().cloned().collect();
    let extra_roots = remaining_roots.iter().filter(|gid| !listed.contains(*gid)).count();
    report.remaining += remaining_slots + remaining_children.len() + remaining_goal_ids.len() + extra_roots;
    report
}
#[rustfmt::skip]
fn workspace_for_goal(targets: &[ShutdownTarget], goal_id: &GoalId) -> Option<String> {
    for target in targets {
        if let Ok(Some(board)) = open_board(&target.repo_root) && board.get_goal(goal_id).ok().flatten().is_some() {
            return Some(target.workspace_id.clone());
        }
    }
    None
}
#[rustfmt::skip]
impl AgentOsKernel {
    /// 在任何工作区枚举或状态读取之前置位全局停机封锁，杜绝枚举期间的并发启动窗口。
    pub fn begin_shutdown(&self) { self.inner.begin_shutdown_block(); }
    /// 统一跨工作区停机：先封锁新建/派生/交接/恢复，再排空派生预留、取消活跃 Goal、停止槽位并复核剩余项（幂等）。
    pub fn shutdown_active(&self, targets: Vec<ShutdownTarget>) -> ShutdownActiveResponse {
        self.inner.begin_shutdown_block();
        let leftover_spawns = drain_spawning(&self.inner, Duration::from_secs(10));
        let notify: Notify = Arc::new(|_| {});
        let mut workspaces: Vec<WorkspaceShutdownReport> = targets.iter().map(|target| shutdown_workspace(self, target, &notify)).collect();
        let mut extra_failed: Vec<ShutdownFailure> = Vec::new();
        for (proc_id, goal_id) in leftover_spawns {
            let ws = workspace_for_goal(&targets, &goal_id);
            let entry = ShutdownFailure { workspace_id: ws.clone().unwrap_or_default(), target_id: proc_id.to_string(), reason: "spawn reservation did not drain".into() };
            match ws.as_deref().and_then(|ws_id| workspaces.iter_mut().find(|w| w.workspace_id == ws_id)) {
                Some(report) => { report.failed.push(entry); report.remaining += 1; }
                None => extra_failed.push(entry),
            }
        }
        self.inner.policy_approvals.cancel_all();
        let stopped_goals = workspaces.iter().map(|w| w.stopped_goals).sum();
        let stopped_slots = workspaces.iter().map(|w| w.stopped_slots).sum();
        let per_ws_remaining: usize = workspaces.iter().map(|w| w.remaining).sum();
        let failed: Vec<ShutdownFailure> = workspaces.iter().flat_map(|w| w.failed.iter().cloned()).chain(extra_failed.iter().cloned()).collect();
        let remaining = per_ws_remaining + extra_failed.len();
        let can_exit = failed.is_empty() && remaining == 0;
        ShutdownActiveResponse { can_exit, all_stopped: can_exit, stopped_goals, stopped_slots, failed, remaining, workspaces }
    }
}
