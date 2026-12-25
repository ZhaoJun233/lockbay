use super::service::{AgentOsKernel, KernelInner};
use crate::{
    manual::{Notify, Terminals},
    tasks::logs::db_path,
};
use lockbay_core::{GoalId, ProcessId};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

mod workspace;
use workspace::shutdown_workspace;

static GLOBAL_SHUTDOWN: AtomicBool = AtomicBool::new(false);
/// 进程级全局停机封锁标志：手动槽/调度槽/派生入口共享，置位后拒绝任何新启动。
pub fn shutdown_blocked() -> bool {
    GLOBAL_SHUTDOWN.load(Ordering::Acquire)
}

/// 私有归属挑战证明：`hex(sha256(challenge + ":" + nonce))`，供受管桌面壳校验实例归属。
pub fn ownership_proof(secret: &str, nonce: &str) -> String {
    let mut h = Sha256::new();
    h.update(secret.as_bytes());
    h.update(b":");
    h.update(nonce.as_bytes());
    format!("{:x}", h.finalize())
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct ShutdownFailure {
    pub workspace_id: String,
    pub target_id: String,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct WorkspaceShutdownReport {
    pub workspace_id: String,
    pub stopped_goals: usize,
    pub stopped_slots: usize,
    pub failed: Vec<ShutdownFailure>,
    pub remaining: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct ShutdownActiveResponse {
    pub can_exit: bool,
    pub all_stopped: bool,
    pub stopped_goals: usize,
    pub stopped_slots: usize,
    pub failed: Vec<ShutdownFailure>,
    pub remaining: usize,
    pub workspaces: Vec<WorkspaceShutdownReport>,
}

/// 单个已挂载工作区的真实停机目标（工作区根与手动/调度槽位句柄）。
pub struct ShutdownTarget {
    pub workspace_id: String,
    pub repo_root: PathBuf,
    pub terminals: Terminals,
}

impl KernelInner {
    pub(super) fn is_shutting_down(&self) -> bool {
        self.spawning.is_blocked()
    }

    fn begin_shutdown_block(&self) {
        GLOBAL_SHUTDOWN.store(true, Ordering::Release);
        self.spawning.block();
        self.policy_approvals.cancel_all();
    }
}

fn open_board(root: &Path) -> Result<Option<super::board_pool::Lease>, String> {
    let db = db_path(root).map_err(|e| format!("ledger path error: {e}"))?;
    match db.try_exists() {
        Ok(false) => return Ok(None),
        Ok(true) => {}
        Err(e) => return Err(format!("ledger access error: {e}")),
    }
    crate::kernel::board_pool::checkout(&db)
        .map(Some)
        .map_err(|e| format!("ledger open error: {e}"))
}

fn drain_spawning(inner: &KernelInner, timeout: Duration) -> Vec<(ProcessId, GoalId)> {
    let deadline = Instant::now() + timeout;
    loop {
        let pending = inner.spawning.reservations();
        if pending.is_empty() || Instant::now() >= deadline {
            return pending;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn workspace_for_goal(targets: &[ShutdownTarget], goal_id: &GoalId) -> Option<String> {
    for target in targets {
        if let Ok(Some(board)) = open_board(&target.repo_root)
            && board.get_goal(goal_id).ok().flatten().is_some()
        {
            return Some(target.workspace_id.clone());
        }
    }
    None
}

impl AgentOsKernel {
    /// 在任何工作区枚举或状态读取之前置位全局停机封锁，杜绝枚举期间的并发启动窗口。
    pub fn begin_shutdown(&self) {
        self.inner.begin_shutdown_block();
    }

    /// 统一跨工作区停机：先封锁新建/派生/交接/恢复，再排空派生预留、取消活跃 Goal、停止槽位并复核剩余项（幂等）。
    pub fn shutdown_active(&self, targets: Vec<ShutdownTarget>) -> ShutdownActiveResponse {
        self.inner.begin_shutdown_block();
        let leftover_spawns = drain_spawning(&self.inner, Duration::from_secs(10));
        let notify: Notify = Arc::new(|_| {});
        let mut workspaces: Vec<WorkspaceShutdownReport> = targets
            .iter()
            .map(|target| shutdown_workspace(self, target, &notify))
            .collect();
        let mut extra_failed: Vec<ShutdownFailure> = Vec::new();
        for (proc_id, goal_id) in leftover_spawns {
            let ws = workspace_for_goal(&targets, &goal_id);
            let entry = ShutdownFailure {
                workspace_id: ws.clone().unwrap_or_default(),
                target_id: proc_id.to_string(),
                reason: "spawn reservation did not drain".into(),
            };
            match ws
                .as_deref()
                .and_then(|ws_id| workspaces.iter_mut().find(|w| w.workspace_id == ws_id))
            {
                Some(report) => {
                    report.failed.push(entry);
                    report.remaining += 1;
                }
                None => extra_failed.push(entry),
            }
        }
        self.inner.policy_approvals.cancel_all();
        let stopped_goals = workspaces.iter().map(|w| w.stopped_goals).sum();
        let stopped_slots = workspaces.iter().map(|w| w.stopped_slots).sum();
        let per_ws_remaining: usize = workspaces.iter().map(|w| w.remaining).sum();
        let failed: Vec<ShutdownFailure> = workspaces
            .iter()
            .flat_map(|w| w.failed.iter().cloned())
            .chain(extra_failed.iter().cloned())
            .collect();
        let remaining = per_ws_remaining + extra_failed.len();
        let can_exit = failed.is_empty() && remaining == 0;
        ShutdownActiveResponse {
            can_exit,
            all_stopped: can_exit,
            stopped_goals,
            stopped_slots,
            failed,
            remaining,
            workspaces,
        }
    }
}
