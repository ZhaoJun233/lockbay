use super::{
    budget_tracker::BudgetTracker,
    child_proc::ChildPool,
    root_guard::LiveRoot,
    rpc_wire::{KernelNotice, TranscriptEventView},
    spawning::SpawningSet,
    token::ProcessTokenRegistry,
    wire::{CreateGoalRequest, GoalView},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    mcp_hub::McpHub,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::GoalId;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::sync::broadcast;

mod create;

pub type KernelNotify = Arc<dyn Fn(KernelNotice) + Send + Sync>;

pub(super) struct KernelInner {
    pub data_dir: PathBuf,
    pub api_port: u16,
    pub tokens: Arc<ProcessTokenRegistry>,
    pub mcp_hub: Arc<McpHub>,
    pub roots: Mutex<HashMap<GoalId, Arc<Mutex<LiveRoot>>>>,
    pub children: ChildPool,
    pub spawning: SpawningSet,
    pub budgets: BudgetTracker,
    pub worktree_arbiter: Mutex<()>,
    pub transcripts: Mutex<HashMap<GoalId, broadcast::Sender<TranscriptEventView>>>,
    pub transcript_io: Mutex<()>,
    pub boards: super::board_pool::Registry,
    pub notify: Mutex<Option<KernelNotify>>,
    pub coord: super::coordination::GoalCoordinator,
    pub runner: Arc<dyn super::runner::ExecutionRunner>,
    pub daemon_instance_id: String,
    pub trusted_execs: Arc<super::runner::TrustedExecStore>,
    pub reconcile_gate: Arc<super::runner::WorkspaceReconcileGate>,
    pub workspace_leases: Mutex<HashMap<String, (u64, PathBuf)>>,
    pub active_exec_keys: Mutex<std::collections::HashSet<super::runner::ExecIdentityKey>>,
    pub wakeups: broadcast::Sender<super::control_events::WorkspaceEventWakeup>,
    pub metrics: super::control_events::EventStreamMetrics,
    pub policy_approvals: super::policy::PolicyApprovals,
}

pub(super) struct ResumeSeed {
    pub source_goal_id: GoalId,
    pub provider_session_id: Option<String>,
    pub confirmed_seq: i64,
}

pub(super) struct CreateGoalCall<'a> {
    pub workspace_id: &'a str,
    pub repo_root: &'a Path,
    pub terminals: Terminals,
    pub req: CreateGoalRequest,
    pub seed: Option<ResumeSeed>,
}

#[derive(Clone)]
pub struct AgentOsKernel {
    pub(super) inner: Arc<KernelInner>,
}

impl AgentOsKernel {
    /// 普通 App 析构只封锁所属内核，显式全局停机仍由 begin_shutdown 负责。
    pub fn begin_instance_shutdown(&self) {
        self.inner.spawning.block();
        self.inner.policy_approvals.cancel_all();
    }

    pub fn new(data_dir: PathBuf, api_port: u16, notify: Option<KernelNotify>) -> Self {
        let mcp_hub = McpHub::from_data_dir(&data_dir).unwrap_or_else(|_| McpHub::new(Vec::new()));
        let trusted_execs = Arc::new(super::runner::TrustedExecStore::new(&data_dir));
        Self {
            inner: Arc::new(KernelInner {
                data_dir,
                api_port,
                tokens: Arc::new(ProcessTokenRegistry::new()),
                mcp_hub: Arc::new(mcp_hub),
                roots: Mutex::new(HashMap::new()),
                children: ChildPool::default(),
                spawning: SpawningSet::default(),
                budgets: BudgetTracker::default(),
                worktree_arbiter: Mutex::new(()),
                transcripts: Mutex::new(HashMap::new()),
                transcript_io: Mutex::new(()),
                boards: Default::default(),
                notify: Mutex::new(notify),
                coord: Default::default(),
                runner: Arc::new(super::runner::OsProcessRunner),
                daemon_instance_id: format!("daemon-{}", uuid::Uuid::new_v4().simple()),
                trusted_execs,
                reconcile_gate: Arc::new(super::runner::WorkspaceReconcileGate::new()),
                workspace_leases: Mutex::new(HashMap::new()),
                active_exec_keys: Mutex::new(Default::default()),
                wakeups: broadcast::channel(1024).0,
                metrics: super::control_events::EventStreamMetrics::default(),
                policy_approvals: super::policy::PolicyApprovals::new(),
            }),
        }
    }

    pub fn list_goals(&self, workspace_id: &str, repo_root: &Path) -> Result<Vec<GoalView>> {
        let db = db_path(repo_root)?;
        if !db.exists() {
            return Ok(Vec::new());
        }
        let board = lockbay_store::Blackboard::read_snapshot(&db)
            .map_err(|e| crate::artifacts::ArtifactError::Io(std::io::Error::other(e)))?;
        // 锁外只枚举 Goal ID；锁内重读完整记录与 live_pid，避免跨代混合视图。
        let listed = board
            .list_goals(Some(workspace_id))
            .map_err(map_board_err)?;
        let goal_ids: Vec<GoalId> = listed.into_iter().map(|rec| rec.goal_id).collect();
        drop(board);
        let mut out = Vec::with_capacity(goal_ids.len());
        for goal_id in goal_ids {
            let lock = self.inner.coord.goal_lock(&goal_id);
            let _guard = lock
                .lock()
                .map_err(|_| E::Conflict("goal lock poisoned".into()))?;
            let board = lockbay_store::Blackboard::read_snapshot(&db)
                .map_err(|e| map_board_err(lockbay_store::BoardError::Store(e)))?;
            let Some(rec) = board.get_goal(&goal_id).map_err(map_board_err)? else {
                continue;
            };
            if rec.workspace_id != workspace_id {
                continue;
            }
            let root_arc = self
                .inner
                .roots
                .lock()
                .map_err(|_| E::Conflict("root registry poisoned".into()))?
                .get(&goal_id)
                .cloned();
            let live_pid = match root_arc {
                Some(r) => Some(
                    r.lock()
                        .map_err(|_| E::Conflict("root lock poisoned".into()))?
                        .process_id
                        .to_string(),
                ),
                None => None,
            };
            out.push(super::session_meta::goal_view_with_meta(
                &board, rec, live_pid,
            )?);
        }
        Ok(out)
    }
}
