use super::{
    budget_tracker::BudgetTracker,
    child_prep::{rollback_error, validate_goal_policy},
    child_proc::ChildPool,
    model::{resolve_model_name, resolve_reasoning_effort},
    root_guard::{LiveRoot, RootConfig, spawn_root},
    rpc_wire::{KernelNotice, TranscriptEventView},
    spawning::SpawningSet,
    token::ProcessTokenRegistry,
    wire::{CreateGoalRequest, GoalView},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    mcp_hub::McpHub,
    skills::{SkillRegistry, write_index_file},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::GoalId;
use lockbay_store::{NewGoal, agent_sessions::NewAgentSessionMeta, usage::Limits};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::sync::broadcast;
pub type KernelNotify = Arc<dyn Fn(KernelNotice) + Send + Sync>;

#[rustfmt::skip]
pub(super) struct KernelInner {
    pub data_dir: PathBuf, pub api_port: u16, pub tokens: Arc<ProcessTokenRegistry>, pub mcp_hub: Arc<McpHub>,
    pub roots: Mutex<HashMap<GoalId, Arc<Mutex<LiveRoot>>>>, pub children: ChildPool, pub spawning: SpawningSet,
    pub budgets: BudgetTracker, pub worktree_arbiter: Mutex<()>,
    pub transcripts: Mutex<HashMap<GoalId, broadcast::Sender<TranscriptEventView>>>, pub transcript_io: Mutex<()>,
    pub boards: super::board_pool::Registry,
    pub notify: Mutex<Option<KernelNotify>>, pub coord: super::coordination::GoalCoordinator,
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

#[rustfmt::skip]
pub(super) struct ResumeSeed {
    pub source_goal_id: GoalId, pub provider_session_id: Option<String>, pub confirmed_seq: i64,
}

#[rustfmt::skip]
pub(super) struct CreateGoalCall<'a> {
    pub workspace_id: &'a str, pub repo_root: &'a Path, pub terminals: Terminals,
    pub req: CreateGoalRequest, pub seed: Option<ResumeSeed>,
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

    #[rustfmt::skip]
    pub fn create_goal(&self, workspace_id: &str, repo_root: &Path, terminals: Terminals, req: CreateGoalRequest) -> Result<GoalView> {
        self.create_goal_seeded(CreateGoalCall { workspace_id, repo_root, terminals, req, seed: None })
    }

    /// 建行前先完成技能索引（失败零残留）；恢复种子与首帧同事务写入，供续接启动读取 Provider 会话。
    #[rustfmt::skip]
    pub(super) fn create_goal_seeded(&self, call: CreateGoalCall<'_>) -> Result<GoalView> {
        let CreateGoalCall { workspace_id, repo_root, terminals, req, seed } = call;
        if self.inner.is_shutting_down() { return Err(E::Conflict("Daemon is shutting down".into())); }
        self.inner.ensure_reconciled(workspace_id)?;
        let (permission_mode, isolation_mode, ref_strings, policy_gate) = validate_goal_policy(repo_root, &req)?;
        let model_name = resolve_model_name(&req.preset_id, req.model_name.as_deref(), req.custom_cmd.as_deref())?;
        let reasoning_effort = resolve_reasoning_effort(&req.preset_id, req.reasoning_effort.as_deref())?;
        let goal_id: GoalId = format!("goal-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]).parse().map_err(|_| E::Invalid("failed to allocate goal_id".into()))?;
        let limits = req.usage_limits.as_ref().map(Limits::from).unwrap_or_default();
        let db = db_path(repo_root)?;
        let runtime_dir = repo_root.join(".lockbay/runtime").join(goal_id.as_str());
        let skills_index_path = runtime_dir.join("skills-index.json");
        let skills = SkillRegistry::load(&self.inner.data_dir, Some(repo_root)).map_err(|err| E::Invalid(err.to_string()))?;
        let mut skills_index = skills.index();
        if !super::provider::is_same_package_cli_available() { skills_index.skills.retain(|s| s.id != "lockbay.kernel"); }
        if let Err(err) = write_index_file(&skills_index, &skills_index_path) {
            let _ = std::fs::remove_dir_all(&runtime_dir);
            return Err(E::Invalid(err.to_string()));
        }
        let max_turns_cfg = req.max_turns.unwrap_or(32).max(1);
        let threshold_cfg = req.context_threshold_pct.unwrap_or(80).clamp(10, 100);
        let title = req.title;
        let prompt = req.prompt.clone();
        let max_exec_ms = req.max_exec_ms;
        let proc_id = super::root_guard::allocate_root_id()?;
        let meta = NewAgentSessionMeta {
            goal_id: goal_id.clone(), process_id: Some(proc_id.to_string()),
            source_goal_id: seed.as_ref().map(|s| s.source_goal_id.clone()),
            confirmed_seq: seed.as_ref().map_or(0, |s| s.confirmed_seq),
            provider_session_id: seed.and_then(|s| s.provider_session_id), failure_reason: None,
            idempotency_key: None, resumable: true, max_turns: Some(max_turns_cfg),
            context_threshold_pct: Some(threshold_cfg), max_exec_ms,
        };
        let goal = self.inner.with_board(&db, |board| {
            super::control_events::create_goal(&self.inner, board, &NewGoal {
                goal_id: goal_id.clone(), workspace_id: workspace_id.to_owned(), title,
                prompt: prompt.clone(), permission_mode, isolation_mode, model_name: model_name.clone(),
                reasoning_effort: reasoning_effort.clone(), reference_dirs: ref_strings, usage_limits: limits,
            }, Some(&meta))
        }).inspect_err(|_| { let _ = std::fs::remove_dir_all(&runtime_dir); })?;
        let cfg = RootConfig {
            workspace_id: workspace_id.to_owned(), repo_root: repo_root.to_path_buf(), db_path: db.clone(),
            goal_id: goal_id.clone(), prompt: prompt.clone(), preset_id: req.preset_id, model_name,
            reasoning_effort, custom_cmd: req.custom_cmd, isolation_mode, permission_mode, skills_index_path,
            max_turns: max_turns_cfg, context_threshold_pct: threshold_cfg,
            terminals, policy_gate, max_exec_ms,
        };
        let spawned = spawn_root(&self.inner, cfg, (1, proc_id), &prompt, None);
        let (_live, root_proc) = match spawned {
            Ok(pair) => pair,
            Err(err) => {
                let _ = std::fs::remove_dir_all(&runtime_dir);
                return Err(rollback_error(
                    err,
                    super::control_events::fail_goal_rollback(&self.inner, &db, &goal_id),
                ));
            }
        };
        self.inner.budgets.set_goal_exec_limit(goal_id.clone(), max_exec_ms);
        let view = self.inner.with_board(&db, |board| {
            let rec = board.get_goal(&goal_id).map_err(map_board_err)?.unwrap_or(goal);
            super::session_meta::goal_view_with_meta(board, rec, Some(root_proc.process_id))
        })?;
        self.inner.emit(KernelNotice::GoalUpdated {
            workspace_id: workspace_id.to_owned(),
            payload: view.clone(),
        });
        Ok(view)
    }

    #[rustfmt::skip]
    pub fn list_goals(&self, workspace_id: &str, repo_root: &Path) -> Result<Vec<GoalView>> {
        let db = db_path(repo_root)?;
        if !db.exists() { return Ok(Vec::new()); }
        let board = lockbay_store::Blackboard::read_snapshot(&db).map_err(|e| crate::artifacts::ArtifactError::Io(std::io::Error::other(e)))?;
        // 锁外只枚举 Goal ID；锁内重读完整记录与 live_pid，避免跨代混合视图。
        let listed = board.list_goals(Some(workspace_id)).map_err(map_board_err)?;
        let goal_ids: Vec<GoalId> = listed.into_iter().map(|rec| rec.goal_id).collect();
        drop(board);
        let mut out = Vec::with_capacity(goal_ids.len());
        for goal_id in goal_ids {
            let lock = self.inner.coord.goal_lock(&goal_id);
            let _guard = lock.lock().map_err(|_| E::Conflict("goal lock poisoned".into()))?;
            let board = lockbay_store::Blackboard::read_snapshot(&db).map_err(|e| map_board_err(lockbay_store::BoardError::Store(e)))?;
            let Some(rec) = board.get_goal(&goal_id).map_err(map_board_err)? else { continue; };
            if rec.workspace_id != workspace_id { continue; }
            let root_arc = self.inner.roots.lock().map_err(|_| E::Conflict("root registry poisoned".into()))?.get(&goal_id).cloned();
            let live_pid = match root_arc { Some(r) => Some(r.lock().map_err(|_| E::Conflict("root lock poisoned".into()))?.process_id.to_string()), None => None };
            out.push(super::session_meta::goal_view_with_meta(&board, rec, live_pid)?);
        }
        Ok(out)
    }
}
