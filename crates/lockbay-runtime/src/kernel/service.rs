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
use lockbay_store::{
    Blackboard, NewGoal, NewTranscriptEvent, agent_sessions::NewAgentSessionMeta, usage::Limits,
};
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
    pub budgets: BudgetTracker, pub merge_lock: Mutex<()>,
    pub transcripts: Mutex<HashMap<GoalId, broadcast::Sender<TranscriptEventView>>>, pub transcript_io: Mutex<()>,
    pub boards: super::board_pool::Registry,
    pub notify: Mutex<Option<KernelNotify>>, pub coord: super::coordination::GoalCoordinator,
    pub runner: Arc<dyn super::runner::ExecutionRunner>,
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

impl KernelInner {
    pub(super) fn emit(&self, notice: KernelNotice) {
        let callback = self
            .notify
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(cb) = callback {
            cb(notice);
        }
    }

    pub(super) fn transcript_tx(&self, goal_id: &GoalId) -> broadcast::Sender<TranscriptEventView> {
        let mut guard = self.transcripts.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(goal_id.clone())
            .or_insert_with(|| broadcast::channel(512).0)
            .clone()
    }

    /// 复用每个 DB 的常驻连接：既避免逐行开关连接的开销，也防止最后一个连接关闭时 Windows 删除 WAL/SHM 引发瞬时 os error 5。
    pub(super) fn with_board<T>(
        &self,
        db_path: &Path,
        f: impl FnOnce(&mut Blackboard) -> Result<T>,
    ) -> Result<T> {
        let mut board = self.boards.checkout(db_path).map_err(map_board_err)?;
        f(&mut board)
    }

    /// 串行化 SQLite 落盘与广播发布，杜绝多线程并发写库时 `seq` 乱序广播。
    pub(super) fn append_and_publish_transcript(
        &self,
        db_path: &Path,
        ev: &NewTranscriptEvent,
    ) -> Result<TranscriptEventView> {
        let _guard = self.transcript_io.lock().unwrap_or_else(|e| e.into_inner());
        let safe = NewTranscriptEvent {
            goal_id: ev.goal_id.clone(),
            process_id: ev.process_id.clone(),
            kind: ev.kind,
            payload_json: super::redaction::project_payload_json(ev.kind, &ev.payload_json),
        };
        let stored = self.with_board(db_path, |board| {
            board.append_transcript(&safe).map_err(map_board_err)
        })?;
        let view = TranscriptEventView::from(stored);
        let _ = self.transcript_tx(&ev.goal_id).send(view.clone());
        Ok(view)
    }
    pub(super) fn prune_transcript_if_idle(&self, goal_id: &GoalId) {
        let mut guard = self.transcripts.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .get(goal_id)
            .is_some_and(|tx| tx.receiver_count() == 0)
        {
            guard.remove(goal_id);
        }
    }
}

#[derive(Clone)]
pub struct AgentOsKernel {
    pub(super) inner: Arc<KernelInner>,
}

impl AgentOsKernel {
    pub fn new(data_dir: PathBuf, api_port: u16, notify: Option<KernelNotify>) -> Self {
        let mcp_hub = McpHub::from_data_dir(&data_dir).unwrap_or_else(|_| McpHub::new(Vec::new()));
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
                merge_lock: Mutex::new(()),
                transcripts: Mutex::new(HashMap::new()),
                transcript_io: Mutex::new(()),
                boards: Default::default(),
                notify: Mutex::new(notify),
                coord: Default::default(),
                runner: Arc::new(super::runner::OsProcessRunner),
            }),
        }
    }

    #[rustfmt::skip]
    pub fn create_goal(&self, workspace_id: &str, repo_root: &Path, terminals: Terminals, req: CreateGoalRequest) -> Result<GoalView> {
        self.create_goal_seeded(CreateGoalCall { workspace_id, repo_root, terminals, req, seed: None })
    }

    /// 建行前先完成技能索引（失败零残留）；恢复种子在建行后、启动前预写，供续接启动读取 Provider 会话。
    #[rustfmt::skip]
    pub(super) fn create_goal_seeded(&self, call: CreateGoalCall<'_>) -> Result<GoalView> {
        let CreateGoalCall { workspace_id, repo_root, terminals, req, seed } = call;
        if self.inner.is_shutting_down() { return Err(E::Conflict("Daemon is shutting down".into())); }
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
        let (goal, pre_err) = self.inner.with_board(&db, |board| {
            let goal = board.create_goal(&NewGoal {
                goal_id: goal_id.clone(), workspace_id: workspace_id.to_owned(), title,
                prompt: prompt.clone(), permission_mode, isolation_mode, model_name: model_name.clone(),
                reasoning_effort: reasoning_effort.clone(), reference_dirs: ref_strings, usage_limits: limits,
            }).map_err(map_board_err)?;
            let pre_err = match seed {
                Some(seed) => board.upsert_agent_session_meta(&NewAgentSessionMeta {
                    goal_id: goal_id.clone(), process_id: None, source_goal_id: Some(seed.source_goal_id),
                    provider_session_id: seed.provider_session_id, failure_reason: None, confirmed_seq: seed.confirmed_seq,
                    idempotency_key: None, resumable: true, max_turns: Some(max_turns_cfg),
                    context_threshold_pct: Some(threshold_cfg), max_exec_ms,
                }).err(),
                None => None,
            };
            Ok((goal, pre_err))
        })?;
        if let Some(err) = pre_err {
            let _ = std::fs::remove_dir_all(&runtime_dir);
            let original = map_board_err(err);
            return Err(rollback_error(
                original,
                super::session_meta::fail_goal_rollback(&db, &goal_id),
            ));
        }
        let cfg = RootConfig {
            workspace_id: workspace_id.to_owned(), repo_root: repo_root.to_path_buf(), db_path: db.clone(),
            goal_id: goal_id.clone(), prompt: prompt.clone(), preset_id: req.preset_id, model_name,
            reasoning_effort, custom_cmd: req.custom_cmd, isolation_mode, permission_mode, skills_index_path,
            max_turns: max_turns_cfg, context_threshold_pct: threshold_cfg,
            terminals, policy_gate, max_exec_ms,
        };
        let spawned = spawn_root(&self.inner, cfg, 1, &prompt, None);
        let (_live, root_proc) = match spawned {
            Ok(pair) => pair,
            Err(err) => {
                let _ = std::fs::remove_dir_all(&runtime_dir);
                return Err(rollback_error(
                    err,
                    super::session_meta::fail_goal_rollback(&db, &goal_id),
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
