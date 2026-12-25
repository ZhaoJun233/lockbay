use super::{AgentOsKernel, CreateGoalCall};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::{
        child_prep::{rollback_error, validate_goal_policy},
        model::{resolve_model_name, resolve_reasoning_effort},
        root_guard::{RootConfig, spawn_root},
        rpc_wire::KernelNotice,
        wire::{CreateGoalRequest, GoalView},
    },
    manual::Terminals,
    skills::{SkillRegistry, write_index_file},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::GoalId;
use lockbay_store::{NewGoal, agent_sessions::NewAgentSessionMeta, usage::Limits};
use std::path::Path;

impl AgentOsKernel {
    pub fn create_goal(
        &self,
        workspace_id: &str,
        repo_root: &Path,
        terminals: Terminals,
        req: CreateGoalRequest,
    ) -> Result<GoalView> {
        self.create_goal_seeded(CreateGoalCall {
            workspace_id,
            repo_root,
            terminals,
            req,
            seed: None,
        })
    }

    /// 建行前先完成技能索引（失败零残留）；恢复种子与首帧同事务写入，供续接启动读取 Provider 会话。
    pub(in crate::kernel) fn create_goal_seeded(
        &self,
        call: CreateGoalCall<'_>,
    ) -> Result<GoalView> {
        let CreateGoalCall {
            workspace_id,
            repo_root,
            terminals,
            req,
            seed,
        } = call;
        if self.inner.is_shutting_down() {
            return Err(E::Conflict("Daemon is shutting down".into()));
        }
        self.inner.ensure_reconciled(workspace_id)?;
        let (permission_mode, isolation_mode, ref_strings, policy_gate) =
            validate_goal_policy(repo_root, &req)?;
        let model_name = resolve_model_name(
            &req.preset_id,
            req.model_name.as_deref(),
            req.custom_cmd.as_deref(),
        )?;
        let reasoning_effort =
            resolve_reasoning_effort(&req.preset_id, req.reasoning_effort.as_deref())?;
        let goal_id: GoalId = format!("goal-{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
            .parse()
            .map_err(|_| E::Invalid("failed to allocate goal_id".into()))?;
        let limits = req
            .usage_limits
            .as_ref()
            .map(Limits::from)
            .unwrap_or_default();
        let db = db_path(repo_root)?;
        let runtime_dir = repo_root.join(".lockbay/runtime").join(goal_id.as_str());
        let skills_index_path = runtime_dir.join("skills-index.json");
        let skills = SkillRegistry::load(&self.inner.data_dir, Some(repo_root))
            .map_err(|err| E::Invalid(err.to_string()))?;
        let mut skills_index = skills.index();
        if !crate::kernel::provider::is_same_package_cli_available() {
            skills_index.skills.retain(|s| s.id != "lockbay.kernel");
        }
        if let Err(err) = write_index_file(&skills_index, &skills_index_path) {
            let _ = std::fs::remove_dir_all(&runtime_dir);
            return Err(E::Invalid(err.to_string()));
        }
        let max_turns_cfg = req.max_turns.unwrap_or(32).max(1);
        let threshold_cfg = req.context_threshold_pct.unwrap_or(80).clamp(10, 100);
        let title = req.title;
        let prompt = req.prompt.clone();
        let max_exec_ms = req.max_exec_ms;
        let proc_id = crate::kernel::root_guard::allocate_root_id()?;
        let meta = NewAgentSessionMeta {
            goal_id: goal_id.clone(),
            process_id: Some(proc_id.to_string()),
            source_goal_id: seed.as_ref().map(|s| s.source_goal_id.clone()),
            confirmed_seq: seed.as_ref().map_or(0, |s| s.confirmed_seq),
            provider_session_id: seed.and_then(|s| s.provider_session_id),
            failure_reason: None,
            idempotency_key: None,
            resumable: true,
            max_turns: Some(max_turns_cfg),
            context_threshold_pct: Some(threshold_cfg),
            max_exec_ms,
        };
        let goal = self
            .inner
            .with_board(&db, |board| {
                crate::kernel::control_events::create_goal(
                    &self.inner,
                    board,
                    &NewGoal {
                        goal_id: goal_id.clone(),
                        workspace_id: workspace_id.to_owned(),
                        title,
                        prompt: prompt.clone(),
                        permission_mode,
                        isolation_mode,
                        model_name: model_name.clone(),
                        reasoning_effort: reasoning_effort.clone(),
                        reference_dirs: ref_strings,
                        usage_limits: limits,
                    },
                    Some(&meta),
                )
            })
            .inspect_err(|_| {
                let _ = std::fs::remove_dir_all(&runtime_dir);
            })?;
        let cfg = RootConfig {
            workspace_id: workspace_id.to_owned(),
            repo_root: repo_root.to_path_buf(),
            db_path: db.clone(),
            goal_id: goal_id.clone(),
            prompt: prompt.clone(),
            preset_id: req.preset_id,
            model_name,
            reasoning_effort,
            custom_cmd: req.custom_cmd,
            isolation_mode,
            permission_mode,
            skills_index_path,
            max_turns: max_turns_cfg,
            context_threshold_pct: threshold_cfg,
            terminals,
            policy_gate,
            max_exec_ms,
        };
        let spawned = spawn_root(&self.inner, cfg, (1, proc_id), &prompt, None);
        let (_live, root_proc) = match spawned {
            Ok(pair) => pair,
            Err(err) => {
                let _ = std::fs::remove_dir_all(&runtime_dir);
                return Err(rollback_error(
                    err,
                    crate::kernel::control_events::fail_goal_rollback(&self.inner, &db, &goal_id),
                ));
            }
        };
        self.inner
            .budgets
            .set_goal_exec_limit(goal_id.clone(), max_exec_ms);
        let view = self.inner.with_board(&db, |board| {
            let rec = board
                .get_goal(&goal_id)
                .map_err(map_board_err)?
                .unwrap_or(goal);
            crate::kernel::session_meta::goal_view_with_meta(board, rec, Some(root_proc.process_id))
        })?;
        self.inner.emit(KernelNotice::GoalUpdated {
            workspace_id: workspace_id.to_owned(),
            payload: view.clone(),
        });
        Ok(view)
    }
}
