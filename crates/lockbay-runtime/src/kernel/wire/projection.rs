use super::{GoalView, LimitsDto, ProcessView};
use crate::kernel::{redaction::redact_text, session_meta::denied_failure};
use lockbay_store::{GoalRecord, ProcessRecord, agent_sessions::AgentSessionMeta};

impl GoalView {
    pub fn from_record(rec: GoalRecord, root_process_id: Option<String>) -> Self {
        Self::from_record_with_meta(rec, root_process_id, None)
    }

    /// 统一首次返回、幂等重放与列表查询的 GoalView 投影；仅暴露只读关联字段，绝不暴露 Provider 会话 ID。
    pub fn from_record_with_meta(
        rec: GoalRecord,
        root_process_id: Option<String>,
        meta: Option<&AgentSessionMeta>,
    ) -> Self {
        let mut view = Self {
            goal_id: rec.goal_id.to_string(),
            workspace_id: rec.workspace_id,
            title: redact_text(&rec.title),
            prompt: redact_text(&rec.prompt),
            state: rec.state.as_str().into(),
            permission_mode: rec.permission_mode.as_str().into(),
            isolation_mode: rec.isolation_mode.as_str().into(),
            generation: rec.generation,
            model_name: rec.model_name,
            reasoning_effort: rec.reasoning_effort,
            reference_dirs: rec
                .reference_dirs
                .into_iter()
                .map(|d| redact_text(&d))
                .collect(),
            usage_limits: LimitsDto::from(&rec.usage_limits),
            root_process_id,
            created_at: rec.created_at,
            updated_at: rec.updated_at,
            source_goal_id: None,
            can_resume: false,
            resume_reason: None,
        };
        if let Some(meta) = meta {
            let denied = meta.failure_reason.as_deref().is_some_and(denied_failure);
            view.source_goal_id = meta.source_goal_id.as_ref().map(ToString::to_string);
            view.can_resume = view.state == "FAILED" && meta.resumable && !denied;
            view.resume_reason = meta.failure_reason.clone();
        }
        view
    }
}

impl From<ProcessRecord> for ProcessView {
    fn from(rec: ProcessRecord) -> Self {
        Self {
            process_id: rec.process_id.to_string(),
            goal_id: rec.goal_id.to_string(),
            parent_id: rec.parent_id.map(|id| id.to_string()),
            kind: rec.kind.as_str().into(),
            state: rec.state.as_str().into(),
            isolation_mode: rec.isolation_mode.as_str().into(),
            context_mode: rec.context_mode.as_str().into(),
            cap_mask: rec.cap_mask.bits(),
            depth: rec.depth,
            generation: rec.generation,
            preset_id: rec.preset_id,
            model_name: rec.model_name,
            reasoning_effort: rec.reasoning_effort,
            worktree_path: rec.worktree_path,
            snapshot_commit: rec.snapshot_commit,
            exit_summary: rec.exit_summary.map(|s| redact_text(&s)),
            created_at: rec.created_at,
            updated_at: rec.updated_at,
        }
    }
}
