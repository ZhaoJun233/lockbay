use super::{
    service::{AgentOsKernel, CreateGoalCall, ResumeSeed},
    wire::{CreateGoalRequest, GoalView, LimitsDto},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{GoalId, GoalState, IsolationMode, PermissionMode, ProcessKind};
use lockbay_store::{
    GoalRecord,
    agent_sessions::{AgentSessionMeta, NewAgentSessionMeta},
    usage::{Charge, Limits, Usage},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[rustfmt::skip]
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResumeGoalRequest {
    #[serde(default)] pub idempotency_key: Option<String>,
    #[serde(default)] pub title: Option<String>,
    #[serde(default)] pub prompt: Option<String>,
    #[serde(default)] pub preset_id: Option<String>,
    #[serde(default)] pub model_name: Option<String>,
    #[serde(default)] pub reasoning_effort: Option<String>,
    #[serde(default)] pub custom_cmd: Option<String>,
    #[serde(default)] pub permission_mode: Option<String>,
    #[serde(default)] pub isolation_mode: Option<String>,
    #[serde(default)] pub usage_limits: Option<LimitsDto>,
    #[serde(default)] pub max_turns: Option<u32>,
    #[serde(default)] pub context_threshold_pct: Option<u8>,
    #[serde(default)] pub max_exec_ms: Option<u64>,
}

#[rustfmt::skip]
impl ResumeGoalRequest {
    pub fn resolve_key(&mut self, header: Option<&str>) {
        if self.idempotency_key.is_none() {
            self.idempotency_key = header.map(str::trim).filter(|s| !s.is_empty()).map(str::to_owned);
        }
    }
}

/// 区分「确知无限」(known=true, value=None) 与「历史未知」(known=false)，避免缺失历史配置被静默放宽。
#[rustfmt::skip]
struct SourcePlan {
    confirmed_seq: i64, provider_session_id: Option<String>,
    max_turns: Option<u32>, max_turns_known: bool, context_threshold_pct: Option<u8>,
    max_exec_ms: Option<u64>, max_exec_known: bool,
}

#[rustfmt::skip]
fn not_resumable(goal: &GoalRecord, code: &str) -> E { E::Conflict(format!("Goal {} is not resumable: {code}", goal.goal_id)) }

#[rustfmt::skip]
fn validate_key(raw: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = raw else { return Ok(None); };
    let key = raw.trim();
    if key.is_empty() || key.len() > 128 || key.chars().any(char::is_control) {
        return Err(E::Invalid("idempotency_key must be 1-128 non-control characters".into()));
    }
    Ok(Some(key.to_owned()))
}

#[rustfmt::skip]
fn denied_code(text: &str) -> Option<&'static str> {
    let t = text.to_ascii_lowercase();
    if t.contains("cancel") { Some("cancelled") }
    else if t.contains("budget") || t.contains("usage limit") || t.contains("exhaust") { Some("budget_exhausted") }
    else if t.contains("permission") || t.contains("forbidden") || t.contains("policy") || t.contains("read-only") || t.contains("read_only") || t.contains("unauthorized") { Some("permission_failed") }
    else if t.contains("not_resumable") || t.contains("not resumable") { Some("not_resumable") }
    else { None }
}

#[rustfmt::skip]
fn plan_source(goal: &GoalRecord, meta: Option<&AgentSessionMeta>, summaries: &str, latest_seq: i64) -> Result<SourcePlan> {
    if goal.state == GoalState::Cancelled { return Err(not_resumable(goal, "cancelled")); }
    if goal.state != GoalState::Failed { return Err(E::Conflict(format!("Only FAILED goals can be resumed (current: {})", goal.state))); }
    if let Some(code) = denied_code(summaries) { return Err(not_resumable(goal, code)); }
    if let Some(meta) = meta {
        if let Some(code) = meta.failure_reason.as_deref().and_then(denied_code) { return Err(not_resumable(goal, code)); }
        if !meta.resumable { return Err(not_resumable(goal, meta.failure_reason.as_deref().unwrap_or("not_resumable"))); }
        let tracked = meta.max_turns.is_some();
        return Ok(SourcePlan {
            confirmed_seq: meta.confirmed_seq.max(latest_seq).max(0),
            provider_session_id: meta.provider_session_id.clone(),
            max_turns: meta.max_turns, max_turns_known: tracked, context_threshold_pct: meta.context_threshold_pct,
            max_exec_ms: meta.max_exec_ms, max_exec_known: tracked,
        });
    }
    Ok(SourcePlan { confirmed_seq: latest_seq.max(0), provider_session_id: None, max_turns: None, max_turns_known: false, context_threshold_pct: None, max_exec_ms: None, max_exec_known: false })
}

#[rustfmt::skip]
fn perm_rank(mode: PermissionMode) -> u8 {
    match mode { PermissionMode::Ask => 0, PermissionMode::AcceptEdits => 1, PermissionMode::Auto => 2, PermissionMode::FullAccess => 3 }
}

#[rustfmt::skip]
fn iso_rank(mode: IsolationMode) -> u8 {
    match mode { IsolationMode::SharedReadOnly => 0, IsolationMode::SharedReadWrite => 1, IsolationMode::Worktree => 2 }
}

#[rustfmt::skip]
fn plan_permission(goal: &GoalRecord, req: &ResumeGoalRequest) -> Result<(PermissionMode, IsolationMode)> {
    let permission = match req.permission_mode.as_deref() {
        Some(raw) => raw.parse::<PermissionMode>().map_err(|err: lockbay_core::InvalidAgentOsValue| E::Invalid(err.to_string()))?,
        None => goal.permission_mode,
    };
    let isolation = match req.isolation_mode.as_deref() {
        Some(raw) => raw.parse::<IsolationMode>().map_err(|err: lockbay_core::InvalidAgentOsValue| E::Invalid(err.to_string()))?,
        None => goal.isolation_mode,
    };
    if perm_rank(permission) > perm_rank(goal.permission_mode) { return Err(E::Conflict("resume cannot escalate permission mode".into())); }
    if iso_rank(isolation) > iso_rank(goal.isolation_mode) { return Err(E::Conflict("resume cannot escalate isolation_mode".into())); }
    Ok((permission, isolation))
}

#[rustfmt::skip]
fn plan_limits(goal: &GoalRecord, usage: &Usage, explicit: Option<&LimitsDto>) -> Result<Limits> {
    if usage.pending() { return Err(E::Conflict("budget_unsettled: source goal has unsettled usage".into())); }
    if let Some(dto) = explicit { return Ok(Limits::from(dto)); }
    if usage.exhausted() { return Err(E::Conflict("budget_exhausted: source goal exhausted its usage budget".into())); }
    let source = &goal.usage_limits;
    if !source.enabled() { return Ok(Limits::default()); }
    let tokens = match source.tokens {
        Some(limit) => {
            let remaining = i128::from(limit).saturating_sub(usage.tokens.unwrap_or(0));
            if remaining <= 0 { return Err(E::Conflict("budget_exhausted: source goal has no remaining token budget".into())); }
            Some(i64::try_from(remaining).unwrap_or(i64::MAX))
        }
        None => None,
    };
    let cost = match &source.cost {
        Some(limit) => {
            let used = usage.costs.get(&limit.currency).copied().unwrap_or(0);
            let remaining = i128::from(limit.minor).saturating_sub(used);
            if remaining <= 0 { return Err(E::Conflict("budget_exhausted: source goal has no remaining cost budget".into())); }
            Some(Charge { currency: limit.currency.clone(), minor: i64::try_from(remaining).unwrap_or(i64::MAX) })
        }
        None => None,
    };
    Ok(Limits { tokens, cost })
}

#[rustfmt::skip]
fn plan_limits_explicit(plan: &SourcePlan, req: &ResumeGoalRequest) -> Result<(Option<u32>, Option<u64>)> {
    let max_turns = match req.max_turns {
        Some(v) => Some(v.max(1)),
        None if plan.max_turns_known => plan.max_turns,
        None => return Err(E::Conflict("resume_missing_config: source goal max_turns is unknown; supply explicit max_turns".into())),
    };
    let max_exec_ms = match req.max_exec_ms {
        Some(v) => Some(v),
        None if plan.max_exec_known => plan.max_exec_ms,
        None => return Err(E::Conflict("resume_missing_config: source goal execution limit is unknown; supply explicit max_exec_ms".into())),
    };
    Ok((max_turns, max_exec_ms))
}

#[rustfmt::skip]
impl AgentOsKernel {
    pub fn resume_goal(&self, repo_root: &Path, terminals: Terminals, source_goal_id: &GoalId, req: ResumeGoalRequest) -> Result<GoalView> {
        if self.inner.is_shutting_down() { return Err(E::Conflict("Daemon is shutting down".into())); }
        let key = validate_key(req.idempotency_key.as_deref())?;
        let db = db_path(repo_root)?;
        if !db.exists() { return Err(E::Missing(format!("Goal not found: {source_goal_id}"))); }
        let lock = self.inner.coord.goal_lock(source_goal_id);
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let goal = board.get_goal(source_goal_id).map_err(map_board_err)?.ok_or_else(|| E::Missing(format!("Goal not found: {source_goal_id}")))?;
        if let Some(key) = key.as_deref()
            && let Some(existing) = board.find_agent_session_by_idempotency_key(key).map_err(map_board_err)?
        {
            if existing.source_goal_id.as_ref() == Some(source_goal_id) && existing.goal_id != *source_goal_id
                && let Some(rec) = board.get_goal(&existing.goal_id).map_err(map_board_err)?
            {
                let root_pid = board.list_processes(&existing.goal_id).map_err(map_board_err)?.into_iter()
                    .filter(|p| p.kind == ProcessKind::Root).max_by_key(|p| p.generation).map(|p| p.process_id.to_string());
                return super::session_meta::goal_view_with_meta(&board, rec, root_pid);
            }
            return Err(E::Conflict("idempotency_key already used for another resume".into()));
        }
        let procs = board.list_processes(source_goal_id).map_err(map_board_err)?;
        let summaries = procs.iter().filter_map(|p| p.exit_summary.as_deref()).collect::<Vec<_>>().join("\n");
        let latest_seq = board.latest_transcript_seq(source_goal_id).map_err(map_board_err)?;
        let meta = board.get_agent_session_meta(source_goal_id).map_err(map_board_err)?;
        let plan = plan_source(&goal, meta.as_ref(), &summaries, latest_seq)?;
        let (max_turns, max_exec_ms) = plan_limits_explicit(&plan, &req)?;
        let usage = board.goal_usage(source_goal_id).map_err(map_board_err)?;
        let limits = plan_limits(&goal, &usage, req.usage_limits.as_ref())?;
        let (permission, isolation) = plan_permission(&goal, &req)?;
        let root_proc = procs.iter().filter(|p| p.kind == ProcessKind::Root).max_by_key(|p| p.generation);
        let source_preset = root_proc.map(|p| p.preset_id.clone()).unwrap_or_else(|| "claude".into());
        let preset_id = req.preset_id.clone().unwrap_or(source_preset.clone());
        if preset_id == "shell" && req.prompt.is_none() {
            return Err(E::Conflict("resume_missing_config: shell goal history cannot be replayed; supply an explicit prompt".into()));
        }
        if preset_id == "custom" && req.custom_cmd.as_deref().map(str::trim).is_none_or(str::is_empty) {
            return Err(E::Conflict("resume_missing_config: custom goal requires explicit custom_cmd".into()));
        }
        let same_preset = preset_id == source_preset;
        let source_model = root_proc.and_then(|p| p.model_name.clone()).or_else(|| goal.model_name.clone());
        let source_effort = root_proc.and_then(|p| p.reasoning_effort.clone()).or_else(|| goal.reasoning_effort.clone());
        let model_name = req.model_name.clone().or_else(|| same_preset.then_some(source_model).flatten());
        let reasoning_effort = req.reasoning_effort.clone().or_else(|| same_preset.then_some(source_effort).flatten());
        let context_threshold_pct = req.context_threshold_pct.or(plan.context_threshold_pct).map(|v| v.clamp(10, 100));
        let provider_session_id = plan.provider_session_id.clone().filter(|_| same_preset);
        let create_req = CreateGoalRequest {
            title: req.title.clone().unwrap_or_else(|| goal.title.clone()),
            prompt: req.prompt.clone().unwrap_or_else(|| goal.prompt.clone()),
            preset_id, model_name, reasoning_effort, custom_cmd: req.custom_cmd.clone(),
            permission_mode: permission.as_str().into(), isolation_mode: isolation.as_str().into(),
            reference_dirs: goal.reference_dirs.clone(),
            usage_limits: limits.enabled().then(|| LimitsDto::from(&limits)),
            max_turns, context_threshold_pct, max_exec_ms,
        };
        let workspace_id = goal.workspace_id.clone();
        drop(board);
        let seed = ResumeSeed { source_goal_id: source_goal_id.clone(), provider_session_id: provider_session_id.clone(), confirmed_seq: plan.confirmed_seq };
        let created = self.create_goal_seeded(CreateGoalCall { workspace_id: &workspace_id, repo_root, terminals, req: create_req, seed: Some(seed) })?;
        let new_goal_id: GoalId = created.goal_id.parse().map_err(|_| E::Invalid("new goal_id is invalid".into()))?;
        let mut board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let result = board.upsert_agent_session_meta(&NewAgentSessionMeta {
            goal_id: new_goal_id.clone(), process_id: created.root_process_id.clone(),
            source_goal_id: Some(source_goal_id.clone()), provider_session_id,
            failure_reason: None, confirmed_seq: plan.confirmed_seq, idempotency_key: key,
            resumable: true, max_turns, context_threshold_pct, max_exec_ms,
        });
        if let Err(err) = result {
            drop(board);
            let _ = self.cancel_goal(repo_root, &new_goal_id);
            return Err(map_board_err(err));
        }
        let rec = board.get_goal(&new_goal_id).map_err(map_board_err)?.ok_or_else(|| E::Missing("resumed goal disappeared".into()))?;
        super::session_meta::goal_view_with_meta(&board, rec, created.root_process_id.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_store::usage::Limits;
    use std::collections::BTreeMap;

    fn goal(state: GoalState) -> GoalRecord {
        GoalRecord {
            goal_id: "goal-source01".parse().unwrap_or_else(|_| unreachable!()),
            workspace_id: "ws-0123456789ab".into(),
            title: "t".into(),
            prompt: "p".into(),
            state,
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            generation: 1,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: Vec::new(),
            usage_limits: Limits::default(),
            created_at: "t".into(),
            updated_at: "t".into(),
        }
    }

    fn meta(resumable: bool, reason: Option<&str>) -> AgentSessionMeta {
        AgentSessionMeta {
            goal_id: "goal-source01".parse().unwrap_or_else(|_| unreachable!()),
            process_id: None,
            source_goal_id: None,
            provider_session_id: None,
            failure_reason: reason.map(str::to_owned),
            confirmed_seq: 9,
            idempotency_key: None,
            resumable,
            max_turns: Some(7),
            context_threshold_pct: Some(70),
            max_exec_ms: Some(1234),
            created_at: "t".into(),
            updated_at: "t".into(),
        }
    }

    #[test]
    fn source_plan_rejects_non_resumable_and_accepts_transient_failures() {
        let active = plan_source(&goal(GoalState::Active), None, "", 0);
        assert!(matches!(active, Err(E::Conflict(_))));
        let cancelled = plan_source(&goal(GoalState::Cancelled), None, "", 0);
        assert!(matches!(cancelled, Err(E::Conflict(_))));
        let budget = plan_source(
            &goal(GoalState::Failed),
            None,
            "Goal usage budget exhausted",
            0,
        );
        assert!(matches!(budget, Err(E::Conflict(_))));
        let perm = plan_source(&goal(GoalState::Failed), None, "Permission changed", 0);
        assert!(matches!(perm, Err(E::Conflict(_))));
        let blocked_meta = plan_source(
            &goal(GoalState::Failed),
            Some(&meta(false, Some("not_resumable"))),
            "",
            0,
        );
        assert!(matches!(blocked_meta, Err(E::Conflict(_))));
        let ok = plan_source(
            &goal(GoalState::Failed),
            None,
            "Reaped on daemon startup sweep",
            12,
        );
        let Ok(plan) = ok else {
            panic!("interrupted goal must be resumable");
        };
        assert_eq!(plan.confirmed_seq, 12);
        assert!(!plan.max_turns_known && !plan.max_exec_known);
        let crash = plan_source(&goal(GoalState::Failed), None, "exited with code 1", 4);
        assert!(matches!(crash, Ok(plan) if plan.confirmed_seq == 4));
        let with_meta = plan_source(
            &goal(GoalState::Failed),
            Some(&meta(true, Some("interrupted"))),
            "",
            0,
        );
        assert!(
            matches!(with_meta, Ok(plan) if plan.confirmed_seq == 9 && plan.max_turns == Some(7))
        );
    }

    #[test]
    fn unknown_history_limits_require_explicit_values_but_known_unlimited_passes() {
        let legacy = plan_source(&goal(GoalState::Failed), None, "crash", 1)
            .unwrap_or_else(|_| unreachable!());
        assert!(matches!(
            plan_limits_explicit(&legacy, &ResumeGoalRequest::default()),
            Err(E::Conflict(_))
        ));
        let explicit = ResumeGoalRequest {
            max_turns: Some(3),
            max_exec_ms: Some(12000),
            ..Default::default()
        };
        assert!(matches!(
            plan_limits_explicit(&legacy, &explicit),
            Ok((Some(3), Some(12000)))
        ));
        let mut current = meta(true, Some("transient_process_crash"));
        current.max_turns = Some(7);
        current.max_exec_ms = None;
        let known = plan_source(&goal(GoalState::Failed), Some(&current), "", 0)
            .unwrap_or_else(|_| unreachable!());
        assert!(known.max_turns_known && known.max_exec_known);
        assert!(matches!(
            plan_limits_explicit(&known, &ResumeGoalRequest::default()),
            Ok((Some(7), None))
        ));
        current.max_turns = None;
        let unknown = plan_source(&goal(GoalState::Failed), Some(&current), "", 0)
            .unwrap_or_else(|_| unreachable!());
        assert!(matches!(
            plan_limits_explicit(&unknown, &ResumeGoalRequest::default()),
            Err(E::Conflict(_))
        ));
    }

    #[test]
    fn permission_plan_is_non_escalating_and_budget_plans_remaining() {
        let src = GoalRecord {
            usage_limits: Limits {
                tokens: Some(100),
                cost: Some(Charge {
                    currency: "USD".into(),
                    minor: 50,
                }),
            },
            ..goal(GoalState::Failed)
        };
        let up = plan_permission(
            &src,
            &ResumeGoalRequest {
                permission_mode: Some("full_access".into()),
                ..Default::default()
            },
        );
        assert!(matches!(up, Err(E::Conflict(_))));
        let iso_up = plan_permission(
            &src,
            &ResumeGoalRequest {
                isolation_mode: Some("worktree".into()),
                ..Default::default()
            },
        );
        assert!(matches!(iso_up, Err(E::Conflict(_))));
        let down = plan_permission(
            &src,
            &ResumeGoalRequest {
                permission_mode: Some("ask".into()),
                ..Default::default()
            },
        );
        assert!(matches!(down, Ok((PermissionMode::Ask, _))));
        let usage = Usage {
            limits: src.usage_limits.clone(),
            tokens: Some(40),
            costs: BTreeMap::from([("USD".to_string(), 20)]),
            requests: 2,
            missing_tokens: 0,
            missing_cost: 0,
        };
        let remaining = plan_limits(&src, &usage, None);
        assert!(
            matches!(remaining, Ok(l) if l.tokens == Some(60) && l.cost.as_ref().is_some_and(|c| c.minor == 30))
        );
        let exhausted = Usage {
            tokens: Some(100),
            ..usage.clone()
        };
        assert!(matches!(
            plan_limits(&src, &exhausted, None),
            Err(E::Conflict(_))
        ));
        let pending = Usage {
            missing_tokens: 1,
            ..usage
        };
        assert!(matches!(
            plan_limits(&src, &pending, None),
            Err(E::Conflict(_))
        ));
        let explicit = LimitsDto {
            tokens: Some(5),
            cost: None,
        };
        assert!(matches!(
            plan_limits(&src, &exhausted, Some(&explicit)),
            Ok(l) if l.tokens == Some(5)
        ));
    }

    #[test]
    fn idempotency_keys_validate_and_headers_fill_missing_body_key() {
        assert!(validate_key(None).is_ok_and(|v| v.is_none()));
        assert!(matches!(validate_key(Some("   ")), Err(E::Invalid(_))));
        assert!(matches!(
            validate_key(Some(&"k".repeat(129))),
            Err(E::Invalid(_))
        ));
        let mut req = ResumeGoalRequest::default();
        req.resolve_key(Some("  key-1 "));
        assert_eq!(req.idempotency_key.as_deref(), Some("key-1"));
        let mut req2 = ResumeGoalRequest {
            idempotency_key: Some("body".into()),
            ..Default::default()
        };
        req2.resolve_key(Some("header"));
        assert_eq!(req2.idempotency_key.as_deref(), Some("body"));
    }
}
