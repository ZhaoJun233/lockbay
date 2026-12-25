use super::{LimitsDto, ResumeGoalRequest};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::{GoalState, IsolationMode, PermissionMode};
use lockbay_store::{
    GoalRecord,
    agent_sessions::AgentSessionMeta,
    usage::{Charge, Limits, UsageAggregate},
};

/// 区分「确知无限」(known=true, value=None) 与「历史未知」(known=false)，避免缺失历史配置被静默放宽。
pub(super) struct SourcePlan {
    pub(super) confirmed_seq: i64,
    pub(super) provider_session_id: Option<String>,
    pub(super) max_turns: Option<u32>,
    pub(super) max_turns_known: bool,
    pub(super) context_threshold_pct: Option<u8>,
    pub(super) max_exec_ms: Option<u64>,
    pub(super) max_exec_known: bool,
}

fn not_resumable(goal: &GoalRecord, code: &str) -> E {
    E::Conflict(format!("Goal {} is not resumable: {code}", goal.goal_id))
}

pub(super) fn validate_key(raw: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let key = raw.trim();
    if key.is_empty() || key.len() > 128 || key.chars().any(char::is_control) {
        return Err(E::Invalid(
            "idempotency_key must be 1-128 non-control characters".into(),
        ));
    }
    Ok(Some(key.to_owned()))
}

fn denied_code(text: &str) -> Option<&'static str> {
    let t = text.to_ascii_lowercase();
    if t.contains("cancel") {
        Some("cancelled")
    } else if t.contains("budget") || t.contains("usage limit") || t.contains("exhaust") {
        Some("budget_exhausted")
    } else if t.contains("permission")
        || t.contains("forbidden")
        || t.contains("policy")
        || t.contains("read-only")
        || t.contains("read_only")
        || t.contains("unauthorized")
    {
        Some("permission_failed")
    } else if t.contains("not_resumable") || t.contains("not resumable") {
        Some("not_resumable")
    } else {
        None
    }
}

pub(super) fn plan_source(
    goal: &GoalRecord,
    meta: Option<&AgentSessionMeta>,
    summaries: &str,
    latest_seq: i64,
) -> Result<SourcePlan> {
    if goal.state == GoalState::Cancelled {
        return Err(not_resumable(goal, "cancelled"));
    }
    if goal.state != GoalState::Failed {
        return Err(E::Conflict(format!(
            "Only FAILED goals can be resumed (current: {})",
            goal.state
        )));
    }
    if let Some(code) = denied_code(summaries) {
        return Err(not_resumable(goal, code));
    }
    if let Some(meta) = meta {
        if let Some(code) = meta.failure_reason.as_deref().and_then(denied_code) {
            return Err(not_resumable(goal, code));
        }
        if !meta.resumable {
            return Err(not_resumable(
                goal,
                meta.failure_reason.as_deref().unwrap_or("not_resumable"),
            ));
        }
        let tracked = meta.max_turns.is_some();
        return Ok(SourcePlan {
            confirmed_seq: meta.confirmed_seq.max(latest_seq).max(0),
            provider_session_id: meta.provider_session_id.clone(),
            max_turns: meta.max_turns,
            max_turns_known: tracked,
            context_threshold_pct: meta.context_threshold_pct,
            max_exec_ms: meta.max_exec_ms,
            max_exec_known: tracked,
        });
    }
    Ok(SourcePlan {
        confirmed_seq: latest_seq.max(0),
        provider_session_id: None,
        max_turns: None,
        max_turns_known: false,
        context_threshold_pct: None,
        max_exec_ms: None,
        max_exec_known: false,
    })
}

fn perm_rank(mode: PermissionMode) -> u8 {
    match mode {
        PermissionMode::Ask => 0,
        PermissionMode::AcceptEdits => 1,
        PermissionMode::Auto => 2,
        PermissionMode::FullAccess => 3,
    }
}

fn iso_rank(mode: IsolationMode) -> u8 {
    match mode {
        IsolationMode::SharedReadOnly => 0,
        IsolationMode::SharedReadWrite => 1,
        IsolationMode::Worktree => 2,
    }
}

pub(super) fn plan_permission(
    goal: &GoalRecord,
    req: &ResumeGoalRequest,
) -> Result<(PermissionMode, IsolationMode)> {
    let permission = match req.permission_mode.as_deref() {
        Some(raw) => raw
            .parse::<PermissionMode>()
            .map_err(|err: lockbay_core::InvalidAgentOsValue| E::Invalid(err.to_string()))?,
        None => goal.permission_mode,
    };
    let isolation = match req.isolation_mode.as_deref() {
        Some(raw) => raw
            .parse::<IsolationMode>()
            .map_err(|err: lockbay_core::InvalidAgentOsValue| E::Invalid(err.to_string()))?,
        None => goal.isolation_mode,
    };
    if perm_rank(permission) > perm_rank(goal.permission_mode) {
        return Err(E::Conflict("resume cannot escalate permission mode".into()));
    }
    if iso_rank(isolation) > iso_rank(goal.isolation_mode) {
        return Err(E::Conflict("resume cannot escalate isolation_mode".into()));
    }
    Ok((permission, isolation))
}

pub(super) fn plan_limits(
    goal: &GoalRecord,
    usage: &UsageAggregate,
    explicit: Option<&LimitsDto>,
) -> Result<Limits> {
    if usage.pending() {
        return Err(E::Conflict(
            "budget_unsettled: source goal has unsettled usage".into(),
        ));
    }
    if let Some(dto) = explicit {
        return Ok(Limits::from(dto));
    }
    if usage.exhausted() {
        return Err(E::Conflict(
            "budget_exhausted: source goal exhausted its usage budget".into(),
        ));
    }
    let source = &goal.usage_limits;
    if !source.enabled() {
        return Ok(Limits::default());
    }
    let tokens = match source.tokens {
        Some(limit) => {
            let remaining = i128::from(limit).saturating_sub(usage.tokens.unwrap_or(0));
            if remaining <= 0 {
                return Err(E::Conflict(
                    "budget_exhausted: source goal has no remaining token budget".into(),
                ));
            }
            Some(i64::try_from(remaining).unwrap_or(i64::MAX))
        }
        None => None,
    };
    let cost = match &source.cost {
        Some(limit) => {
            let used = usage.costs.get(&limit.currency).copied().unwrap_or(0);
            let remaining = i128::from(limit.minor).saturating_sub(used);
            if remaining <= 0 {
                return Err(E::Conflict(
                    "budget_exhausted: source goal has no remaining cost budget".into(),
                ));
            }
            Some(Charge {
                currency: limit.currency.clone(),
                minor: i64::try_from(remaining).unwrap_or(i64::MAX),
            })
        }
        None => None,
    };
    Ok(Limits { tokens, cost })
}

pub(super) fn plan_limits_explicit(
    plan: &SourcePlan,
    req: &ResumeGoalRequest,
) -> Result<(Option<u32>, Option<u64>)> {
    let max_turns = match req.max_turns {
        Some(v) => Some(v.max(1)),
        None if plan.max_turns_known => plan.max_turns,
        None => return Err(E::Conflict(
            "resume_missing_config: source goal max_turns is unknown; supply explicit max_turns"
                .into(),
        )),
    };
    let max_exec_ms = match req.max_exec_ms {
        Some(v) => Some(v),
        None if plan.max_exec_known => plan.max_exec_ms,
        None => {
            return Err(E::Conflict(
                "resume_missing_config: source goal execution limit is unknown; \
                 supply explicit max_exec_ms"
                    .into(),
            ));
        }
    };
    Ok((max_turns, max_exec_ms))
}
