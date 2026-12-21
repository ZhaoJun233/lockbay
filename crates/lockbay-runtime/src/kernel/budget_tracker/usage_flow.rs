use super::{
    UsageStatus,
    usage_decimal::{accumulate_minor, parse_usd_nano},
    usage_parse::{CostInput, EventCost},
    usage_state::ProcessUsageState,
};
use lockbay_core::{GoalId, ProcessId};
use lockbay_store::{
    Blackboard, BoardError,
    usage::{Charge, UsageApply, UsageRequest},
};

pub(super) struct ClaudeMessageInput {
    pub(super) key: String,
    pub(super) tokens: i64,
    pub(super) cost: Option<EventCost>,
}

pub(super) struct ClaudeResultInput {
    pub(super) key: String,
    pub(super) tokens: Option<i64>,
    pub(super) cost: Option<EventCost>,
}

pub(super) struct Settlement {
    pub(super) key: String,
    pub(super) tokens: Option<i64>,
    pub(super) cost: Option<EventCost>,
}

pub(super) fn handle_claude_message(
    board: &mut Blackboard,
    state: &mut ProcessUsageState,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    input: ClaudeMessageInput,
) -> Result<UsageStatus, BoardError> {
    if state.seen.contains(&input.key) {
        return Ok(UsageStatus::Duplicate);
    }
    if let Some(cost) = input.cost {
        let key = input.key;
        let status = settle_event(
            board,
            state,
            goal_id,
            proc_id,
            Settlement {
                key: key.clone(),
                tokens: Some(input.tokens),
                cost: Some(cost),
            },
        )?;
        if matches!(status, UsageStatus::Applied | UsageStatus::Duplicate) {
            state.seen.insert(key);
            if status == UsageStatus::Applied {
                state.claude_tokens_settled = true;
            }
        }
        return Ok(status);
    }
    // Always defer Claude message tokens until the terminal result so token usage and
    // total_cost_usd settle as a single request, regardless of whether a cost limit is set.
    state.seen.insert(input.key);
    state.pending_tokens = state.pending_tokens.saturating_add(input.tokens);
    Ok(UsageStatus::Applied)
}

pub(super) fn handle_claude_result(
    board: &mut Blackboard,
    state: &mut ProcessUsageState,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    input: ClaudeResultInput,
) -> Result<UsageStatus, BoardError> {
    if state.seen.contains(&input.key) {
        return Ok(UsageStatus::Duplicate);
    }
    let pending = state.pending_tokens;
    let tokens = if pending > 0 {
        Some(pending)
    } else if state.claude_tokens_settled {
        Some(0)
    } else {
        input.tokens
    };
    if (tokens == Some(0) || tokens.is_none()) && input.cost.is_none() {
        state.claude_tokens_settled = false;
        return Ok(UsageStatus::NoUsage);
    }
    let key = input.key;
    let status = settle_event(
        board,
        state,
        goal_id,
        proc_id,
        Settlement {
            key: key.clone(),
            tokens,
            cost: input.cost,
        },
    )?;
    if status != UsageStatus::NoUsage {
        state.seen.insert(key);
        if pending > 0 {
            state.pending_tokens = 0;
        }
        state.claude_tokens_settled = false;
    }
    Ok(status)
}

pub(super) fn settle_event(
    board: &mut Blackboard,
    state: &mut ProcessUsageState,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    request: Settlement,
) -> Result<UsageStatus, BoardError> {
    let Settlement { key, tokens, cost } = request;
    let mut residual_update: Option<(String, i128)> = None;
    // 重放已结算请求时沿用已落库费用，避免重复推进舍入残差导致与旧值冲突。
    let stored_cost = board.process_usage_request_charge(proc_id, &key)?;
    let charge = match (cost, stored_cost) {
        (Some(_), Some(stored)) => Some(stored),
        (None, stored) => stored,
        (Some(cost), None) => {
            let usage = board.goal_usage(goal_id)?;
            let mismatch = usage
                .limits
                .cost
                .as_ref()
                .is_some_and(|limit| limit.currency != cost.currency);
            if mismatch {
                // Keep mismatched currency as a visible missing settlement gap.
                None
            } else {
                match resolve_charge(state, &cost) {
                    Some((charge, update)) => {
                        residual_update = Some(update);
                        Some(charge)
                    }
                    None => None,
                }
            }
        }
    };
    let request = UsageRequest {
        goal_id,
        process_id: proc_id,
        request_id: &key,
        tokens,
        cost: charge,
    };
    match board.apply_process_usage(&request)? {
        UsageApply::Applied(_) => {
            if let Some((currency, residual)) = residual_update {
                state.residual.insert(currency, residual);
            }
            Ok(UsageStatus::Applied)
        }
        UsageApply::Duplicate(_) => Ok(UsageStatus::Duplicate),
    }
}

fn resolve_charge(state: &ProcessUsageState, cost: &EventCost) -> Option<(Charge, (String, i128))> {
    match &cost.input {
        CostInput::Minor(minor) => {
            if *minor < 0 {
                return None;
            }
            let residual = state.residual.get(&cost.currency).copied().unwrap_or(0);
            Some((
                Charge {
                    currency: cost.currency.clone(),
                    minor: *minor,
                },
                (cost.currency.clone(), residual),
            ))
        }
        CostInput::Decimal(raw) => {
            let units = parse_usd_nano(raw)?;
            let mut residual = state.residual.get(&cost.currency).copied().unwrap_or(0);
            let minor = accumulate_minor(&mut residual, units);
            Some((
                Charge {
                    currency: cost.currency.clone(),
                    minor,
                },
                (cost.currency.clone(), residual),
            ))
        }
    }
}
