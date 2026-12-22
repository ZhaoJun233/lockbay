use super::{
    UsageStatus,
    usage_decimal::{accumulate_minor, parse_usd_nano},
    usage_meter::MeterCtx,
    usage_parse::{CostInput, EventCost},
    usage_state::ProcessUsageState,
};
use lockbay_core::{UsageCharge, UsageReport, UsageSettlement};
use lockbay_store::{BoardError, usage::Charge};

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
    ctx: &mut MeterCtx<'_>,
    input: ClaudeMessageInput,
) -> Result<UsageStatus, BoardError> {
    if ctx.state.seen.contains(&input.key) {
        return Ok(UsageStatus::Duplicate);
    }
    if let Some(cost) = input.cost {
        let (charge, residual) = resolve_cost(ctx, &input.key, cost)?;
        let settlement = exact_settlement(&input.key, Some(input.tokens), charge);
        let status = ctx.apply(&settlement, residual)?;
        if status == UsageStatus::Applied || status == UsageStatus::Duplicate {
            ctx.state.drop_pending(&input.key);
        }
        if status == UsageStatus::Applied {
            ctx.state.claude_tokens_settled = true;
        }
        return Ok(status);
    }
    // Always defer Claude message tokens until the terminal result so token usage and
    // total_cost_usd settle as a single request, regardless of whether a cost limit is set.
    ctx.state.seen.insert(input.key.clone());
    let (_, precision) = ctx
        .state
        .pending_total()
        .unwrap_or((0, lockbay_core::UsagePrecision::Exact));
    ctx.state.stash_pending(input.key, input.tokens, precision);
    Ok(UsageStatus::Applied)
}

pub(super) fn handle_claude_result(
    ctx: &mut MeterCtx<'_>,
    input: ClaudeResultInput,
) -> Result<UsageStatus, BoardError> {
    if ctx.state.seen.contains(&input.key) {
        return Ok(UsageStatus::Duplicate);
    }
    let pending = ctx.state.pending_total();
    let tokens = match pending {
        Some((value, _)) => Some(value),
        None if ctx.state.claude_tokens_settled => Some(0),
        None => input.tokens,
    };
    if (tokens == Some(0) || tokens.is_none()) && input.cost.is_none() {
        ctx.state.claude_tokens_settled = false;
        if pending.is_some() {
            ctx.state.clear_pending();
        }
        return Ok(UsageStatus::NoUsage);
    }
    let (charge, residual) = match input.cost {
        Some(cost) => resolve_cost(ctx, &input.key, cost)?,
        None => (None, None),
    };
    let settlement = exact_settlement(&input.key, tokens, charge);
    let status = ctx.apply(&settlement, residual)?;
    if status != UsageStatus::NoUsage {
        ctx.state.seen.insert(input.key);
        if pending.is_some() {
            ctx.state.clear_pending();
        }
        ctx.state.claude_tokens_settled = false;
    }
    Ok(status)
}

pub(super) fn settle_event(
    ctx: &mut MeterCtx<'_>,
    request: Settlement,
) -> Result<UsageStatus, BoardError> {
    let Settlement { key, tokens, cost } = request;
    let (charge, residual) = match cost {
        Some(cost) => resolve_cost(ctx, &key, cost)?,
        None => (None, None),
    };
    let settlement = exact_settlement(&key, tokens, charge);
    ctx.apply(&settlement, residual)
}

type ResolvedCost = (Option<Charge>, Option<(String, i128)>);

fn resolve_cost(
    ctx: &MeterCtx<'_>,
    key: &str,
    cost: EventCost,
) -> Result<ResolvedCost, BoardError> {
    // 重放已结算请求时沿用已落库费用，避免重复推进舍入残差导致与旧值冲突。
    if let Some(stored) = ctx.board.process_usage_request_charge(ctx.proc_id, key)? {
        return Ok((Some(stored), None));
    }
    Ok(match resolve_charge(ctx.state, &cost) {
        Some((charge, update)) => (Some(charge), Some(update)),
        None => (None, None),
    })
}

fn exact_settlement(key: &str, tokens: Option<i64>, charge: Option<Charge>) -> UsageSettlement {
    UsageSettlement {
        request_id: key.to_owned(),
        tokens: match tokens {
            Some(value) => UsageReport::Exact(value),
            None => UsageReport::Missing,
        },
        cost: match charge {
            Some(Charge { currency, minor }) => UsageReport::Exact(UsageCharge { currency, minor }),
            None => UsageReport::Missing,
        },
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
