use super::{
    meter_write::{
        ExistingRow, RowKey, RowValues, charge_parts, conflict, insert_row, load_row, merge_cost,
        merge_tokens, token_parts, write_row,
    },
    report::UsageAggregate,
    v2_read::{goal_limits, legacy_goal_usage, read_goal_report},
};
use crate::{BoardError, StoreError, goals::require_goal, processes::require_process};
use lockbay_core::{GoalId, ProcessId, UsagePrecision, UsageSettlement};
use rusqlite::{Transaction, params};

pub(super) struct ApplyContext<'a> {
    pub goal_id: &'a GoalId,
    pub process_id: &'a ProcessId,
    pub request_id: &'a str,
}

impl ApplyContext<'_> {
    pub(super) fn key(&self) -> RowKey<'_> {
        RowKey {
            request_id: self.request_id,
            goal_id: self.goal_id.as_str(),
            process_id: self.process_id.as_str(),
        }
    }
}

pub(super) enum ApplyMode {
    V2,
    Legacy,
}

pub(super) enum ApplyKind {
    Applied,
    Upgraded,
    Duplicate,
}

pub(super) fn valid_request_id(request_id: &str) -> bool {
    !request_id.is_empty()
        && request_id.len() <= 128
        && request_id.bytes().all(|byte| byte.is_ascii_graphic())
}

fn check_currency_limit(
    tx: &Transaction<'_>,
    goal_id: &GoalId,
    currency: Option<&str>,
) -> Result<(), BoardError> {
    let limits = goal_limits(tx, goal_id)?;
    if let (Some(limit), Some(currency)) = (&limits.cost, currency)
        && limit.currency != currency
    {
        return Err(conflict());
    }
    Ok(())
}

pub(super) fn merge_existing(
    tx: &Transaction<'_>,
    ctx: &ApplyContext<'_>,
    existing: &ExistingRow,
    settlement: &UsageSettlement,
    legacy: bool,
) -> Result<ApplyKind, BoardError> {
    let (tokens, tokens_precision, tokens_changed) =
        merge_tokens(&existing.row, &settlement.tokens)?;
    let (cost, cost_precision, cost_changed) = merge_cost(&existing.row, &settlement.cost)?;
    if existing.row.settled && !tokens_changed && !cost_changed {
        return Ok(ApplyKind::Duplicate);
    }
    if legacy
        && (tokens_changed || cost_changed)
        && let Some(charge) = &cost
    {
        check_currency_limit(tx, ctx.goal_id, Some(&charge.currency))?;
    }
    let values = RowValues {
        tokens,
        tokens_precision,
        cost,
        cost_precision,
    };
    write_row(tx, &ctx.key(), values)?;
    Ok(if existing.row.settled {
        ApplyKind::Upgraded
    } else {
        ApplyKind::Applied
    })
}

pub(super) fn apply_in_tx(
    tx: &Transaction<'_>,
    ctx: &ApplyContext<'_>,
    settlement: &UsageSettlement,
    mode: ApplyMode,
) -> Result<ApplyKind, BoardError> {
    settlement
        .validate()
        .map_err(|error| BoardError::Validation(error.to_string()))?;
    if settlement.tokens.is_missing() && settlement.cost.is_missing() {
        return Err(BoardError::Validation(
            "Missing usage requires finalize_missing_usage".into(),
        ));
    }
    let goal = require_goal(tx, ctx.goal_id)?;
    let process = require_process(tx, ctx.process_id)?;
    if process.goal_id != *ctx.goal_id {
        return Err(conflict());
    }
    if let Some(existing) = load_row(tx, ctx.request_id)? {
        if existing.goal_id != ctx.goal_id.as_str()
            || existing.process_id != ctx.process_id.as_str()
        {
            return Err(conflict());
        }
        return merge_existing(
            tx,
            ctx,
            &existing,
            settlement,
            matches!(mode, ApplyMode::Legacy),
        );
    }
    let legacy = matches!(mode, ApplyMode::Legacy);
    if legacy
        && (goal.state.is_terminal()
            || !process.state.is_live()
            || !valid_request_id(ctx.request_id))
    {
        return Err(conflict());
    }
    if legacy {
        let usage = legacy_goal_usage(tx, ctx.goal_id)?;
        if usage.pending() || usage.exhausted() {
            return Err(conflict());
        }
    }
    let (tokens, tokens_precision) = token_parts(&settlement.tokens);
    let (cost, cost_precision) = charge_parts(&settlement.cost);
    if legacy && let Some(charge) = &cost {
        check_currency_limit(tx, ctx.goal_id, Some(&charge.currency))?;
    }
    let values = RowValues {
        tokens,
        tokens_precision,
        cost,
        cost_precision,
    };
    if legacy {
        insert_row(tx, &ctx.key(), RowValues::missing(), true)?;
        write_row(tx, &ctx.key(), values)?;
    } else {
        insert_row(tx, &ctx.key(), values, true)?;
    }
    Ok(ApplyKind::Applied)
}

pub(super) fn finalize_in_tx(
    tx: &Transaction<'_>,
    ctx: &ApplyContext<'_>,
) -> Result<ApplyKind, BoardError> {
    require_goal(tx, ctx.goal_id)?;
    let process = require_process(tx, ctx.process_id)?;
    if process.goal_id != *ctx.goal_id {
        return Err(conflict());
    }
    if let Some(existing) = load_row(tx, ctx.request_id)? {
        if existing.goal_id != ctx.goal_id.as_str()
            || existing.process_id != ctx.process_id.as_str()
        {
            return Err(conflict());
        }
        if existing.row.settled {
            return if existing.row.tokens_precision == UsagePrecision::Missing
                && existing.row.cost_precision == UsagePrecision::Missing
            {
                Ok(ApplyKind::Duplicate)
            } else {
                Err(BoardError::Conflict(
                    "Cannot finalize missing usage over existing readings".into(),
                ))
            };
        }
        let changed = tx
            .execute(
                "UPDATE process_meter_requests SET settled=1 \
                 WHERE request_id=?1 AND process_id=?2 AND goal_id=?3;",
                params![
                    ctx.request_id,
                    ctx.process_id.as_str(),
                    ctx.goal_id.as_str()
                ],
            )
            .map_err(StoreError::from)?;
        if changed != 1 {
            return Err(conflict());
        }
        let stored = load_row(tx, ctx.request_id)?
            .ok_or_else(|| BoardError::Conflict("Usage settlement row disappeared".into()))?;
        if !stored.row.settled
            || stored.row.tokens != existing.row.tokens
            || stored.row.tokens_precision != existing.row.tokens_precision
            || stored.row.cost != existing.row.cost
            || stored.row.cost_precision != existing.row.cost_precision
        {
            return Err(BoardError::Conflict(
                "Usage finalize write verification failed".into(),
            ));
        }
        return Ok(ApplyKind::Applied);
    }
    insert_row(tx, &ctx.key(), RowValues::missing(), true)?;
    Ok(ApplyKind::Applied)
}

pub(super) fn admit_pending_in_tx(
    tx: &Transaction<'_>,
    ctx: &ApplyContext<'_>,
) -> Result<UsageAggregate, BoardError> {
    let goal = require_goal(tx, ctx.goal_id)?;
    let process = require_process(tx, ctx.process_id)?;
    if process.goal_id != *ctx.goal_id || goal.state.is_terminal() || !process.state.is_live() {
        return Err(conflict());
    }
    let before = read_goal_report(tx, ctx.goal_id)?;
    if before.pending() || before.exhausted() || load_row(tx, ctx.request_id)?.is_some() {
        return Err(conflict());
    }
    insert_row(tx, &ctx.key(), RowValues::missing(), false)?;
    read_goal_report(tx, ctx.goal_id)
}
