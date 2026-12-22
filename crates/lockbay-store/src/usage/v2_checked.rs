use super::{
    meter_row::{self, MeterRow},
    meter_write::{RowValues, charge_parts, conflict, insert_row, load_row, token_parts},
    report::UsageRequestRecord,
    v2_read::read_goal_report,
    v2_tx::{ApplyContext, ApplyKind, merge_existing},
};
use crate::{BoardError, goals::require_goal, processes::require_process};
use lockbay_core::{GoalId, ProcessId, UsageCharge, UsagePrecision, UsageReport, UsageSettlement};
use rusqlite::{Connection, Transaction};

/// 事务内结算：已落库/已准入请求始终允许结算、升级或重放；仅全新请求校验终态与预算准入。
pub(super) fn apply_checked_in_tx(
    tx: &Transaction<'_>,
    ctx: &ApplyContext<'_>,
    settlement: &UsageSettlement,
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
        return merge_existing(tx, ctx, &existing, settlement, false);
    }
    if goal.state.is_terminal() {
        return Err(conflict());
    }
    let aggregate = read_goal_report(tx, ctx.goal_id)?;
    if aggregate.exhausted() || aggregate.pending() {
        return Err(conflict());
    }
    let (tokens, tokens_precision) = token_parts(&settlement.tokens);
    let (cost, cost_precision) = charge_parts(&settlement.cost);
    let values = RowValues {
        tokens,
        tokens_precision,
        cost,
        cost_precision,
    };
    insert_row(tx, &ctx.key(), values, true)?;
    Ok(ApplyKind::Applied)
}

fn tokens_report(row: &MeterRow) -> Result<UsageReport<i64>, BoardError> {
    match (row.tokens_precision, row.tokens) {
        (UsagePrecision::Missing, None) => Ok(UsageReport::Missing),
        (UsagePrecision::Missing, Some(_)) => Err(meter_row::corrupt(
            "missing token precision with non-null tokens",
        )),
        (UsagePrecision::Estimated, Some(value)) => Ok(UsageReport::Estimated(value)),
        (UsagePrecision::Exact, Some(value)) => Ok(UsageReport::Exact(value)),
        (UsagePrecision::Estimated | UsagePrecision::Exact, None) => Err(meter_row::corrupt(
            "non-missing token precision requires tokens",
        )),
    }
}

fn cost_report(row: &MeterRow) -> Result<UsageReport<UsageCharge>, BoardError> {
    let Some(charge) = &row.cost else {
        return match row.cost_precision {
            UsagePrecision::Missing => Ok(UsageReport::Missing),
            UsagePrecision::Estimated | UsagePrecision::Exact => Err(meter_row::corrupt(
                "non-missing cost precision requires cost",
            )),
        };
    };
    let value = UsageCharge {
        currency: charge.currency.clone(),
        minor: charge.minor,
    };
    match row.cost_precision {
        UsagePrecision::Missing => Err(meter_row::corrupt(
            "missing cost precision with non-null cost",
        )),
        UsagePrecision::Estimated => Ok(UsageReport::Estimated(value)),
        UsagePrecision::Exact => Ok(UsageReport::Exact(value)),
    }
}

pub(super) fn request_snapshot(
    conn: &Connection,
    process: &ProcessId,
    goal: &GoalId,
    request_id: &str,
) -> Result<Option<UsageRequestRecord>, BoardError> {
    let Some(existing) = load_row(conn, request_id)? else {
        return Ok(None);
    };
    if existing.goal_id != goal.as_str() || existing.process_id != process.as_str() {
        return Err(conflict());
    }
    Ok(Some(UsageRequestRecord {
        settled: existing.row.settled,
        tokens: tokens_report(&existing.row)?,
        cost: cost_report(&existing.row)?,
    }))
}
