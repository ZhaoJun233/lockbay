use super::{Charge, Usage, report::UsageAggregate};
use crate::{BoardError, StoreError};
use lockbay_core::UsagePrecision;
use rusqlite::{Connection, Row};
use std::io;

const V2_SELECT: &str = "tokens,tokens_precision,currency,minor,cost_precision,settled";
const V1_SELECT: &str = "tokens,\
CASE WHEN tokens IS NULL THEN 'missing' ELSE 'exact' END,\
currency,minor,\
CASE WHEN currency IS NOT NULL AND minor IS NOT NULL THEN 'exact' ELSE 'missing' END,\
CASE WHEN tokens IS NULL AND currency IS NULL AND minor IS NULL THEN 0 ELSE 1 END";

/// 仅 user_version=0 的旧版只读库允许缺表投影为空；v1/v2 缺表一律显式报错。
pub(super) fn allow_missing_tables(conn: &Connection) -> Result<bool, BoardError> {
    let version: i32 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(StoreError::from)?;
    Ok(version == 0)
}

pub(super) fn missing_table(table: &str) -> BoardError {
    corrupt(format!("missing schema object: {table}"))
}

/// v1/v0 只读投影精度与 settled 语义；v2 直接读取列；仅 v0 旧库允许表缺失。
pub(super) fn projection(conn: &Connection) -> Result<Option<&'static str>, BoardError> {
    let Some(columns) = crate::migration::table_columns(conn, "process_meter_requests")? else {
        if allow_missing_tables(conn)? {
            return Ok(None);
        }
        return Err(missing_table("process_meter_requests"));
    };
    if columns.iter().any(|column| column == "tokens_precision") {
        Ok(Some(V2_SELECT))
    } else {
        Ok(Some(V1_SELECT))
    }
}

pub(super) struct MeterRow {
    pub tokens: Option<i64>,
    pub tokens_precision: UsagePrecision,
    pub cost: Option<Charge>,
    pub cost_precision: UsagePrecision,
    pub settled: bool,
}

pub(super) fn corrupt(message: impl Into<String>) -> BoardError {
    StoreError::from(io::Error::other(message.into())).into()
}

fn precision(raw: &str, label: &str) -> Result<UsagePrecision, BoardError> {
    raw.parse::<UsagePrecision>()
        .map_err(|error| corrupt(format!("invalid {label}: {error}")))
}

pub(super) fn parse_row(row: &Row<'_>, offset: usize) -> Result<MeterRow, BoardError> {
    let tokens: Option<i64> = row.get(offset).map_err(StoreError::from)?;
    let tokens_raw: String = row.get(offset + 1).map_err(StoreError::from)?;
    let currency: Option<String> = row.get(offset + 2).map_err(StoreError::from)?;
    let minor: Option<i64> = row.get(offset + 3).map_err(StoreError::from)?;
    let cost_raw: String = row.get(offset + 4).map_err(StoreError::from)?;
    let settled_raw: i64 = row.get(offset + 5).map_err(StoreError::from)?;
    let tokens_precision = precision(&tokens_raw, "tokens_precision")?;
    let cost_precision = precision(&cost_raw, "cost_precision")?;
    let settled = match settled_raw {
        0 => false,
        1 => true,
        other => return Err(corrupt(format!("invalid settled flag: {other}"))),
    };
    if tokens_precision == UsagePrecision::Missing {
        if tokens.is_some() {
            return Err(corrupt("missing token precision with non-null tokens"));
        }
    } else if tokens.is_none_or(|tokens| tokens < 0) {
        return Err(corrupt(
            "non-missing token precision requires non-negative tokens",
        ));
    }
    let cost = if cost_precision == UsagePrecision::Missing {
        if currency.is_some() || minor.is_some() {
            return Err(corrupt("missing cost precision with non-null cost columns"));
        }
        None
    } else {
        let (Some(currency), Some(minor)) = (currency, minor) else {
            return Err(corrupt(
                "non-missing cost precision requires currency and minor",
            ));
        };
        let charge = Charge { currency, minor };
        if !charge.valid(0) {
            return Err(corrupt("non-missing cost precision has invalid charge"));
        }
        Some(charge)
    };
    Ok(MeterRow {
        tokens,
        tokens_precision,
        cost,
        cost_precision,
        settled,
    })
}

pub(super) fn accumulate_legacy(usage: &mut Usage, row: &MeterRow) {
    usage.requests += 1;
    if row.tokens_precision == UsagePrecision::Missing {
        usage.missing_tokens += 1;
    } else if let Some(tokens) = row.tokens {
        *usage.tokens.get_or_insert(0) += i128::from(tokens);
    }
    if row.cost_precision == UsagePrecision::Missing {
        usage.missing_cost += 1;
    } else if let Some(cost) = &row.cost {
        *usage.costs.entry(cost.currency.clone()).or_default() += i128::from(cost.minor);
    }
}

fn accumulate_dimension(
    value: Option<i64>,
    precision: UsagePrecision,
    sum: &mut Option<i128>,
    missing: &mut i64,
    estimated: &mut i64,
) {
    match precision {
        UsagePrecision::Missing => *missing += 1,
        UsagePrecision::Estimated => {
            *estimated += 1;
            if let Some(value) = value {
                *sum.get_or_insert(0) += i128::from(value);
            }
        }
        UsagePrecision::Exact => {
            if let Some(value) = value {
                *sum.get_or_insert(0) += i128::from(value);
            }
        }
    }
}

pub(super) fn accumulate_report(aggregate: &mut UsageAggregate, row: &MeterRow) {
    if !row.settled {
        aggregate.pending += 1;
        return;
    }
    aggregate.requests += 1;
    accumulate_dimension(
        row.tokens,
        row.tokens_precision,
        &mut aggregate.tokens,
        &mut aggregate.missing_tokens,
        &mut aggregate.estimated_tokens_count,
    );
    if row.cost_precision == UsagePrecision::Missing {
        aggregate.missing_cost += 1;
    } else if let Some(cost) = &row.cost {
        if row.cost_precision == UsagePrecision::Estimated {
            aggregate.estimated_cost_count += 1;
        }
        *aggregate.costs.entry(cost.currency.clone()).or_default() += i128::from(cost.minor);
    }
}
