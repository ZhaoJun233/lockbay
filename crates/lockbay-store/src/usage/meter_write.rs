use super::{
    Charge,
    meter_row::{self, MeterRow},
};
use crate::{BoardError, StoreError};
use lockbay_core::{UsageCharge, UsagePrecision, UsageReport};
use rusqlite::{Connection, Transaction, params};

pub(super) fn conflict() -> BoardError {
    BoardError::Conflict("Usage request or settlement conflict".into())
}

pub(super) struct ExistingRow {
    pub goal_id: String,
    pub process_id: String,
    pub row: MeterRow,
}

pub(super) struct RowKey<'a> {
    pub request_id: &'a str,
    pub goal_id: &'a str,
    pub process_id: &'a str,
}

pub(super) struct RowValues {
    pub tokens: Option<i64>,
    pub tokens_precision: UsagePrecision,
    pub cost: Option<Charge>,
    pub cost_precision: UsagePrecision,
}

impl RowValues {
    pub(super) fn missing() -> Self {
        Self {
            tokens: None,
            tokens_precision: UsagePrecision::Missing,
            cost: None,
            cost_precision: UsagePrecision::Missing,
        }
    }
}

pub(super) fn load_row(
    conn: &Connection,
    request_id: &str,
) -> Result<Option<ExistingRow>, BoardError> {
    let Some(select) = meter_row::projection(conn)? else {
        return Ok(None);
    };
    let sql = format!(
        "SELECT goal_id,process_id,{select} FROM process_meter_requests WHERE request_id = ?1;"
    );
    let mut statement = conn.prepare(&sql).map_err(StoreError::from)?;
    let mut rows = statement.query([request_id]).map_err(StoreError::from)?;
    let Some(row) = rows.next().map_err(StoreError::from)? else {
        return Ok(None);
    };
    let goal_id: String = row.get(0).map_err(StoreError::from)?;
    let process_id: String = row.get(1).map_err(StoreError::from)?;
    let parsed = meter_row::parse_row(row, 2)?;
    Ok(Some(ExistingRow {
        goal_id,
        process_id,
        row: parsed,
    }))
}

pub(super) fn token_parts(report: &UsageReport<i64>) -> (Option<i64>, UsagePrecision) {
    match report {
        UsageReport::Missing => (None, UsagePrecision::Missing),
        UsageReport::Estimated(value) => (Some(*value), UsagePrecision::Estimated),
        UsageReport::Exact(value) => (Some(*value), UsagePrecision::Exact),
    }
}

pub(super) fn charge_parts(report: &UsageReport<UsageCharge>) -> (Option<Charge>, UsagePrecision) {
    let charge = |value: &UsageCharge| Charge {
        currency: value.currency.clone(),
        minor: value.minor,
    };
    match report {
        UsageReport::Missing => (None, UsagePrecision::Missing),
        UsageReport::Estimated(value) => (Some(charge(value)), UsagePrecision::Estimated),
        UsageReport::Exact(value) => (Some(charge(value)), UsagePrecision::Exact),
    }
}

pub(super) fn merge_tokens(
    row: &MeterRow,
    incoming: &UsageReport<i64>,
) -> Result<(Option<i64>, UsagePrecision, bool), BoardError> {
    let (value, next) = match incoming {
        UsageReport::Missing => return Ok((row.tokens, row.tokens_precision, false)),
        UsageReport::Estimated(value) => (*value, UsagePrecision::Estimated),
        UsageReport::Exact(value) => (*value, UsagePrecision::Exact),
    };
    if next == row.tokens_precision {
        if row.tokens == Some(value) {
            return Ok((row.tokens, row.tokens_precision, false));
        }
        return Err(conflict());
    }
    if !row.tokens_precision.can_upgrade_to(next) {
        return Err(BoardError::Conflict(
            "Usage precision downgrade rejected".into(),
        ));
    }
    Ok((Some(value), next, true))
}

pub(super) fn merge_cost(
    row: &MeterRow,
    incoming: &UsageReport<UsageCharge>,
) -> Result<(Option<Charge>, UsagePrecision, bool), BoardError> {
    let (next_cost, next) = match incoming {
        UsageReport::Missing => return Ok((row.cost.clone(), row.cost_precision, false)),
        UsageReport::Estimated(value) => (
            Charge {
                currency: value.currency.clone(),
                minor: value.minor,
            },
            UsagePrecision::Estimated,
        ),
        UsageReport::Exact(value) => (
            Charge {
                currency: value.currency.clone(),
                minor: value.minor,
            },
            UsagePrecision::Exact,
        ),
    };
    if row.cost_precision == UsagePrecision::Missing {
        return Ok((Some(next_cost), next, true));
    }
    let current = row.cost.as_ref().ok_or_else(conflict)?;
    if current.currency != next_cost.currency {
        return Err(BoardError::Conflict(
            "Cross-currency usage overwrite rejected".into(),
        ));
    }
    if row.cost_precision == next {
        if current.minor == next_cost.minor {
            return Ok((row.cost.clone(), row.cost_precision, false));
        }
        return Err(conflict());
    }
    if !row.cost_precision.can_upgrade_to(next) {
        return Err(BoardError::Conflict(
            "Usage precision downgrade rejected".into(),
        ));
    }
    Ok((Some(next_cost), next, true))
}

fn verify_row(
    row: &ExistingRow,
    key: &RowKey<'_>,
    values: &RowValues,
    settled: bool,
) -> Result<(), BoardError> {
    if row.goal_id != key.goal_id
        || row.process_id != key.process_id
        || row.row.settled != settled
        || row.row.tokens != values.tokens
        || row.row.tokens_precision != values.tokens_precision
        || row.row.cost != values.cost
        || row.row.cost_precision != values.cost_precision
    {
        return Err(BoardError::Conflict(
            "Usage settlement write verification failed".into(),
        ));
    }
    Ok(())
}

pub(super) fn write_row(
    tx: &Transaction<'_>,
    key: &RowKey<'_>,
    values: RowValues,
) -> Result<(), BoardError> {
    let cost = values.cost.as_ref();
    let changed = tx
        .execute(
            "UPDATE process_meter_requests SET tokens=?3,tokens_precision=?4,currency=?5,\
             minor=?6,cost_precision=?7,settled=1 WHERE request_id=?1 AND process_id=?2;",
            params![
                key.request_id,
                key.process_id,
                values.tokens,
                values.tokens_precision.as_str(),
                cost.map(|value| &value.currency),
                cost.map(|value| value.minor),
                values.cost_precision.as_str(),
            ],
        )
        .map_err(StoreError::from)?;
    if changed != 1 {
        return Err(BoardError::Conflict(format!(
            "Usage settlement update affected {changed} rows"
        )));
    }
    let stored = load_row(tx, key.request_id)?
        .ok_or_else(|| BoardError::Conflict("Usage settlement row disappeared".into()))?;
    verify_row(&stored, key, &values, true)
}

pub(super) fn insert_row(
    tx: &Transaction<'_>,
    key: &RowKey<'_>,
    values: RowValues,
    settled: bool,
) -> Result<(), BoardError> {
    let cost = values.cost.as_ref();
    let changed = tx
        .execute(
            "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,\
             minor,tokens_precision,cost_precision,settled) \
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(request_id) DO NOTHING;",
            params![
                key.request_id,
                key.goal_id,
                key.process_id,
                values.tokens,
                cost.map(|value| &value.currency),
                cost.map(|value| value.minor),
                values.tokens_precision.as_str(),
                values.cost_precision.as_str(),
                i64::from(settled),
            ],
        )
        .map_err(StoreError::from)?;
    if changed != 1 {
        return Err(conflict());
    }
    let stored = load_row(tx, key.request_id)?
        .ok_or_else(|| BoardError::Conflict("Usage settlement row disappeared".into()))?;
    verify_row(&stored, key, &values, settled)
}
