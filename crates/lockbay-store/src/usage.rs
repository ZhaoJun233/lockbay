use crate::{Blackboard, BoardError, StoreError, blackboard::require_task};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

mod agent_os;
mod agent_os_apply;
mod agent_os_requests;
mod meter_row;
mod meter_write;
mod report;
mod requests;
mod v2_apply;
mod v2_checked;
mod v2_read;
mod v2_tx;
mod wire;
pub(crate) use agent_os::{SCHEMA as AGENT_OS_SCHEMA, insert_goal_limits};
pub use agent_os_apply::{UsageApply, UsageRequest};
pub use report::{UsageAggregate, UsageApplyOutcome, UsageRequestRecord};
pub use requests::Receipt;

pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS meter_limits (
 task TEXT PRIMARY KEY, tokens INTEGER CHECK(tokens>0), currency TEXT, minor INTEGER CHECK(minor>0),
 CHECK((currency IS NULL)=(minor IS NULL))
) STRICT;
CREATE TABLE IF NOT EXISTS meter_requests (
 request_id TEXT PRIMARY KEY, task TEXT NOT NULL, attempt INTEGER NOT NULL CHECK(attempt>0),
 tokens INTEGER CHECK(tokens>=0), currency TEXT, minor INTEGER CHECK(minor>=0),
 CHECK((currency IS NULL)=(minor IS NULL))
) STRICT;
CREATE INDEX IF NOT EXISTS meter_task ON meter_requests(task);";

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Charge {
    pub currency: String,
    pub minor: i64,
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct Limits {
    pub tokens: Option<i64>,
    pub cost: Option<Charge>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Usage {
    pub limits: Limits,
    pub tokens: Option<i128>,
    pub costs: BTreeMap<String, i128>,
    pub requests: i64,
    pub missing_tokens: i64,
    pub missing_cost: i64,
}

impl Charge {
    pub(super) fn valid(&self, min: i64) -> bool {
        self.minor >= min
            && self.currency.len() == 3
            && self.currency.bytes().all(|byte| byte.is_ascii_uppercase())
    }
}

impl Limits {
    pub fn enabled(&self) -> bool {
        self.tokens.is_some() || self.cost.is_some()
    }

    pub(crate) fn insert(&self, db: &Connection, task: &str) -> Result<(), BoardError> {
        if !self.enabled() {
            return Ok(());
        }
        if self.tokens.is_some_and(|limit| limit <= 0)
            || self.cost.as_ref().is_some_and(|cost| !cost.valid(1))
        {
            return Err(BoardError::Validation("Invalid usage limits".into()));
        }
        let cost = self.cost.as_ref();
        db.execute(
            "INSERT INTO meter_limits(task,tokens,currency,minor) VALUES(?1,?2,?3,?4)",
            params![
                task,
                self.tokens,
                cost.map(|value| &value.currency),
                cost.map(|value| value.minor)
            ],
        )
        .map_err(StoreError::from)?;
        Ok(())
    }
}

impl Usage {
    pub fn exhausted(&self) -> bool {
        self.limits
            .tokens
            .is_some_and(|limit| self.tokens >= Some(limit.into()))
            || self.limits.cost.as_ref().is_some_and(|limit| {
                self.costs.get(&limit.currency).copied() >= Some(limit.minor.into())
            })
    }

    pub fn pending(&self) -> bool {
        (self.limits.tokens.is_some() && self.missing_tokens > 0)
            || (self.limits.cost.is_some() && self.missing_cost > 0)
    }
}

fn charge(row: &rusqlite::Row<'_>) -> rusqlite::Result<Option<Charge>> {
    let currency: Option<String> = row.get(1)?;
    currency
        .map(|currency| {
            Ok(Charge {
                currency,
                minor: row.get(2)?,
            })
        })
        .transpose()
}

fn read(db: &Connection, task: &str) -> Result<Usage, BoardError> {
    require_task(db, task)?;
    let limits = db
        .query_row(
            "SELECT tokens,currency,minor FROM meter_limits WHERE task=?1",
            [task],
            |row| {
                Ok(Limits {
                    tokens: row.get(0)?,
                    cost: charge(row)?,
                })
            },
        )
        .optional()
        .map_err(StoreError::from)?
        .unwrap_or_default();
    let mut result = Usage {
        limits,
        tokens: None,
        requests: 0,
        missing_tokens: 0,
        missing_cost: 0,
        costs: BTreeMap::new(),
    };
    let mut statement = db
        .prepare("SELECT tokens,currency,minor FROM meter_requests WHERE task=?1")
        .map_err(StoreError::from)?;
    let mut rows = statement.query([task]).map_err(StoreError::from)?;
    while let Some(row) = rows.next().map_err(StoreError::from)? {
        result.requests += 1;
        if let Some(tokens) = row.get::<_, Option<i64>>(0).map_err(StoreError::from)? {
            *result.tokens.get_or_insert(0) += i128::from(tokens);
        } else {
            result.missing_tokens += 1;
        }
        if let Some(cost) = charge(row).map_err(StoreError::from)? {
            *result.costs.entry(cost.currency).or_default() += i128::from(cost.minor);
        } else {
            result.missing_cost += 1;
        }
    }
    Ok(result)
}

impl Blackboard {
    pub fn usage(&self, task: &str) -> Result<Usage, BoardError> {
        if !self.conn.is_autocommit() {
            return read(&self.conn, task);
        }
        let transaction = self
            .conn
            .unchecked_transaction()
            .map_err(StoreError::from)?;
        read(&transaction, task)
    }
}

pub(crate) fn remove(db: &Connection, task: &str) -> Result<(), BoardError> {
    if read(db, task)?.pending() {
        return Err(BoardError::Conflict("Usage settlement pending".into()));
    }
    db.execute("DELETE FROM meter_limits WHERE task=?1", [task])
        .map_err(StoreError::from)?;
    db.execute("DELETE FROM meter_requests WHERE task=?1", [task])
        .map_err(StoreError::from)?;
    Ok(())
}
