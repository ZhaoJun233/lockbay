use super::{Limits, Usage, charge};
use crate::{Blackboard, BoardError, StoreError, goals::require_goal, processes::require_process};
use lockbay_core::{GoalId, ProcessId};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;

pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS goal_meter_limits (
    goal_id TEXT PRIMARY KEY REFERENCES goals(goal_id) ON DELETE CASCADE,
    tokens INTEGER CHECK(tokens > 0),
    currency TEXT,
    minor INTEGER CHECK(minor > 0),
    CHECK((currency IS NULL) = (minor IS NULL))
) STRICT;
CREATE TABLE IF NOT EXISTS process_meter_requests (
    request_id TEXT PRIMARY KEY,
    goal_id TEXT NOT NULL REFERENCES goals(goal_id) ON DELETE CASCADE,
    process_id TEXT NOT NULL REFERENCES processes(process_id) ON DELETE CASCADE,
    tokens INTEGER CHECK(tokens >= 0),
    currency TEXT,
    minor INTEGER CHECK(minor >= 0),
    CHECK((currency IS NULL) = (minor IS NULL))
) STRICT;
CREATE INDEX IF NOT EXISTS idx_proc_meter_goal ON process_meter_requests(goal_id);
CREATE INDEX IF NOT EXISTS idx_proc_meter_proc ON process_meter_requests(process_id);";

pub(crate) fn insert_goal_limits(
    db: &Connection,
    goal_id: &GoalId,
    limits: &Limits,
) -> Result<(), BoardError> {
    if !limits.enabled() {
        return Ok(());
    }
    if limits.tokens.is_some_and(|limit| limit <= 0)
        || limits.cost.as_ref().is_some_and(|cost| !cost.valid(1))
    {
        return Err(BoardError::Validation("Invalid usage limits".into()));
    }
    let cost = limits.cost.as_ref();
    db.execute(
        "INSERT INTO goal_meter_limits(goal_id,tokens,currency,minor) VALUES(?1,?2,?3,?4);",
        params![
            goal_id.as_str(),
            limits.tokens,
            cost.map(|value| &value.currency),
            cost.map(|value| value.minor),
        ],
    )
    .map_err(StoreError::from)?;
    Ok(())
}

fn accumulate(usage: &mut Usage, row: &rusqlite::Row<'_>) -> Result<(), BoardError> {
    usage.requests += 1;
    if let Some(tokens) = row.get::<_, Option<i64>>(0).map_err(StoreError::from)? {
        *usage.tokens.get_or_insert(0) += i128::from(tokens);
    } else {
        usage.missing_tokens += 1;
    }
    if let Some(cost) = charge(row).map_err(StoreError::from)? {
        *usage.costs.entry(cost.currency).or_default() += i128::from(cost.minor);
    } else {
        usage.missing_cost += 1;
    }
    Ok(())
}

pub(super) fn read_goal_usage(db: &Connection, goal_id: &GoalId) -> Result<Usage, BoardError> {
    require_goal(db, goal_id)?;
    let limits = if crate::migration::table_exists(db, "goal_meter_limits")? {
        db.query_row(
            "SELECT tokens,currency,minor FROM goal_meter_limits WHERE goal_id = ?1;",
            [goal_id.as_str()],
            |row| {
                Ok(Limits {
                    tokens: row.get(0)?,
                    cost: charge(row)?,
                })
            },
        )
        .optional()
        .map_err(StoreError::from)?
        .unwrap_or_default()
    } else {
        Limits::default()
    };
    let mut usage = Usage {
        limits,
        tokens: None,
        costs: BTreeMap::new(),
        requests: 0,
        missing_tokens: 0,
        missing_cost: 0,
    };
    if !crate::migration::table_exists(db, "process_meter_requests")? {
        return Ok(usage);
    }
    let mut stmt = db
        .prepare("SELECT tokens,currency,minor FROM process_meter_requests WHERE goal_id = ?1;")
        .map_err(StoreError::from)?;
    let mut rows = stmt.query([goal_id.as_str()]).map_err(StoreError::from)?;
    while let Some(row) = rows.next().map_err(StoreError::from)? {
        accumulate(&mut usage, row)?;
    }
    Ok(usage)
}

impl Blackboard {
    pub fn goal_usage(&self, goal_id: &GoalId) -> Result<Usage, BoardError> {
        if !self.conn.is_autocommit() {
            return read_goal_usage(&self.conn, goal_id);
        }
        let tx = self
            .conn
            .unchecked_transaction()
            .map_err(StoreError::from)?;
        read_goal_usage(&tx, goal_id)
    }

    pub fn process_usage(&self, process_id: &ProcessId) -> Result<Usage, BoardError> {
        require_process(&self.conn, process_id)?;
        let mut usage = Usage {
            limits: Limits::default(),
            tokens: None,
            costs: BTreeMap::new(),
            requests: 0,
            missing_tokens: 0,
            missing_cost: 0,
        };
        if !crate::migration::table_exists(&self.conn, "process_meter_requests")? {
            return Ok(usage);
        }
        let mut stmt = self
            .conn
            .prepare(
                "SELECT tokens,currency,minor FROM process_meter_requests WHERE process_id = ?1;",
            )
            .map_err(StoreError::from)?;
        let mut rows = stmt
            .query([process_id.as_str()])
            .map_err(StoreError::from)?;
        while let Some(row) = rows.next().map_err(StoreError::from)? {
            accumulate(&mut usage, row)?;
        }
        Ok(usage)
    }

    pub fn goal_usage_by_process(
        &self,
        goal_id: &GoalId,
    ) -> Result<BTreeMap<String, Usage>, BoardError> {
        require_goal(&self.conn, goal_id)?;
        let mut by_proc: BTreeMap<String, Usage> = BTreeMap::new();
        if !crate::migration::table_exists(&self.conn, "process_meter_requests")? {
            return Ok(by_proc);
        }
        let mut stmt = self
            .conn
            .prepare(
                "SELECT tokens,currency,minor,process_id FROM process_meter_requests \
                 WHERE goal_id = ?1 ORDER BY process_id ASC, rowid ASC;",
            )
            .map_err(StoreError::from)?;
        let mut rows = stmt.query([goal_id.as_str()]).map_err(StoreError::from)?;
        while let Some(row) = rows.next().map_err(StoreError::from)? {
            let proc_id: String = row.get(3).map_err(StoreError::from)?;
            let entry = by_proc.entry(proc_id).or_insert_with(|| Usage {
                limits: Limits::default(),
                tokens: None,
                costs: BTreeMap::new(),
                requests: 0,
                missing_tokens: 0,
                missing_cost: 0,
            });
            accumulate(entry, row)?;
        }
        Ok(by_proc)
    }
}
