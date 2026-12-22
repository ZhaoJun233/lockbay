use super::{
    Limits, Usage, charge,
    meter_row::{self, MeterRow},
    report::UsageAggregate,
};
use crate::{Blackboard, BoardError, StoreError, goals::require_goal, processes::require_process};
use lockbay_core::{GoalId, ProcessId};
use rusqlite::{Connection, OptionalExtension};
use std::collections::BTreeMap;

pub(super) fn goal_limits(db: &Connection, goal_id: &GoalId) -> Result<Limits, BoardError> {
    if !crate::migration::table_exists(db, "goal_meter_limits")? {
        if meter_row::allow_missing_tables(db)? {
            return Ok(Limits::default());
        }
        return Err(meter_row::missing_table("goal_meter_limits"));
    }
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
    .map_err(StoreError::from)
    .map(|limits| limits.unwrap_or_default())
    .map_err(BoardError::from)
}

fn collect<F>(
    conn: &Connection,
    sql: &str,
    params: [&str; 1],
    mut each: F,
) -> Result<(), BoardError>
where
    F: FnMut(&MeterRow) -> Result<(), BoardError>,
{
    let Some(select) = meter_row::projection(conn)? else {
        return Ok(());
    };
    let full = sql.replace("{select}", select);
    let mut statement = conn.prepare(&full).map_err(StoreError::from)?;
    let mut rows = statement.query(params).map_err(StoreError::from)?;
    while let Some(row) = rows.next().map_err(StoreError::from)? {
        let parsed = meter_row::parse_row(row, 0)?;
        each(&parsed)?;
    }
    Ok(())
}

pub(super) fn read_goal_report(
    db: &Connection,
    goal_id: &GoalId,
) -> Result<UsageAggregate, BoardError> {
    require_goal(db, goal_id)?;
    let mut aggregate = UsageAggregate {
        limits: goal_limits(db, goal_id)?,
        ..Default::default()
    };
    collect(
        db,
        "SELECT {select} FROM process_meter_requests WHERE goal_id = ?1;",
        [goal_id.as_str()],
        |row| {
            meter_row::accumulate_report(&mut aggregate, row);
            Ok(())
        },
    )?;
    Ok(aggregate)
}

fn read_process_aggregate(
    db: &Connection,
    process_id: &ProcessId,
) -> Result<UsageAggregate, BoardError> {
    let mut aggregate = UsageAggregate::default();
    collect(
        db,
        "SELECT {select} FROM process_meter_requests WHERE process_id = ?1;",
        [process_id.as_str()],
        |row| {
            meter_row::accumulate_report(&mut aggregate, row);
            Ok(())
        },
    )?;
    Ok(aggregate)
}

fn read_goal_by_process(
    db: &Connection,
    goal_id: &GoalId,
) -> Result<BTreeMap<String, UsageAggregate>, BoardError> {
    require_goal(db, goal_id)?;
    let mut by_process: BTreeMap<String, UsageAggregate> = BTreeMap::new();
    let Some(select) = meter_row::projection(db)? else {
        return Ok(by_process);
    };
    let sql = format!(
        "SELECT {select},process_id FROM process_meter_requests \
         WHERE goal_id = ?1 ORDER BY process_id ASC, rowid ASC;"
    );
    let mut statement = db.prepare(&sql).map_err(StoreError::from)?;
    let mut rows = statement
        .query([goal_id.as_str()])
        .map_err(StoreError::from)?;
    while let Some(row) = rows.next().map_err(StoreError::from)? {
        let process_id: String = row.get(6).map_err(StoreError::from)?;
        let parsed = meter_row::parse_row(row, 0)?;
        let entry = by_process.entry(process_id).or_default();
        meter_row::accumulate_report(entry, &parsed);
    }
    Ok(by_process)
}

/// 旧 `Usage` 读取在 v2 列上兼容投影（包含 pending 行），供旧调用方继续使用。
pub(super) fn legacy_goal_usage(db: &Connection, goal_id: &GoalId) -> Result<Usage, BoardError> {
    require_goal(db, goal_id)?;
    let mut usage = Usage {
        limits: goal_limits(db, goal_id)?,
        tokens: None,
        costs: BTreeMap::new(),
        requests: 0,
        missing_tokens: 0,
        missing_cost: 0,
    };
    collect(
        db,
        "SELECT {select} FROM process_meter_requests WHERE goal_id = ?1;",
        [goal_id.as_str()],
        |row| {
            meter_row::accumulate_legacy(&mut usage, row);
            Ok(())
        },
    )?;
    Ok(usage)
}

impl Blackboard {
    pub fn goal_usage_report(&self, goal_id: &GoalId) -> Result<UsageAggregate, BoardError> {
        if !self.conn.is_autocommit() {
            return read_goal_report(&self.conn, goal_id);
        }
        let transaction = self
            .conn
            .unchecked_transaction()
            .map_err(StoreError::from)?;
        read_goal_report(&transaction, goal_id)
    }

    pub fn process_usage_report(
        &self,
        process_id: &ProcessId,
    ) -> Result<UsageAggregate, BoardError> {
        require_process(&self.conn, process_id)?;
        read_process_aggregate(&self.conn, process_id)
    }

    pub fn goal_usage_report_by_process(
        &self,
        goal_id: &GoalId,
    ) -> Result<BTreeMap<String, UsageAggregate>, BoardError> {
        read_goal_by_process(&self.conn, goal_id)
    }
}
