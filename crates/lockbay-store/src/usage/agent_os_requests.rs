use super::{Charge, Usage, agent_os::read_goal_usage, charge};
use crate::{Blackboard, BoardError, StoreError, goals::require_goal, processes::require_process};
use lockbay_core::{GoalId, ProcessId};
use rusqlite::{OptionalExtension, TransactionBehavior, params};

fn conflict() -> BoardError {
    BoardError::Conflict("Usage request or settlement conflict".into())
}

fn merge_opt<T: Eq>(old: Option<T>, new: Option<T>) -> Result<Option<T>, BoardError> {
    if old.is_some() && new.is_some() && old != new {
        return Err(conflict());
    }
    Ok(old.or(new))
}

impl Blackboard {
    /// 已落库的结算费用（若该请求已准入且已写入费用）；用于重放时沿用原始舍入结果。
    pub fn process_usage_request_charge(
        &self,
        process_id: &ProcessId,
        request_id: &str,
    ) -> Result<Option<Charge>, BoardError> {
        let row: Option<Option<Charge>> = self
            .conn
            .query_row(
                "SELECT tokens,currency,minor FROM process_meter_requests \
                 WHERE process_id = ?1 AND request_id = ?2;",
                [process_id.as_str(), request_id],
                charge,
            )
            .optional()
            .map_err(StoreError::from)?;
        Ok(row.flatten())
    }

    pub fn admit_process_usage(
        &mut self,
        goal_id: &GoalId,
        process_id: &ProcessId,
        request_id: &str,
    ) -> Result<Usage, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let goal = require_goal(&tx, goal_id)?;
        let proc = require_process(&tx, process_id)?;
        let usage = read_goal_usage(&tx, goal_id)?;
        if goal.state.is_terminal()
            || proc.goal_id != *goal_id
            || !proc.state.is_live()
            || usage.pending()
            || usage.exhausted()
            || request_id.is_empty()
            || request_id.len() > 128
            || !request_id.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(conflict());
        }
        let inserted = tx
            .execute(
                "INSERT INTO process_meter_requests(request_id,goal_id,process_id) \
                 VALUES(?1,?2,?3) ON CONFLICT(request_id) DO NOTHING;",
                params![request_id, goal_id.as_str(), process_id.as_str()],
            )
            .map_err(StoreError::from)?;
        if inserted != 1 {
            return Err(conflict());
        }
        let updated = read_goal_usage(&tx, goal_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }

    pub fn settle_process_usage(
        &mut self,
        process_id: &ProcessId,
        request_id: &str,
        tokens: Option<i64>,
        cost: Option<Charge>,
    ) -> Result<Usage, BoardError> {
        if tokens.is_none() && cost.is_none()
            || tokens.is_some_and(|amount| amount < 0)
            || cost.as_ref().is_some_and(|charge| !charge.valid(0))
        {
            return Err(BoardError::Validation("Invalid actual usage".into()));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let (goal_raw, previous, billed) = tx
            .query_row(
                "SELECT tokens,currency,minor,goal_id FROM process_meter_requests \
                 WHERE process_id = ?1 AND request_id = ?2;",
                [process_id.as_str(), request_id],
                |row| {
                    Ok((
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<i64>>(0)?,
                        charge(row)?,
                    ))
                },
            )
            .optional()
            .map_err(StoreError::from)?
            .ok_or_else(conflict)?;
        let goal_id: GoalId = crate::goals::parse_col(&goal_raw, "goal_id")?;
        let changed =
            (previous.is_none() && tokens.is_some()) || (billed.is_none() && cost.is_some());
        let tokens = merge_opt(previous, tokens)?;
        let cost = merge_opt(billed, cost)?;
        let before = read_goal_usage(&tx, &goal_id)?;
        if !changed {
            return Ok(before);
        }
        if let (Some(limit), Some(actual)) = (&before.limits.cost, &cost)
            && limit.currency != actual.currency
        {
            return Err(conflict());
        }
        let cost = cost.as_ref();
        let changed = tx
            .execute(
                "UPDATE process_meter_requests SET tokens=?3,currency=?4,minor=?5 \
                 WHERE process_id=?1 AND request_id=?2;",
                params![
                    process_id.as_str(),
                    request_id,
                    tokens,
                    cost.map(|value| &value.currency),
                    cost.map(|value| value.minor),
                ],
            )
            .map_err(StoreError::from)?;
        if changed != 1 {
            return Err(conflict());
        }
        let updated = read_goal_usage(&tx, &goal_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
