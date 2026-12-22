use super::{
    Charge, Usage,
    meter_write::{RowKey, RowValues, conflict, insert_row, load_row},
    v2_read::legacy_goal_usage,
    v2_tx::{ApplyContext, ApplyMode, apply_in_tx},
};
use crate::{Blackboard, BoardError, StoreError, goals::require_goal, processes::require_process};
use lockbay_core::{GoalId, ProcessId, UsageCharge, UsagePrecision, UsageReport, UsageSettlement};
use rusqlite::TransactionBehavior;

fn valid_request_id(request_id: &str) -> bool {
    !request_id.is_empty()
        && request_id.len() <= 128
        && request_id.bytes().all(|byte| byte.is_ascii_graphic())
}

fn legacy_settlement(
    request_id: &str,
    tokens: Option<i64>,
    cost: Option<Charge>,
) -> UsageSettlement {
    let tokens = match tokens {
        Some(value) => UsageReport::Exact(value),
        None => UsageReport::Missing,
    };
    let cost = match cost {
        Some(Charge { currency, minor }) => UsageReport::Exact(UsageCharge { currency, minor }),
        None => UsageReport::Missing,
    };
    UsageSettlement {
        request_id: request_id.to_owned(),
        tokens,
        cost,
    }
}

impl Blackboard {
    /// 已落库的结算费用（若该请求已写入费用）；用于重放时沿用原始舍入结果。
    pub fn process_usage_request_charge(
        &self,
        process_id: &ProcessId,
        request_id: &str,
    ) -> Result<Option<Charge>, BoardError> {
        let Some(existing) = load_row(&self.conn, request_id)? else {
            return Ok(None);
        };
        if existing.process_id != process_id.as_str()
            || existing.row.cost_precision == UsagePrecision::Missing
        {
            return Ok(None);
        }
        Ok(existing.row.cost)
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
        let process = require_process(&tx, process_id)?;
        let usage = legacy_goal_usage(&tx, goal_id)?;
        if goal.state.is_terminal()
            || process.goal_id != *goal_id
            || !process.state.is_live()
            || usage.pending()
            || usage.exhausted()
            || !valid_request_id(request_id)
        {
            return Err(conflict());
        }
        let key = RowKey {
            request_id,
            goal_id: goal_id.as_str(),
            process_id: process_id.as_str(),
        };
        insert_row(&tx, &key, RowValues::missing(), false)?;
        let updated = legacy_goal_usage(&tx, goal_id)?;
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
        if (tokens.is_none() && cost.is_none())
            || tokens.is_some_and(|amount| amount < 0)
            || cost.as_ref().is_some_and(|charge| !charge.valid(0))
        {
            return Err(BoardError::Validation("Invalid actual usage".into()));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let existing = load_row(&tx, request_id)?.ok_or_else(conflict)?;
        if existing.process_id != process_id.as_str() {
            return Err(conflict());
        }
        let goal_id: GoalId = crate::goals::parse_col(&existing.goal_id, "goal_id")?;
        let settlement = legacy_settlement(request_id, tokens, cost);
        let ctx = ApplyContext {
            goal_id: &goal_id,
            process_id,
            request_id,
        };
        apply_in_tx(&tx, &ctx, &settlement, ApplyMode::Legacy)?;
        let updated = legacy_goal_usage(&tx, &goal_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
