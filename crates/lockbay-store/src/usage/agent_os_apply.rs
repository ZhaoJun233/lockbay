use super::{
    Charge,
    v2_read::legacy_goal_usage,
    v2_tx::{ApplyContext, ApplyKind, ApplyMode, apply_in_tx},
};
use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{GoalId, ProcessId, UsageCharge, UsageReport, UsageSettlement};
use rusqlite::TransactionBehavior;

pub struct UsageRequest<'a> {
    pub goal_id: &'a GoalId,
    pub process_id: &'a ProcessId,
    pub request_id: &'a str,
    pub tokens: Option<i64>,
    pub cost: Option<Charge>,
}

pub enum UsageApply {
    Applied(super::Usage),
    Duplicate(super::Usage),
}

impl Blackboard {
    /// 旧协议入口：以 Exact 精度桥接到 v2 双维度结算，保留原有准入与触发校验语义。
    pub fn apply_process_usage(
        &mut self,
        request: &UsageRequest<'_>,
    ) -> Result<UsageApply, BoardError> {
        if (request.tokens.is_none() && request.cost.is_none())
            || request.tokens.is_some_and(|amount| amount < 0)
            || request.cost.as_ref().is_some_and(|charge| !charge.valid(0))
        {
            return Err(BoardError::Validation("Invalid actual usage".into()));
        }
        let tokens = match request.tokens {
            Some(value) => UsageReport::Exact(value),
            None => UsageReport::Missing,
        };
        let cost = match &request.cost {
            Some(Charge { currency, minor }) => UsageReport::Exact(UsageCharge {
                currency: currency.clone(),
                minor: *minor,
            }),
            None => UsageReport::Missing,
        };
        let settlement = UsageSettlement {
            request_id: request.request_id.to_owned(),
            tokens,
            cost,
        };
        let ctx = ApplyContext {
            goal_id: request.goal_id,
            process_id: request.process_id,
            request_id: request.request_id,
        };
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let kind = apply_in_tx(&tx, &ctx, &settlement, ApplyMode::Legacy)?;
        let updated = legacy_goal_usage(&tx, request.goal_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(match kind {
            ApplyKind::Duplicate => UsageApply::Duplicate(updated),
            ApplyKind::Applied | ApplyKind::Upgraded => UsageApply::Applied(updated),
        })
    }
}
