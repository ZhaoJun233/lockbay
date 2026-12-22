use super::{
    UsageStatus,
    usage_raw_ledger::{RawArgs, resolve_raw_cost, store_record},
    usage_state::{ProcessUsageState, hydrate_raw_ledger},
};
use lockbay_core::driver::DriverRawCost;
use lockbay_core::{GoalId, ProcessId, UsageReport, UsageSettlement};
use lockbay_store::{Blackboard, BoardError, usage::Limits};
use std::path::Path;

/// 单次结算的统一落库上下文：读预算态（读错显式报错并阻断准入），
/// 按数据库状态计算残差并提交 v2 结算。
pub(super) struct MeterCtx<'a> {
    pub(super) board: &'a mut Blackboard,
    pub(super) state: &'a mut ProcessUsageState,
    pub(super) goal_id: &'a GoalId,
    pub(super) proc_id: &'a ProcessId,
    pub(super) db: &'a Path,
}

impl MeterCtx<'_> {
    /// 旧解析链路/测试入口：显式传入已算好的残差。
    #[allow(dead_code)]
    pub(super) fn apply(
        &mut self,
        settlement: &UsageSettlement,
        residual: Option<(String, i128)>,
    ) -> Result<UsageStatus, BoardError> {
        self.apply_checked(settlement, residual, None)
    }

    /// Driver 消费链路：带原始十进制费用，按请求首次成功提交推进残差。
    pub(super) fn apply_driver(
        &mut self,
        settlement: &UsageSettlement,
        raw_cost: Option<&DriverRawCost>,
    ) -> Result<UsageStatus, BoardError> {
        self.apply_checked(settlement, None, raw_cost)
    }

    /// 待定 token 冲刷：保留旧兼容语义（允许目标已终结后落账）。
    pub(super) fn apply_flush(
        &mut self,
        settlement: &UsageSettlement,
    ) -> Result<UsageStatus, BoardError> {
        validate_settlement(settlement)?;
        let report = self.board.goal_usage_report(self.goal_id)?;
        if report.pending() || report.exhausted() {
            return Err(BoardError::Conflict(
                "Goal usage budget exhausted or settlement pending".into(),
            ));
        }
        let adjusted = reconcile_currency(&report.limits, settlement);
        if adjusted.tokens.is_missing() && adjusted.cost.is_missing() {
            return Err(BoardError::Validation(
                "Usage cost currency does not match goal limit".into(),
            ));
        }
        let outcome = self.board.apply_usage_settlement(
            self.proc_id.as_str(),
            self.goal_id.as_str(),
            &adjusted,
        )?;
        self.state.seen.insert(adjusted.request_id.clone());
        Ok(status_of(&outcome))
    }

    /// 将已准入的未结算行终结为缺报。
    pub(super) fn finalize_missing(&mut self, request_id: &str) -> Result<UsageStatus, BoardError> {
        let outcome = self.board.finalize_missing_usage(
            self.proc_id.as_str(),
            self.goal_id.as_str(),
            request_id,
        )?;
        self.state.seen.insert(request_id.to_owned());
        Ok(status_of(&outcome))
    }

    fn apply_checked(
        &mut self,
        settlement: &UsageSettlement,
        existing_residual: Option<(String, i128)>,
        raw_cost: Option<&DriverRawCost>,
    ) -> Result<UsageStatus, BoardError> {
        validate_settlement(settlement)?;
        hydrate_raw_ledger(self.state, self.db, self.proc_id)?;
        let report = self.board.goal_usage_report(self.goal_id)?;
        let mut adjusted = reconcile_currency(&report.limits, settlement);
        let key = settlement.request_id.as_str();
        let snapshot =
            self.board
                .usage_request_snapshot(self.proc_id.as_str(), self.goal_id.as_str(), key)?;
        let mut residual_update = existing_residual;
        let mut applied_raw = None;
        if let Some(raw) = raw_cost.filter(|_| !adjusted.cost.is_missing()) {
            let resolved = resolve_raw_cost(
                self.state,
                &mut adjusted,
                RawArgs {
                    request_id: key,
                    raw,
                    snapshot: snapshot.as_ref(),
                    existing: residual_update,
                },
                self.db,
                self.proc_id,
            )?;
            residual_update = resolved.residual;
            applied_raw = resolved.applied;
        }
        let outcome = self.board.apply_usage_settlement_checked(
            self.proc_id.as_str(),
            self.goal_id.as_str(),
            &adjusted,
        )?;
        let status = status_of(&outcome);
        self.state.seen.insert(key.to_owned());
        if !outcome.is_duplicate() && !adjusted.cost.is_missing() {
            if let Some(record) = applied_raw {
                store_record(self.db, self.proc_id, key, &record)?;
                self.state.applied_raw_costs.insert(key.to_owned(), record);
            }
            if let Some((currency, value)) = residual_update {
                self.state.residual.insert(currency, value);
            }
        }
        Ok(status)
    }
}

fn validate_settlement(settlement: &UsageSettlement) -> Result<(), BoardError> {
    if settlement.tokens.is_missing() && settlement.cost.is_missing() {
        return Err(BoardError::Validation(
            "Missing usage requires finalize_missing_usage".into(),
        ));
    }
    settlement
        .validate()
        .map_err(|error| BoardError::Validation(error.to_string()))
}

fn reconcile_currency(limits: &Limits, settlement: &UsageSettlement) -> UsageSettlement {
    let mut adjusted = settlement.clone();
    if let Some(cost) = settlement.cost.value()
        && limits
            .cost
            .as_ref()
            .is_some_and(|limit| limit.currency != cost.currency)
    {
        adjusted.cost = UsageReport::Missing;
    }
    adjusted
}

pub(super) fn status_of(outcome: &lockbay_store::usage::UsageApplyOutcome) -> UsageStatus {
    if outcome.is_duplicate() {
        UsageStatus::Duplicate
    } else {
        UsageStatus::Applied
    }
}
