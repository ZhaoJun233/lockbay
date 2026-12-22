use super::{
    report::{UsageAggregate, UsageApplyOutcome, UsageRequestRecord},
    v2_checked::{apply_checked_in_tx, request_snapshot},
    v2_read::read_goal_report,
    v2_tx::{ApplyContext, ApplyKind, ApplyMode, admit_pending_in_tx, apply_in_tx, finalize_in_tx},
};
use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{GoalId, ProcessId, UsageSettlement};
use rusqlite::{Transaction, TransactionBehavior};

fn parse_ids(process_id: &str, goal_id: &str) -> Result<(ProcessId, GoalId), BoardError> {
    let process = process_id
        .parse::<ProcessId>()
        .map_err(|error| BoardError::Validation(format!("invalid process_id: {error}")))?;
    let goal = goal_id
        .parse::<GoalId>()
        .map_err(|error| BoardError::Validation(format!("invalid goal_id: {error}")))?;
    Ok((process, goal))
}

fn begin(conn: &rusqlite::Connection) -> Result<Transaction<'_>, BoardError> {
    Ok(
        Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
            .map_err(StoreError::from)?,
    )
}

fn validate_request_id(request_id: &str) -> Result<(), BoardError> {
    if request_id.trim().is_empty() {
        return Err(BoardError::Validation("Invalid usage request_id".into()));
    }
    Ok(())
}

fn outcome(kind: ApplyKind, report: UsageAggregate) -> UsageApplyOutcome {
    match kind {
        ApplyKind::Applied => UsageApplyOutcome::Applied(report),
        ApplyKind::Upgraded => UsageApplyOutcome::Upgraded(report),
        ApplyKind::Duplicate => UsageApplyOutcome::Duplicate(report),
    }
}

impl Blackboard {
    pub fn apply_usage_settlement(
        &self,
        process_id: &str,
        goal_id: &str,
        settlement: &UsageSettlement,
    ) -> Result<UsageApplyOutcome, BoardError> {
        let (process, goal) = parse_ids(process_id, goal_id)?;
        validate_request_id(&settlement.request_id)?;
        let ctx = ApplyContext {
            goal_id: &goal,
            process_id: &process,
            request_id: &settlement.request_id,
        };
        let tx = begin(&self.conn)?;
        let kind = apply_in_tx(&tx, &ctx, settlement, ApplyMode::V2)?;
        let report = read_goal_report(&tx, &goal)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(outcome(kind, report))
    }

    pub fn finalize_missing_usage(
        &self,
        process_id: &str,
        goal_id: &str,
        request_id: &str,
    ) -> Result<UsageApplyOutcome, BoardError> {
        let (process, goal) = parse_ids(process_id, goal_id)?;
        validate_request_id(request_id)?;
        let ctx = ApplyContext {
            goal_id: &goal,
            process_id: &process,
            request_id,
        };
        let tx = begin(&self.conn)?;
        let kind = finalize_in_tx(&tx, &ctx)?;
        let report = read_goal_report(&tx, &goal)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(outcome(kind, report))
    }

    pub fn admit_pending_usage(
        &self,
        process_id: &str,
        goal_id: &str,
        request_id: &str,
    ) -> Result<UsageApplyOutcome, BoardError> {
        let (process, goal) = parse_ids(process_id, goal_id)?;
        validate_request_id(request_id)?;
        let ctx = ApplyContext {
            goal_id: &goal,
            process_id: &process,
            request_id,
        };
        let tx = begin(&self.conn)?;
        let report = admit_pending_in_tx(&tx, &ctx)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(UsageApplyOutcome::Applied(report))
    }
}

impl Blackboard {
    /// 事务内校验准入的结算：已有落库/已准入请求可正常结算、升级或幂等重放，
    /// 全新请求在 Goal 终态、预算耗尽或存在 pending/missing 时被拒绝。
    pub fn apply_usage_settlement_checked(
        &self,
        process_id: &str,
        goal_id: &str,
        settlement: &UsageSettlement,
    ) -> Result<UsageApplyOutcome, BoardError> {
        let (process, goal) = parse_ids(process_id, goal_id)?;
        validate_request_id(&settlement.request_id)?;
        let ctx = ApplyContext {
            goal_id: &goal,
            process_id: &process,
            request_id: &settlement.request_id,
        };
        let tx = begin(&self.conn)?;
        let kind = apply_checked_in_tx(&tx, &ctx, settlement)?;
        let report = read_goal_report(&tx, &goal)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(outcome(kind, report))
    }

    /// 按 `(process_id, goal_id, request_id)` 读取数据库中的请求落库快照。
    pub fn usage_request_snapshot(
        &self,
        process_id: &str,
        goal_id: &str,
        request_id: &str,
    ) -> Result<Option<UsageRequestRecord>, BoardError> {
        let (process, goal) = parse_ids(process_id, goal_id)?;
        validate_request_id(request_id)?;
        request_snapshot(&self.conn, &process, &goal, request_id)
    }
}
