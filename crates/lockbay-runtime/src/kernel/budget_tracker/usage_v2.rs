use super::{
    UsageStatus,
    usage_meter::{MeterCtx, status_of},
    usage_state::with_state,
};
use lockbay_core::driver::{DriverRawCost, DriverUsage};
use lockbay_core::{GoalId, ProcessId, UsagePrecision, UsageReport, UsageSettlement};
use lockbay_store::BoardError;
use std::path::Path;

/// 收口阶段供 `OutputPipeline` 直接喂入 `DriverEvent::Usage(DriverUsage)` 的 v2 计量入口。
#[allow(dead_code)]
pub(crate) struct UsageSession<'a> {
    db: &'a Path,
    goal_id: &'a GoalId,
    proc_id: &'a ProcessId,
}

#[allow(dead_code)]
impl<'a> UsageSession<'a> {
    pub(crate) fn new(db: &'a Path, goal_id: &'a GoalId, proc_id: &'a ProcessId) -> Self {
        Self {
            db,
            goal_id,
            proc_id,
        }
    }

    pub(crate) fn ingest_driver_usage(
        &mut self,
        usage: &DriverUsage,
    ) -> Result<UsageStatus, BoardError> {
        let mut board = crate::kernel::board_pool::checkout(self.db)?;
        with_state(self.db, self.proc_id, |state| {
            let mut ctx = MeterCtx {
                board: &mut board,
                state,
                goal_id: self.goal_id,
                proc_id: self.proc_id,
                db: self.db,
            };
            ingest_decoded(&mut ctx, &usage.settlement, usage.raw_cost.as_ref())
        })
    }

    pub(crate) fn ingest_settlement(
        &mut self,
        settlement: &UsageSettlement,
    ) -> Result<UsageStatus, BoardError> {
        self.ingest_driver_usage(&DriverUsage::from(settlement.clone()))
    }

    pub(crate) fn finalize_missing_turn(
        &mut self,
        request_id: &str,
    ) -> Result<UsageStatus, BoardError> {
        let board = crate::kernel::board_pool::checkout(self.db)?;
        let outcome = board.finalize_missing_usage(
            self.proc_id.as_str(),
            self.goal_id.as_str(),
            request_id,
        )?;
        let status = status_of(&outcome);
        with_state(self.db, self.proc_id, |state| {
            state.seen.insert(request_id.to_owned());
        });
        Ok(status)
    }
}

fn namespace(key: &str) -> Option<&str> {
    let mut parts = key.split(':');
    let prefix = parts.next()?;
    (prefix == "lb1" || prefix == "os1")
        .then(|| parts.next())
        .flatten()
}

fn ingest_decoded(
    ctx: &mut MeterCtx<'_>,
    settlement: &UsageSettlement,
    raw_cost: Option<&DriverRawCost>,
) -> Result<UsageStatus, BoardError> {
    settlement
        .validate()
        .map_err(|error| BoardError::Validation(error.to_string()))?;
    let namespace = namespace(&settlement.request_id);
    if settlement.tokens.is_missing() && settlement.cost.is_missing() {
        if namespace == Some("claude-msg") {
            return Ok(UsageStatus::NoUsage);
        }
        if namespace == Some("claude-result") && ctx.state.pending_total().is_some() {
            return claude_result(ctx, settlement, raw_cost);
        }
        return ctx.finalize_missing(&settlement.request_id);
    }
    match namespace {
        Some("claude-msg") => claude_message(ctx, settlement, raw_cost),
        Some("claude-result") => claude_result(ctx, settlement, raw_cost),
        _ => ctx.apply_driver(settlement, raw_cost),
    }
}

fn claude_message(
    ctx: &mut MeterCtx<'_>,
    settlement: &UsageSettlement,
    raw_cost: Option<&DriverRawCost>,
) -> Result<UsageStatus, BoardError> {
    if settlement.cost.is_missing() {
        if ctx.state.seen.contains(&settlement.request_id) {
            return Ok(UsageStatus::Duplicate);
        }
        let Some(tokens) = settlement.tokens.value().copied() else {
            return Ok(UsageStatus::NoUsage);
        };
        let estimated = matches!(settlement.tokens, UsageReport::Estimated(_));
        let (_, current_precision) = ctx
            .state
            .pending_total()
            .unwrap_or((0, UsagePrecision::Exact));
        let precision = if estimated || current_precision == UsagePrecision::Estimated {
            UsagePrecision::Estimated
        } else {
            UsagePrecision::Exact
        };
        ctx.state
            .stash_pending(settlement.request_id.clone(), tokens, precision);
        ctx.state.seen.insert(settlement.request_id.clone());
        return Ok(UsageStatus::Stashed);
    }
    let status = ctx.apply_driver(settlement, raw_cost)?;
    if status == UsageStatus::Applied || status == UsageStatus::Duplicate {
        ctx.state.drop_pending(&settlement.request_id);
    }
    if status == UsageStatus::Applied {
        ctx.state.claude_tokens_settled = true;
    }
    Ok(status)
}

fn pending_report(tokens: i64, precision: UsagePrecision) -> UsageReport<i64> {
    match precision {
        UsagePrecision::Estimated => UsageReport::Estimated(tokens),
        _ => UsageReport::Exact(tokens),
    }
}

fn claude_result(
    ctx: &mut MeterCtx<'_>,
    settlement: &UsageSettlement,
    raw_cost: Option<&DriverRawCost>,
) -> Result<UsageStatus, BoardError> {
    let pending = ctx.state.pending_total();
    // result 自带权威 tokens 时优先采用并覆盖暂存；否则沿用暂存精度。
    let tokens = match pending {
        Some((value, precision)) => {
            if settlement.tokens.value().is_some() {
                settlement.tokens.clone()
            } else {
                pending_report(value, precision)
            }
        }
        None if ctx.state.claude_tokens_settled => UsageReport::Exact(0),
        None => settlement.tokens.clone(),
    };
    let combined = UsageSettlement {
        request_id: settlement.request_id.clone(),
        tokens,
        cost: settlement.cost.clone(),
    };
    let status = ctx.apply_driver(&combined, raw_cost)?;
    if status == UsageStatus::Applied {
        if pending.is_some() {
            ctx.state.clear_pending();
        }
        ctx.state.claude_tokens_settled = false;
    }
    Ok(status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        budget_tracker::{
            aggregate_exhausted_with_pending, goal_exhausted_with_pending, pending_tokens,
        },
        rpc_wire::ProcessUsageView,
    };
    use lockbay_core::{
        CapMask, ContextMode, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind,
        UsageCharge,
    };
    use lockbay_store::{
        Blackboard, NewGoal, NewProcess,
        usage::{Charge, Limits},
    };
    use std::path::PathBuf;
    use tempfile::TempDir;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    struct Harness {
        _dir: TempDir,
        db: PathBuf,
        goal_id: GoalId,
        proc_id: ProcessId,
    }

    fn setup(limits: Limits) -> Result<Harness, Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("board.db");
        let goal_id: GoalId = "goal-1".parse()?;
        let proc_id: ProcessId = "proc-root".parse()?;
        let mut board = Blackboard::new(&db)?;
        board.create_goal(&NewGoal {
            goal_id: goal_id.clone(),
            workspace_id: "ws-1".into(),
            title: "Usage".into(),
            prompt: "prompt".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: limits,
        })?;
        board.create_process(&NewProcess {
            process_id: proc_id.clone(),
            goal_id: goal_id.clone(),
            parent_id: None,
            kind: ProcessKind::Root,
            isolation_mode: IsolationMode::Worktree,
            context_mode: ContextMode::Persistent,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            depth: 0,
            generation: 1,
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            worktree_path: None,
        })?;
        Ok(Harness {
            _dir: dir,
            db,
            goal_id,
            proc_id,
        })
    }

    fn report(h: &Harness) -> Result<lockbay_store::usage::UsageAggregate, BoardError> {
        Blackboard::new(&h.db)?.goal_usage_report(&h.goal_id)
    }

    fn settlement(
        request_id: &str,
        tokens: UsageReport<i64>,
        cost: UsageReport<UsageCharge>,
    ) -> UsageSettlement {
        UsageSettlement {
            request_id: request_id.into(),
            tokens,
            cost,
        }
    }

    fn charge(currency: &str, minor: i64) -> Result<UsageCharge, Box<dyn std::error::Error>> {
        Ok(UsageCharge::new(currency, minor)?)
    }

    #[test]
    fn late_corrections_upgrade_without_double_counting_and_reject_downgrades() -> TestResult {
        let h = setup(Limits {
            tokens: Some(100),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 1000,
            }),
        })?;
        let mut session = UsageSession::new(&h.db, &h.goal_id, &h.proc_id);
        let zero_cost = UsageReport::Exact(charge("USD", 0)?);
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-1",
                UsageReport::Missing,
                zero_cost.clone()
            ))?,
            UsageStatus::Applied
        );
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-1",
                UsageReport::Estimated(40),
                UsageReport::Missing
            ))?,
            UsageStatus::Applied
        );
        let after_estimate = report(&h)?;
        assert_eq!(after_estimate.requests, 1);
        assert_eq!(after_estimate.tokens, Some(40));
        assert_eq!(after_estimate.estimated_tokens_count, 1);
        assert_eq!(after_estimate.missing_tokens, 0);
        assert_eq!(after_estimate.costs.get("USD"), Some(&0));

        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-1",
                UsageReport::Exact(35),
                UsageReport::Missing
            ))?,
            UsageStatus::Applied
        );
        let exact = report(&h)?;
        assert_eq!(exact.requests, 1, "late correction must not double count");
        assert_eq!(exact.tokens, Some(35));
        assert_eq!(exact.estimated_tokens_count, 0);
        assert_eq!(exact.missing_tokens, 0);
        assert_eq!(exact.costs.get("USD"), Some(&0));

        assert_eq!(
            session.ingest_settlement(&settlement("req-1", UsageReport::Exact(35), zero_cost))?,
            UsageStatus::Duplicate
        );
        assert!(
            session
                .ingest_settlement(&settlement(
                    "req-1",
                    UsageReport::Estimated(30),
                    UsageReport::Missing
                ))
                .is_err(),
            "exact value must not downgrade to estimated"
        );
        assert!(
            session
                .ingest_settlement(&settlement(
                    "req-1",
                    UsageReport::Exact(36),
                    UsageReport::Missing
                ))
                .is_err(),
            "same-precision conflict must be rejected"
        );
        assert_eq!(report(&h)?.tokens, Some(35));
        Ok(())
    }

    #[test]
    fn cross_currency_overwrite_is_rejected() -> TestResult {
        let h = setup(Limits::default())?;
        let mut session = UsageSession::new(&h.db, &h.goal_id, &h.proc_id);
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-c",
                UsageReport::Exact(10),
                UsageReport::Exact(charge("USD", 5)?)
            ))?,
            UsageStatus::Applied
        );
        assert!(
            session
                .ingest_settlement(&settlement(
                    "req-c",
                    UsageReport::Missing,
                    UsageReport::Exact(charge("EUR", 5)?)
                ))
                .is_err(),
            "cross-currency overwrite must be rejected"
        );
        let after = report(&h)?;
        assert_eq!(after.costs.get("USD"), Some(&5));
        assert!(!after.costs.contains_key("EUR"));
        Ok(())
    }

    #[test]
    fn limit_equality_exhausts_exactly_and_pending_tokens_count() -> TestResult {
        let h = setup(Limits {
            tokens: Some(100),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 100,
            }),
        })?;
        let mut session = UsageSession::new(&h.db, &h.goal_id, &h.proc_id);
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-1",
                UsageReport::Exact(99),
                UsageReport::Exact(charge("USD", 99)?)
            ))?,
            UsageStatus::Applied
        );
        let below = report(&h)?;
        assert!(!below.exhausted());
        assert!(!aggregate_exhausted_with_pending(&below, 0));
        assert!(aggregate_exhausted_with_pending(&below, 1));
        assert!(!goal_exhausted_with_pending(&h.db, &h.goal_id, &h.proc_id)?);

        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-2",
                UsageReport::Exact(1),
                UsageReport::Exact(charge("USD", 1)?)
            ))?,
            UsageStatus::Applied
        );
        let equal = report(&h)?;
        assert!(equal.exhausted(), "tokens == limit and cost == limit");
        assert!(goal_exhausted_with_pending(&h.db, &h.goal_id, &h.proc_id)?);
        assert!(
            session
                .ingest_settlement(&settlement(
                    "req-3",
                    UsageReport::Exact(1),
                    UsageReport::Missing
                ))
                .is_err(),
            "new admission must be blocked after exhaustion"
        );

        let cost_only = setup(Limits {
            tokens: None,
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 50,
            }),
        })?;
        let mut session = UsageSession::new(&cost_only.db, &cost_only.goal_id, &cost_only.proc_id);
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-cost",
                UsageReport::Missing,
                UsageReport::Exact(charge("USD", 50)?)
            ))?,
            UsageStatus::Applied
        );
        assert!(report(&cost_only)?.exhausted(), "cost == limit");
        Ok(())
    }

    #[test]
    fn estimated_limit_and_pending_readings_block_new_admission() -> TestResult {
        let h = setup(Limits {
            tokens: Some(100),
            cost: None,
        })?;
        let mut session = UsageSession::new(&h.db, &h.goal_id, &h.proc_id);
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-est",
                UsageReport::Estimated(100),
                UsageReport::Missing
            ))?,
            UsageStatus::Applied
        );
        let est = report(&h)?;
        assert_eq!(est.tokens, Some(100));
        assert_eq!(est.estimated_tokens_count, 1);
        assert!(est.exhausted(), "estimated value reaching limit exhausts");
        assert!(
            session
                .ingest_settlement(&settlement(
                    "req-next",
                    UsageReport::Exact(1),
                    UsageReport::Missing
                ))
                .is_err()
        );

        let pending = setup(Limits {
            tokens: Some(100),
            cost: None,
        })?;
        let board = Blackboard::new(&pending.db)?;
        board.admit_pending_usage(
            pending.proc_id.as_str(),
            pending.goal_id.as_str(),
            "req-pending",
        )?;
        let admitted = report(&pending)?;
        assert_eq!(admitted.pending, 1);
        assert!(admitted.pending());
        drop(board);
        let mut session = UsageSession::new(&pending.db, &pending.goal_id, &pending.proc_id);
        assert!(
            session
                .ingest_settlement(&settlement(
                    "req-blocked",
                    UsageReport::Exact(1),
                    UsageReport::Missing
                ))
                .is_err(),
            "settled=0 row must block new admission"
        );
        assert_eq!(
            session.finalize_missing_turn("req-pending")?,
            UsageStatus::Applied
        );
        assert_eq!(
            session.finalize_missing_turn("req-pending")?,
            UsageStatus::Duplicate
        );
        let settled = report(&pending)?;
        assert_eq!(settled.pending, 0);
        assert_eq!(settled.requests, 1);
        assert_eq!(settled.missing_tokens, 1);
        assert_eq!(
            session.finalize_missing_turn("req-finalized-new")?,
            UsageStatus::Applied
        );
        assert_eq!(report(&pending)?.pending, 0);

        let gap = setup(Limits {
            tokens: Some(100),
            cost: None,
        })?;
        let mut session = UsageSession::new(&gap.db, &gap.goal_id, &gap.proc_id);
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-gap",
                UsageReport::Missing,
                UsageReport::Exact(charge("USD", 1)?)
            ))?,
            UsageStatus::Applied
        );
        assert!(report(&gap)?.pending());
        assert!(
            session
                .ingest_settlement(&settlement(
                    "req-new",
                    UsageReport::Exact(1),
                    UsageReport::Missing
                ))
                .is_err(),
            "missing reading on limited dimension blocks admission"
        );
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-gap",
                UsageReport::Estimated(10),
                UsageReport::Missing
            ))?,
            UsageStatus::Applied
        );
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-gap",
                UsageReport::Exact(10),
                UsageReport::Missing
            ))?,
            UsageStatus::Applied
        );
        assert!(!report(&gap)?.pending());
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-new",
                UsageReport::Exact(1),
                UsageReport::Missing
            ))?,
            UsageStatus::Applied
        );
        Ok(())
    }

    #[test]
    fn claude_turn_merges_pending_tokens_into_result_and_clears() -> TestResult {
        let h = setup(Limits {
            tokens: Some(1000),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 1000,
            }),
        })?;
        let mut session = UsageSession::new(&h.db, &h.goal_id, &h.proc_id);
        let message = settlement(
            "os1:claude-msg:aaaa",
            UsageReport::Estimated(30),
            UsageReport::Missing,
        );
        assert_eq!(session.ingest_settlement(&message)?, UsageStatus::Stashed);
        assert_eq!(pending_tokens(&h.db, &h.proc_id), 30);
        assert_eq!(report(&h)?.requests, 0);
        let result = settlement(
            "os1:claude-result:bbbb",
            UsageReport::Exact(30),
            UsageReport::Estimated(charge("USD", 2)?),
        );
        assert_eq!(session.ingest_settlement(&result)?, UsageStatus::Applied);
        assert_eq!(pending_tokens(&h.db, &h.proc_id), 0);
        let merged = report(&h)?;
        assert_eq!(merged.requests, 1);
        assert_eq!(merged.tokens, Some(30));
        assert_eq!(merged.costs.get("USD"), Some(&2));
        assert_eq!(merged.estimated_tokens_count, 0);
        assert_eq!(merged.estimated_cost_count, 1);
        assert_eq!(merged.missing_tokens, 0);
        assert_eq!(merged.missing_cost, 0);
        assert_eq!(session.ingest_settlement(&result)?, UsageStatus::Duplicate);
        Ok(())
    }

    #[test]
    fn zero_values_serialize_as_zero_decimal_strings() -> TestResult {
        let h = setup(Limits::default())?;
        let mut session = UsageSession::new(&h.db, &h.goal_id, &h.proc_id);
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-zero",
                UsageReport::Exact(0),
                UsageReport::Exact(charge("USD", 0)?)
            ))?,
            UsageStatus::Applied
        );
        let zero = report(&h)?;
        assert_eq!(zero.tokens, Some(0));
        assert_eq!(zero.costs.get("USD"), Some(&0));
        let view =
            ProcessUsageView::from_report(h.proc_id.to_string(), h.goal_id.to_string(), zero);
        let json = serde_json::to_value(&view)?;
        assert_eq!(json["tokens"], "0");
        assert_eq!(json["costs"]["USD"], "0");
        assert_eq!(json["requests"], 1);
        assert_eq!(json["missing_tokens"], 0);
        assert_eq!(json["missing_cost"], 0);
        assert_eq!(json["estimated_tokens_count"], 0);
        assert_eq!(json["estimated_cost_count"], 0);
        assert_eq!(json["pending"], 0);
        Ok(())
    }

    #[test]
    fn large_i128_totals_serialize_without_truncation() -> TestResult {
        let h = setup(Limits::default())?;
        let mut session = UsageSession::new(&h.db, &h.goal_id, &h.proc_id);
        let tokens = 9_000_000_000_000_000_000i64;
        let minor = 7_000_000_000_000_000_000i64;
        let cost = UsageReport::Exact(charge("USD", minor)?);
        for key in ["req-big-a", "req-big-b"] {
            assert_eq!(
                session.ingest_settlement(&settlement(
                    key,
                    UsageReport::Exact(tokens),
                    cost.clone()
                ))?,
                UsageStatus::Applied
            );
        }
        let total = report(&h)?;
        assert_eq!(total.tokens, Some(i128::from(tokens) * 2));
        assert_eq!(total.costs.get("USD"), Some(&(i128::from(minor) * 2)));
        let view =
            ProcessUsageView::from_report(h.proc_id.to_string(), h.goal_id.to_string(), total);
        let json = serde_json::to_value(&view)?;
        assert_eq!(json["tokens"], "18000000000000000000");
        assert_eq!(json["costs"]["USD"], "14000000000000000000");
        assert!(
            json["tokens"]
                .as_str()
                .is_some_and(|value| value.len() == 20)
        );
        Ok(())
    }

    #[test]
    fn db_read_failure_is_explicit_and_blocks_admission_until_repair() -> TestResult {
        let h = setup(Limits {
            tokens: Some(100),
            cost: None,
        })?;
        let mut session = UsageSession::new(&h.db, &h.goal_id, &h.proc_id);
        let ext = rusqlite::Connection::open(&h.db)?;
        ext.execute_batch("alter table goal_meter_limits rename column tokens to removed")?;
        assert!(
            session
                .ingest_settlement(&settlement(
                    "req-db",
                    UsageReport::Exact(1),
                    UsageReport::Missing
                ))
                .is_err(),
            "DB read failure must propagate instead of becoming false/None"
        );
        assert!(goal_exhausted_with_pending(&h.db, &h.goal_id, &h.proc_id).is_err());
        ext.execute_batch("alter table goal_meter_limits rename column removed to tokens")?;
        assert_eq!(
            session.ingest_settlement(&settlement(
                "req-db",
                UsageReport::Exact(1),
                UsageReport::Missing
            ))?,
            UsageStatus::Applied,
            "failed admission must not have committed or marked the key seen"
        );
        let after = report(&h)?;
        assert_eq!(after.requests, 1);
        assert_eq!(after.tokens, Some(1));
        Ok(())
    }
}
