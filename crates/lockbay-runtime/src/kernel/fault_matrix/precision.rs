use super::{Fixture, Test};
use crate::kernel::{
    budget_tracker::{UsageSession, UsageStatus},
    child_preauth::ensure_budget_allows_child,
};
use lockbay_core::{
    PermissionMode, UsageCharge,
    UsageReport::{self, Estimated, Exact, Missing},
    UsageSettlement,
};
use lockbay_store::{BoardError, usage::UsageRequestRecord};

fn reading(tokens: UsageReport<i64>, cost: UsageReport<UsageCharge>) -> UsageSettlement {
    UsageSettlement {
        request_id: "upgrade".into(),
        tokens,
        cost,
    }
}

fn stored(f: &Fixture) -> Test<UsageRequestRecord> {
    f.board()?
        .usage_request_snapshot(f.root.as_str(), f.goal.as_str(), "upgrade")?
        .ok_or_else(|| "missing settlement".into())
}

#[test]
fn dimensions_upgrade_independently_and_rejected_replays_are_atomic() -> Test {
    let f = Fixture::new(PermissionMode::Auto, Default::default())?;
    let root = f.start_root()?;
    let mut meter = UsageSession::new(&f.db, &f.goal, &root.claims.process_id);
    assert_eq!(
        meter.finalize_missing_turn("upgrade")?,
        UsageStatus::Applied
    );
    let cost = |minor| UsageCharge {
        currency: "USD".into(),
        minor,
    };
    let mut prev = stored(&f)?;
    assert!(prev.settled && prev.tokens.is_missing() && prev.cost.is_missing());
    for (delta, expected) in [
        (
            reading(Estimated(7), Missing),
            reading(Estimated(7), Missing),
        ),
        (
            reading(Missing, Estimated(cost(4))),
            reading(Estimated(7), Estimated(cost(4))),
        ),
        (
            reading(Exact(6), Missing),
            reading(Exact(6), Estimated(cost(4))),
        ),
        (
            reading(Missing, Exact(cost(3))),
            reading(Exact(6), Exact(cost(3))),
        ),
    ] {
        assert_eq!(meter.ingest_settlement(&delta)?, UsageStatus::Applied);
        let saved = stored(&f)?;
        assert_ne!(saved, prev);
        assert_eq!(saved.tokens, expected.tokens);
        assert_eq!(saved.cost, expected.cost);
        assert_eq!(meter.ingest_settlement(&delta)?, UsageStatus::Duplicate);
        assert_eq!(stored(&f)?, saved);
        prev = saved;
    }
    let before = f.board()?.goal_usage_report(&f.goal)?;
    assert_eq!(
        (before.requests, before.tokens, before.costs["USD"]),
        (1, Some(6), 3)
    );
    assert_eq!(
        (before.estimated_tokens_count, before.estimated_cost_count),
        (0, 0)
    );
    for (delta, message) in [
        (reading(Exact(8), Missing), "conflict"),
        (reading(Missing, Exact(cost(9))), "conflict"),
        (reading(Estimated(6), Missing), "downgrade"),
        (reading(Missing, Estimated(cost(3))), "downgrade"),
        (
            reading(Missing, Exact(UsageCharge::new("EUR", 3)?)),
            "Cross-currency",
        ),
    ] {
        let result = meter.ingest_settlement(&delta);
        assert!(
            matches!(result, Err(BoardError::Conflict(ref reason)) if reason.contains(message)),
            "{delta:?} {result:?}"
        );
        assert_eq!(stored(&f)?, prev);
        assert_eq!(f.board()?.goal_usage_report(&f.goal)?, before);
    }
    ensure_budget_allows_child(&root.claims, &f.repo)?;
    Ok(())
}
