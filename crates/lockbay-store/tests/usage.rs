use lockbay_core::{
    CapMask, ContextMode, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind,
    UsageCharge, UsageReport, UsageSettlement,
};
use lockbay_store::{
    Attempt, Blackboard, NewGoal, NewProcess, NewTask, RetryPatch, Step,
    usage::{Charge, Limits, UsageAggregate, UsageApplyOutcome},
};
use std::{error::Error, sync::Barrier};

type Result = std::result::Result<(), Box<dyn Error>>;

fn task(id: &str) -> NewTask {
    NewTask {
        task_id: id.into(),
        title: "sample".into(),
        prompt: "sample".into(),
        design_assets: None,
        verify_cmd: None,
        depends_on: vec![],
    }
}

fn charge(minor: i64) -> Charge {
    Charge {
        currency: "USD".into(),
        minor,
    }
}

fn owner() -> Attempt {
    Attempt {
        task: "task".into(),
        agent: "runner".into(),
        number: 1,
    }
}

#[test]
fn legacy_migration_and_unreported_are_distinct_from_zero() -> Result {
    let home = tempfile::tempdir()?;
    let path = home.path().join("board.db");
    Blackboard::new(&path)?.create(&task("task"))?;
    rusqlite::Connection::open(&path)?.execute_batch(
        "PRAGMA user_version=0; DROP TABLE meter_requests; DROP TABLE meter_limits;",
    )?;
    let mut board = Blackboard::new(&path)?;
    let first = owner();
    let base = board.usage("task")?;
    assert!(!base.pending() && !base.exhausted() && base.tokens.is_none() && base.costs.is_empty());
    board.claim(&first.agent, &[])?;
    board.admit(&first, "one")?;
    let second = board.admit(&first, "two")?;
    assert_eq!(second.missing_tokens, 2);
    assert!(!second.pending());
    let zero = board.settle("task", "one", Some(0), Some(charge(0)))?;
    assert_eq!(zero.tokens, Some(0));
    assert_eq!(zero.costs["USD"], 0);
    let actual = board.settle(
        "task",
        "two",
        Some(7),
        Some(Charge {
            currency: "EUR".into(),
            minor: 3,
        }),
    )?;
    assert_eq!(actual.costs.len(), 2);
    assert_eq!(actual.costs["EUR"], 3);
    assert_eq!(actual, Blackboard::new(&path)?.usage("task")?);
    Ok(())
}

#[test]
fn limits_and_partial_reports_are_atomic_across_retry() -> Result {
    let home = tempfile::tempdir()?;
    let path = home.path().join("board.db");
    let mut board = Blackboard::new(&path)?;
    for invalid in [
        Limits {
            tokens: Some(0),
            cost: None,
        },
        Limits {
            tokens: Some(-1),
            cost: None,
        },
        Limits {
            tokens: None,
            cost: Some(charge(0)),
        },
        Limits {
            tokens: None,
            cost: Some(Charge {
                currency: "usd".into(),
                minor: 1,
            }),
        },
    ] {
        assert!(board.create_metered(&task("task"), &invalid).is_err());
        assert!(board.get("task")?.is_none());
    }
    let first = owner();
    board.create_metered(
        &task("task"),
        &Limits {
            tokens: Some(9),
            cost: Some(charge(10)),
        },
    )?;
    board.claim(&first.agent, &[])?;
    board.admit(&first, "request")?;
    assert!(board.admit(&first, "second").is_err());
    board.advance(&first, Step::Wait)?;
    let partial = board.settle("task", "request", Some(8), None)?;
    assert!(partial.pending() && !partial.exhausted());
    assert!(
        board
            .settle("task", "request", Some(7), Some(charge(4)))
            .is_err()
    );
    assert!(
        board
            .settle("task", "request", None, Some(charge(-1)))
            .is_err()
    );
    assert!(board.settle("task", "request", None, None).is_err());
    assert_eq!(board.usage("task")?, partial);
    board.advance(
        &first,
        Step::Finish {
            summary: "stopped",
            snapshot: None,
        },
    )?;
    assert!(board.delete("task").is_err());
    board.retry(
        "task",
        &RetryPatch {
            prompt: "again".into(),
            verify_cmd: None,
        },
    )?;
    board.claim(&first.agent, &[])?;
    let second = Attempt {
        number: 2,
        ..first.clone()
    };
    assert!(board.admit(&second, "second").is_err());
    let complete = board.settle("task", "request", None, Some(charge(9)))?;
    assert!(!complete.pending() && !complete.exhausted());
    assert!(board.admit(&first, "second").is_err());
    assert!(board.admit(&second, "request").is_err());
    board.admit(&second, "second")?;
    let final_usage = board.settle("task", "second", Some(2), Some(charge(1)))?;
    assert!(final_usage.exhausted());
    assert_eq!(final_usage.tokens, Some(10));
    assert_eq!(final_usage.costs["USD"], 10);
    assert!(board.admit(&second, "third").is_err());
    assert_eq!(
        Blackboard::new(&path)?.settle("task", "request", Some(8), Some(charge(9)))?,
        final_usage
    );
    board.advance(
        &second,
        Step::Finish {
            summary: "Task budget exhausted",
            snapshot: None,
        },
    )?;
    let queued = board.retry(
        "task",
        &RetryPatch {
            prompt: "check".into(),
            verify_cmd: None,
        },
    )?;
    assert_eq!(
        board.settle("task", "second", Some(2), Some(charge(1)))?,
        final_usage
    );
    assert_eq!(board.get("task")?, Some(queued));
    Ok(())
}

#[test]
fn late_actuals_exceed_i64_without_wrapping_or_moving_tasks() -> Result {
    let home = tempfile::tempdir()?;
    let mut board = Blackboard::new(&home.path().join("board.db"))?;
    board.create_metered(
        &task("task"),
        &Limits {
            tokens: Some(i64::MAX),
            cost: None,
        },
    )?;
    board.claim("runner", &[])?;
    board.admit(&owner(), "one")?;
    board.settle("task", "one", Some(1), None)?;
    board.admit(&owner(), "two")?;
    board.advance(
        &owner(),
        Step::Finish {
            summary: "Cancelled",
            snapshot: None,
        },
    )?;
    let result = board.settle("task", "two", Some(i64::MAX), None)?;
    assert!(result.exhausted());
    assert_eq!(result.tokens, Some(i128::from(i64::MAX) + 1));
    assert_eq!(
        board
            .get("task")?
            .ok_or("missing")?
            .summary_result
            .as_deref(),
        Some("Task budget exhausted")
    );
    Ok(())
}

#[test]
fn skipped_settlement_update_rolls_back_and_retries_after_trigger_removed() -> Result {
    use lockbay_core::{
        CapMask, ContextMode, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind,
    };
    use lockbay_store::{
        BoardError, NewGoal, NewProcess,
        usage::{Charge, Limits, UsageApply, UsageRequest},
    };
    let home = tempfile::tempdir()?;
    let path = home.path().join("board.db");
    let mut board = Blackboard::new(&path)?;
    let goal_id: GoalId = "goal-usage0001".parse()?;
    let proc_id: ProcessId = "proc-usage0001".parse()?;
    board.create_goal(&NewGoal {
        goal_id: goal_id.clone(),
        workspace_id: "ws-1".into(),
        title: "Usage".into(),
        prompt: "p".into(),
        permission_mode: PermissionMode::Auto,
        isolation_mode: IsolationMode::Worktree,
        model_name: None,
        reasoning_effort: None,
        reference_dirs: vec![],
        usage_limits: Limits {
            tokens: Some(100),
            cost: None,
        },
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
    let conn = rusqlite::Connection::open(&path)?;
    conn.execute_batch(
        "CREATE TRIGGER skip_settlement BEFORE UPDATE ON process_meter_requests \
         BEGIN SELECT RAISE(IGNORE); END;",
    )?;
    let charge = Charge {
        currency: "USD".into(),
        minor: 13,
    };
    let fresh = UsageRequest {
        goal_id: &goal_id,
        process_id: &proc_id,
        request_id: "r3-fresh",
        tokens: Some(50),
        cost: Some(charge.clone()),
    };
    assert!(matches!(
        board.apply_process_usage(&fresh),
        Err(BoardError::Conflict(_))
    ));
    let rows: i64 = conn.query_row(
        "SELECT COUNT(*) FROM process_meter_requests WHERE request_id='r3-fresh';",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(rows, 0, "failed settlement must roll back its INSERT");
    assert_eq!(board.goal_usage(&goal_id)?.requests, 0);
    conn.execute(
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id) \
         VALUES('r3-admit',?1,?2);",
        [goal_id.as_str(), proc_id.as_str()],
    )?;
    let admitted = UsageRequest {
        goal_id: &goal_id,
        process_id: &proc_id,
        request_id: "r3-admit",
        tokens: Some(10),
        cost: Some(charge),
    };
    assert!(matches!(
        board.apply_process_usage(&admitted),
        Err(BoardError::Conflict(_))
    ));
    let still_null: Option<i64> = conn.query_row(
        "SELECT tokens FROM process_meter_requests WHERE request_id='r3-admit';",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(still_null, None, "failed update must not alter the row");
    conn.execute_batch("DROP TRIGGER skip_settlement;")?;
    match board.apply_process_usage(&admitted)? {
        UsageApply::Applied(usage) => {
            assert_eq!(usage.requests, 1);
            assert_eq!(usage.tokens, Some(10));
            assert_eq!(usage.costs.get("USD"), Some(&13));
        }
        UsageApply::Duplicate(_) => return Err("supplementary settlement must apply".into()),
    }
    match board.apply_process_usage(&fresh)? {
        UsageApply::Applied(usage) => {
            assert_eq!(usage.requests, 2);
            assert_eq!(usage.tokens, Some(60));
            assert_eq!(usage.costs.get("USD"), Some(&26));
        }
        UsageApply::Duplicate(_) => return Err("fresh settlement must apply".into()),
    }
    assert!(matches!(
        board.apply_process_usage(&fresh)?,
        UsageApply::Duplicate(_)
    ));
    Ok(())
}

#[test]
fn competing_admission_and_duplicate_settlement_count_once() -> Result {
    let home = tempfile::tempdir()?;
    let path = home.path().join("board.db");
    let mut board = Blackboard::new(&path)?;
    board.create_metered(
        &task("task"),
        &Limits {
            tokens: Some(5),
            cost: None,
        },
    )?;
    board.claim("runner", &[])?;
    let barrier = Barrier::new(4);
    let boards = (0..4)
        .map(|_| Blackboard::new(&path))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let accepted = std::thread::scope(|scope| {
        let jobs: Vec<_> = boards
            .into_iter()
            .map(|mut db| {
                let start = &barrier;
                scope.spawn(move || {
                    start.wait();
                    let allowed = db.admit(&owner(), "unique").is_ok();
                    let result = db.settle("task", "unique", Some(5), None);
                    (allowed, result)
                })
            })
            .collect();
        jobs.into_iter()
            .map(|job| job.join().map_err(|_| "worker failed"))
            .collect::<std::result::Result<Vec<_>, _>>()
    })?;
    assert_eq!(accepted.iter().filter(|item| item.0).count(), 1);
    for (_, result) in accepted {
        let usage = result?;
        assert!(usage.exhausted());
        assert_eq!(usage.tokens, Some(5));
        assert_eq!(usage.requests, 1);
    }
    Ok(())
}

fn setup_v2(
    path: &std::path::Path,
    limits: Limits,
) -> std::result::Result<(Blackboard, GoalId, ProcessId), Box<dyn Error>> {
    let mut board = Blackboard::new(path)?;
    let goal: GoalId = "goal-usage0001".parse()?;
    let process: ProcessId = "proc-usage0001".parse()?;
    board.create_goal(&NewGoal {
        goal_id: goal.clone(),
        workspace_id: "ws-1".into(),
        title: "Usage".into(),
        prompt: "p".into(),
        permission_mode: PermissionMode::Auto,
        isolation_mode: IsolationMode::Worktree,
        model_name: None,
        reasoning_effort: None,
        reference_dirs: vec![],
        usage_limits: limits,
    })?;
    board.create_process(&NewProcess {
        process_id: process.clone(),
        goal_id: goal.clone(),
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
    Ok((board, goal, process))
}

fn v2_settlement(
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

fn usd(minor: i64) -> UsageReport<UsageCharge> {
    UsageReport::Exact(UsageCharge {
        currency: "USD".into(),
        minor,
    })
}

fn applied(outcome: UsageApplyOutcome) -> UsageAggregate {
    match outcome {
        UsageApplyOutcome::Applied(report) => report,
        other => panic!("expected Applied, got {other:?}"),
    }
}

fn upgraded(outcome: UsageApplyOutcome) -> UsageAggregate {
    match outcome {
        UsageApplyOutcome::Upgraded(report) => report,
        other => panic!("expected Upgraded, got {other:?}"),
    }
}

fn duplicate(outcome: UsageApplyOutcome) -> UsageAggregate {
    match outcome {
        UsageApplyOutcome::Duplicate(report) => report,
        other => panic!("expected Duplicate, got {other:?}"),
    }
}

#[test]
fn v2_apply_upgrades_per_dimension_and_rejects_invalid_transitions() -> Result {
    let home = tempfile::tempdir()?;
    let (board, goal, process) = setup_v2(
        &home.path().join("board.db"),
        Limits {
            tokens: Some(1000),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 1000,
            }),
        },
    )?;
    let pid = process.as_str();
    let gid = goal.as_str();
    let first = board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement(
            "r1",
            UsageReport::Estimated(10),
            UsageReport::Estimated(UsageCharge {
                currency: "USD".into(),
                minor: 5,
            }),
        ),
    )?;
    let report = applied(first);
    report.validate()?;
    assert_eq!(report.requests, 1);
    assert_eq!(report.estimated_tokens_count, 1);
    assert_eq!(report.estimated_cost_count, 1);
    assert_eq!(report.missing_tokens, 0);
    assert_eq!(report.missing_cost, 0);
    assert_eq!(report.pending, 0);
    assert_eq!(report.tokens, Some(10));
    assert_eq!(report.costs.get("USD"), Some(&5));
    assert_eq!(report.limits.tokens, Some(1000));

    let report = upgraded(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r1", UsageReport::Exact(12), usd(6)),
    )?);
    report.validate()?;
    assert_eq!(report.requests, 1);
    assert_eq!(report.estimated_tokens_count, 0);
    assert_eq!(report.estimated_cost_count, 0);
    assert_eq!(report.tokens, Some(12));
    assert_eq!(report.costs.get("USD"), Some(&6));
    assert_eq!(report.counts().exact_tokens_count(), Some(1));
    assert_eq!(report.counts().exact_cost_count(), Some(1));

    let same = duplicate(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r1", UsageReport::Exact(12), usd(6)),
    )?);
    assert_eq!(same, report);

    for conflicting in [
        v2_settlement("r1", UsageReport::Exact(13), UsageReport::Missing),
        v2_settlement("r1", UsageReport::Missing, usd(7)),
        v2_settlement("r1", UsageReport::Estimated(12), UsageReport::Missing),
        v2_settlement(
            "r1",
            UsageReport::Missing,
            UsageReport::Estimated(UsageCharge {
                currency: "USD".into(),
                minor: 6,
            }),
        ),
        v2_settlement(
            "r1",
            UsageReport::Missing,
            UsageReport::Exact(UsageCharge {
                currency: "EUR".into(),
                minor: 6,
            }),
        ),
    ] {
        assert!(
            matches!(
                board.apply_usage_settlement(pid, gid, &conflicting),
                Err(lockbay_store::BoardError::Conflict(_))
            ),
            "must conflict: {conflicting:?}"
        );
    }
    assert_eq!(board.goal_usage_report(&goal)?, report);
    let missing_keeps = duplicate(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r1", UsageReport::Missing, usd(6)),
    )?);
    assert_eq!(missing_keeps, report);

    let report = applied(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r2", UsageReport::Exact(5), UsageReport::Missing),
    )?);
    report.validate()?;
    assert_eq!(report.requests, 2);
    assert_eq!(report.missing_cost, 1);
    assert_eq!(report.tokens, Some(17));
    assert_eq!(report.costs.get("USD"), Some(&6));
    assert_eq!(report.counts().exact_tokens_count(), Some(2));
    assert_eq!(report.counts().exact_cost_count(), Some(1));

    let report = upgraded(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement(
            "r2",
            UsageReport::Missing,
            UsageReport::Estimated(UsageCharge {
                currency: "USD".into(),
                minor: 3,
            }),
        ),
    )?);
    report.validate()?;
    assert_eq!(report.requests, 2);
    assert_eq!(report.estimated_cost_count, 1);
    assert_eq!(report.missing_cost, 0);
    assert_eq!(report.tokens, Some(17));
    assert_eq!(report.costs.get("USD"), Some(&9));

    let report = upgraded(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r2", UsageReport::Missing, usd(4)),
    )?);
    assert_eq!(report.costs.get("USD"), Some(&10));
    assert_eq!(report.estimated_cost_count, 0);
    assert_eq!(report.counts().exact_cost_count(), Some(2));
    assert_eq!(report.tokens, Some(17));

    for rejected in [
        v2_settlement(
            "r2",
            UsageReport::Missing,
            UsageReport::Estimated(UsageCharge {
                currency: "USD".into(),
                minor: 4,
            }),
        ),
        v2_settlement(
            "r2",
            UsageReport::Missing,
            UsageReport::Exact(UsageCharge {
                currency: "EUR".into(),
                minor: 4,
            }),
        ),
        v2_settlement("r2", UsageReport::Missing, UsageReport::Missing),
        v2_settlement("r2", UsageReport::Exact(-1), UsageReport::Missing),
        v2_settlement("   ", UsageReport::Exact(1), UsageReport::Missing),
    ] {
        assert!(board.apply_usage_settlement(pid, gid, &rejected).is_err());
    }
    assert_eq!(board.goal_usage_report(&goal)?, report);
    Ok(())
}

#[test]
fn v2_pending_admission_and_finalize_missing_flow() -> Result {
    let home = tempfile::tempdir()?;
    let (board, goal, process) = setup_v2(
        &home.path().join("board.db"),
        Limits {
            tokens: Some(5),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 10,
            }),
        },
    )?;
    let pid = process.as_str();
    let gid = goal.as_str();
    let report = applied(board.admit_pending_usage(pid, gid, "r-pending")?);
    report.validate()?;
    assert_eq!(report.requests, 0);
    assert_eq!(report.pending, 1);
    assert_eq!(report.tokens, None);
    assert!(report.pending());
    assert!(matches!(
        board.admit_pending_usage(pid, gid, "r-blocked"),
        Err(lockbay_store::BoardError::Conflict(_))
    ));

    let report = applied(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r-pending", UsageReport::Estimated(3), UsageReport::Missing),
    )?);
    report.validate()?;
    assert_eq!(report.requests, 1);
    assert_eq!(report.pending, 0);
    assert_eq!(report.estimated_tokens_count, 1);
    assert_eq!(report.missing_cost, 1);
    assert_eq!(report.tokens, Some(3));
    assert!(report.pending());
    let report = upgraded(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r-pending", UsageReport::Missing, usd(2)),
    )?);
    report.validate()?;
    assert_eq!(report.requests, 1);
    assert_eq!(report.estimated_tokens_count, 1);
    assert_eq!(report.missing_cost, 0);
    assert_eq!(report.tokens, Some(3));
    assert_eq!(report.costs.get("USD"), Some(&2));
    assert!(!report.pending());

    let report = applied(board.admit_pending_usage(pid, gid, "r-new")?);
    assert_eq!(report.pending, 1);
    let report = applied(board.finalize_missing_usage(pid, gid, "r-new")?);
    report.validate()?;
    assert_eq!(report.requests, 2);
    assert_eq!(report.pending, 0);
    assert_eq!(report.missing_tokens, 1);
    assert_eq!(report.missing_cost, 1);
    assert_eq!(report.estimated_tokens_count, 1);
    assert_eq!(report.counts().exact_tokens_count(), Some(0));
    assert_eq!(report.counts().exact_cost_count(), Some(1));
    let same = duplicate(board.finalize_missing_usage(pid, gid, "r-new")?);
    assert_eq!(same, report);

    let report = applied(board.finalize_missing_usage(pid, gid, "r-ghost")?);
    report.validate()?;
    assert_eq!(report.requests, 3);
    assert_eq!(report.missing_tokens, 2);
    assert_eq!(report.missing_cost, 2);
    assert_eq!(report.tokens, Some(3));
    assert_eq!(report.costs.get("USD"), Some(&2));
    let conn = rusqlite::Connection::open(home.path().join("board.db"))?;
    let ghost: (
        Option<i64>,
        String,
        Option<String>,
        Option<i64>,
        String,
        i64,
    ) = conn.query_row(
        "SELECT tokens,tokens_precision,currency,minor,cost_precision,settled \
         FROM process_meter_requests WHERE request_id='r-ghost';",
        [],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ))
        },
    )?;
    assert_eq!(
        ghost,
        (None, "missing".into(), None, None, "missing".into(), 1)
    );

    let report = applied(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement(
            "r-real",
            UsageReport::Exact(4),
            UsageReport::Estimated(UsageCharge {
                currency: "USD".into(),
                minor: 1,
            }),
        ),
    )?);
    assert_eq!(report.requests, 4);
    assert_eq!(report.tokens, Some(7));
    assert_eq!(report.costs.get("USD"), Some(&3));
    assert!(matches!(
        board.finalize_missing_usage(pid, gid, "r-real"),
        Err(lockbay_store::BoardError::Conflict(_))
    ));
    assert_eq!(board.goal_usage_report(&goal)?, report);
    Ok(())
}

#[test]
fn v2_zero_values_and_i128_accumulation_beyond_safe_integer() -> Result {
    let home = tempfile::tempdir()?;
    let (board, goal, process) = setup_v2(&home.path().join("board.db"), Limits::default())?;
    let pid = process.as_str();
    let gid = goal.as_str();
    let report = applied(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r0", UsageReport::Exact(0), usd(0)),
    )?);
    assert_eq!(report.tokens, Some(0));
    assert_eq!(report.costs.get("USD"), Some(&0));
    assert_eq!(report.missing_tokens, 0);
    assert_eq!(report.missing_cost, 0);

    let big = 9_007_199_254_740_993_i64;
    let report = applied(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r1", UsageReport::Exact(big), usd(big)),
    )?);
    assert_eq!(report.tokens, Some(i128::from(big)));
    assert_eq!(report.costs.get("USD"), Some(&i128::from(big)));

    let report = applied(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement(
            "r2",
            UsageReport::Estimated(i64::MAX),
            UsageReport::Estimated(UsageCharge {
                currency: "USD".into(),
                minor: i64::MAX,
            }),
        ),
    )?);
    assert_eq!(report.estimated_tokens_count, 1);
    assert_eq!(report.estimated_cost_count, 1);

    applied(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement("r3", UsageReport::Exact(i64::MAX), UsageReport::Missing),
    )?);
    let report = applied(board.apply_usage_settlement(
        pid,
        gid,
        &v2_settlement(
            "r4",
            UsageReport::Missing,
            UsageReport::Exact(UsageCharge {
                currency: "JPY".into(),
                minor: 0,
            }),
        ),
    )?);
    report.validate()?;
    let expected_tokens = i128::from(big) + i128::from(i64::MAX) + i128::from(i64::MAX);
    let expected_usd = i128::from(big) + i128::from(i64::MAX);
    assert!(expected_tokens > i128::from(i64::MAX));
    assert!(expected_tokens > 9_007_199_254_740_991_i128);
    assert_eq!(report.tokens, Some(expected_tokens));
    assert_eq!(report.costs.get("USD"), Some(&expected_usd));
    assert_eq!(report.costs.get("JPY"), Some(&0));
    assert_eq!(report.requests, 5);
    assert_eq!(report.estimated_tokens_count, 1);
    assert_eq!(report.estimated_cost_count, 1);
    assert_eq!(report.missing_tokens, 1);
    assert_eq!(report.missing_cost, 1);
    assert_eq!(report.pending, 0);
    let counts = report.counts();
    assert_eq!(counts.exact_tokens_count(), Some(3));
    assert_eq!(counts.exact_cost_count(), Some(3));
    assert_eq!(board.goal_usage_report(&goal)?, report);
    Ok(())
}

#[test]
fn v2_goal_rollup_merges_process_aggregates() -> Result {
    let home = tempfile::tempdir()?;
    let (mut board, goal, root) = setup_v2(
        &home.path().join("board.db"),
        Limits {
            tokens: Some(100),
            cost: None,
        },
    )?;
    let child: ProcessId = "proc-child0001".parse()?;
    board.create_process(&NewProcess {
        process_id: child.clone(),
        goal_id: goal.clone(),
        parent_id: Some(root.clone()),
        kind: ProcessKind::Worker,
        isolation_mode: IsolationMode::Worktree,
        context_mode: ContextMode::Fresh,
        cap_mask: CapMask::for_kind(ProcessKind::Worker),
        depth: 1,
        generation: 1,
        preset_id: "codex".into(),
        model_name: Some("model-b".into()),
        reasoning_effort: None,
        worktree_path: Some(".lockbay/worktrees/child".into()),
    })?;
    applied(board.apply_usage_settlement(
        root.as_str(),
        goal.as_str(),
        &v2_settlement("r-root", UsageReport::Exact(10), usd(3)),
    )?);
    applied(board.apply_usage_settlement(
        child.as_str(),
        goal.as_str(),
        &v2_settlement("r-child", UsageReport::Estimated(20), UsageReport::Missing),
    )?);
    let goal_report = board.goal_usage_report(&goal)?;
    goal_report.validate()?;
    assert_eq!(goal_report.requests, 2);
    assert_eq!(goal_report.estimated_tokens_count, 1);
    assert_eq!(goal_report.missing_cost, 1);
    assert_eq!(goal_report.tokens, Some(30));
    let by_process = board.goal_usage_report_by_process(&goal)?;
    assert_eq!(by_process.len(), 2);
    assert_eq!(
        by_process.get(root.as_str()),
        Some(&board.process_usage_report(&root)?)
    );
    assert_eq!(
        by_process.get(child.as_str()),
        Some(&board.process_usage_report(&child)?)
    );
    let mut merged = UsageAggregate {
        limits: goal_report.limits.clone(),
        ..Default::default()
    };
    for aggregate in by_process.values() {
        merged.merge(aggregate);
    }
    assert_eq!(merged, goal_report);
    assert!(board.goal_usage(&goal)?.tokens.is_some());
    Ok(())
}

#[test]
fn v2_missing_tables_return_errors_on_open_connections() -> Result {
    use lockbay_store::BoardError;
    let home = tempfile::tempdir()?;
    let path = home.path().join("requests.db");
    let (board, goal, process) = setup_v2(
        &path,
        Limits {
            tokens: Some(100),
            cost: None,
        },
    )?;
    applied(board.apply_usage_settlement(
        process.as_str(),
        goal.as_str(),
        &v2_settlement("one", UsageReport::Exact(100), UsageReport::Missing),
    )?);
    assert!(board.goal_usage_report(&goal)?.exhausted());
    rusqlite::Connection::open(&path)?.execute_batch("DROP TABLE process_meter_requests;")?;
    assert!(matches!(
        board.goal_usage_report(&goal),
        Err(BoardError::Store(_))
    ));
    assert!(board.process_usage_report(&process).is_err());
    assert!(board.goal_usage_report_by_process(&goal).is_err());
    assert!(board.goal_usage(&goal).is_err());
    assert!(board.process_usage(&process).is_err());
    assert!(
        board
            .usage_request_snapshot(process.as_str(), goal.as_str(), "one")
            .is_err()
    );
    assert!(
        board
            .apply_usage_settlement(
                process.as_str(),
                goal.as_str(),
                &v2_settlement("two", UsageReport::Exact(1), UsageReport::Missing),
            )
            .is_err()
    );

    let path = home.path().join("limits.db");
    let (board, goal, process) = setup_v2(
        &path,
        Limits {
            tokens: Some(100),
            cost: None,
        },
    )?;
    rusqlite::Connection::open(&path)?.execute_batch("DROP TABLE goal_meter_limits;")?;
    assert!(matches!(
        board.goal_usage_report(&goal),
        Err(BoardError::Store(_))
    ));
    assert!(board.goal_usage(&goal).is_err());
    assert!(
        board
            .apply_usage_settlement(
                process.as_str(),
                goal.as_str(),
                &v2_settlement("one", UsageReport::Exact(1), UsageReport::Missing),
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn checked_settlement_allows_existing_rows_and_blocks_new_requests() -> Result {
    use lockbay_core::GoalState;
    use lockbay_store::BoardError;
    let home = tempfile::tempdir()?;
    let path = home.path().join("checked.db");
    let (mut board, goal, process) = setup_v2(
        &path,
        Limits {
            tokens: Some(100),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 100,
            }),
        },
    )?;
    let pid = process.as_str();
    let gid = goal.as_str();

    let pending = applied(board.admit_pending_usage(pid, gid, "p")?);
    assert_eq!(pending.pending, 1);
    let snapshot = board
        .usage_request_snapshot(pid, gid, "p")?
        .ok_or("pending row must exist")?;
    assert!(!snapshot.settled);
    assert_eq!(snapshot.tokens, UsageReport::Missing);
    assert_eq!(snapshot.cost, UsageReport::Missing);
    assert_eq!(board.usage_request_snapshot(pid, gid, "absent")?, None);

    let fresh = v2_settlement("new", UsageReport::Exact(1), UsageReport::Missing);
    assert!(matches!(
        board.apply_usage_settlement_checked(pid, gid, &fresh),
        Err(BoardError::Conflict(_))
    ));
    assert!(matches!(
        board.apply_usage_settlement_checked(
            pid,
            gid,
            &v2_settlement("dm", UsageReport::Missing, UsageReport::Missing),
        ),
        Err(BoardError::Validation(_))
    ));
    assert!(matches!(
        board.apply_usage_settlement_checked(
            pid,
            gid,
            &v2_settlement("   ", UsageReport::Exact(1), UsageReport::Missing),
        ),
        Err(BoardError::Validation(_))
    ));

    let settled = board.apply_usage_settlement_checked(
        pid,
        gid,
        &v2_settlement("p", UsageReport::Exact(70), usd(5)),
    )?;
    let aggregate = settled.aggregate();
    assert_eq!(aggregate.requests, 1);
    assert_eq!(aggregate.pending, 0);
    assert_eq!(aggregate.tokens, Some(70));
    assert_eq!(aggregate.costs.get("USD"), Some(&5));
    let snapshot = board
        .usage_request_snapshot(pid, gid, "p")?
        .ok_or("settled row must exist")?;
    assert!(snapshot.settled);
    assert_eq!(snapshot.tokens, UsageReport::Exact(70));
    assert_eq!(snapshot.cost, usd(5));

    let q = board.apply_usage_settlement_checked(
        pid,
        gid,
        &v2_settlement("q", UsageReport::Exact(30), UsageReport::Missing),
    )?;
    assert!(q.aggregate().exhausted());
    assert!(matches!(
        board.apply_usage_settlement_checked(
            pid,
            gid,
            &v2_settlement("r", UsageReport::Exact(1), UsageReport::Missing),
        ),
        Err(BoardError::Conflict(_))
    ));
    let replay = board.apply_usage_settlement_checked(
        pid,
        gid,
        &v2_settlement("p", UsageReport::Exact(70), usd(5)),
    )?;
    assert!(replay.is_duplicate());
    let upgraded = board.apply_usage_settlement_checked(
        pid,
        gid,
        &v2_settlement("q", UsageReport::Missing, usd(2)),
    )?;
    assert!(matches!(upgraded, UsageApplyOutcome::Upgraded(_)));
    let snapshot = board
        .usage_request_snapshot(pid, gid, "q")?
        .ok_or("q row must exist")?;
    assert_eq!(snapshot.tokens, UsageReport::Exact(30));
    assert_eq!(snapshot.cost, usd(2));

    let goal2: GoalId = "goal-usage0002".parse()?;
    let proc2: ProcessId = "proc-usage0002".parse()?;
    board.create_goal(&NewGoal {
        goal_id: goal2.clone(),
        workspace_id: "ws-1".into(),
        title: "Usage 2".into(),
        prompt: "p".into(),
        permission_mode: PermissionMode::Auto,
        isolation_mode: IsolationMode::Worktree,
        model_name: None,
        reasoning_effort: None,
        reference_dirs: vec![],
        usage_limits: Limits::default(),
    })?;
    board.create_process(&NewProcess {
        process_id: proc2.clone(),
        goal_id: goal2.clone(),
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
    assert!(matches!(
        board.apply_usage_settlement_checked(
            proc2.as_str(),
            goal2.as_str(),
            &v2_settlement("p", UsageReport::Exact(70), usd(5)),
        ),
        Err(BoardError::Conflict(_))
    ));
    assert!(matches!(
        board.usage_request_snapshot(proc2.as_str(), goal2.as_str(), "p"),
        Err(BoardError::Conflict(_))
    ));
    assert!(matches!(
        board.apply_usage_settlement_checked(
            pid,
            goal2.as_str(),
            &v2_settlement("fresh2", UsageReport::Exact(1), UsageReport::Missing),
        ),
        Err(BoardError::Conflict(_))
    ));

    board.update_goal_state(&goal, GoalState::Cancelled)?;
    assert!(matches!(
        board.apply_usage_settlement_checked(
            pid,
            gid,
            &v2_settlement("after-cancel", UsageReport::Exact(1), UsageReport::Missing),
        ),
        Err(BoardError::Conflict(_))
    ));
    let replay = board.apply_usage_settlement_checked(
        pid,
        gid,
        &v2_settlement("p", UsageReport::Exact(70), usd(5)),
    )?;
    assert!(replay.is_duplicate());
    Ok(())
}
