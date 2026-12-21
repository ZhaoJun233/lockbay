use lockbay_store::{
    Attempt, Blackboard, NewTask, RetryPatch, Step,
    usage::{Charge, Limits},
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
