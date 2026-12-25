use super::{Fixture, Test, live::Session, reconcile::restarted};
use crate::{
    ArtifactError,
    kernel::{
        GoalMessageRequest, ResumeGoalRequest,
        budget_tracker::finish_child_pipeline,
        child_preauth::ensure_budget_allows_child,
        exec_events::{consume_driver_events, consume_stdout_chunk, finish_pipeline},
        handoff::perform_handoff,
        monitor_io::LineControl,
    },
};
use lockbay_core::{
    DriverEvent, EndReason, GoalState, PermissionMode, ProcessKind, ProcessState, UsageCharge,
    UsageReport::{Estimated, Exact, Missing},
    UsageSettlement,
};
use lockbay_store::{
    Blackboard, BoardError,
    usage::{Charge, Limits},
};
use std::sync::atomic::Ordering;

fn limited() -> Test<Fixture> {
    Fixture::new(
        PermissionMode::Ask,
        Limits {
            tokens: Some(10),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 5,
            }),
        },
    )
}

fn assert_frozen(f: &Fixture, reason: &str, spawned: usize) -> Test {
    let board = Blackboard::read_snapshot(&f.db)?;
    let goal = board.get_goal(&f.goal)?.ok_or("missing goal")?;
    assert_eq!((goal.state, goal.generation), (GoalState::Failed, 1));
    let meta = board
        .get_agent_session_meta(&f.goal)?
        .ok_or("missing failure metadata")?;
    assert_eq!(meta.failure_reason.as_deref(), Some(reason));
    assert!(!meta.resumable);
    assert_eq!(
        board.get_process(&f.root)?.ok_or("root")?.state,
        ProcessState::Reaped
    );
    assert!(board.list_goal_handoffs(&f.goal)?.is_empty());
    assert!(f.kernel.live_exec_keys()?.is_empty());
    assert!(f.kernel.live_process_ids()?.is_empty());
    assert!(perform_handoff(&f.kernel.inner, &f.goal, &f.root, "unexpected_exit")?.is_none());
    let resume = f.kernel.resume_goal(
        &f.repo,
        Default::default(),
        &f.goal,
        ResumeGoalRequest::default(),
    );
    assert!(
        matches!(resume, Err(ArtifactError::Conflict(ref s)) if s.contains("not resumable")),
        "{resume:?}"
    );
    assert_eq!(f.runner.spawned_count(), spawned);
    assert_eq!(f.runner.terminated_count(), spawned);
    assert_eq!(f.runner.active_count(), 0);
    Ok(())
}

// MockDriver deliberately emits a zero reading. Inject the two measurements at its private event boundary.
fn fragmented_usage(
    f: &Fixture,
    session: &mut Session,
    reading: UsageSettlement,
) -> Test<LineControl> {
    let pipe = &mut session.pipeline;
    assert!(pipe.feed_stdout("{\"us")?.is_empty());
    assert_eq!(session.driver.push_calls.load(Ordering::SeqCst), 0);
    let mut events = pipe.feed_stdout("age\":true}\n")?;
    let [DriverEvent::Usage(usage), DriverEvent::SafeDisplay { .. }] = events.as_mut_slice() else {
        return Err(format!("unexpected mock events {events:?}").into());
    };
    usage.settlement = reading;
    Ok(consume_driver_events(
        &f.kernel.inner,
        &session.ctx,
        pipe,
        events,
        false,
    ))
}

#[test]
fn estimated_tokens_or_cost_at_limit_stop_the_live_tree_on_that_frame() -> Test {
    for (tokens, cost) in [(10, 4), (9, 5)] {
        let f = limited()?;
        let mut root = f.start_root()?;
        let (child, _) = f.start_child("proc-probe", ProcessKind::Probe)?;
        let mut notices = f.kernel.subscribe_workspace_wakeups();
        ensure_budget_allows_child(&root.claims, &f.repo)?;
        let reading = UsageSettlement {
            request_id: "limit".into(),
            tokens: Estimated(tokens),
            cost: Estimated(UsageCharge::new("USD", cost)?),
        };
        let control = fragmented_usage(&f, &mut root, reading)?;
        assert!(matches!(control, LineControl::Stop));
        assert!(root.pipeline.saw_usage());
        assert_eq!(root.driver.finish_calls.load(Ordering::SeqCst), 0);
        assert_eq!(notices.try_recv()?.workspace_id, f.ws);
        let report = f.board()?.goal_usage_report(&f.goal)?;
        assert_eq!(
            (report.estimated_tokens_count, report.estimated_cost_count),
            (1, 1)
        );
        assert_eq!(report.tokens, Some(i128::from(tokens)));
        assert_eq!(report.costs["USD"], i128::from(cost));
        assert!(report.exhausted() && !report.pending());
        assert!(!f.kernel.tokens().is_active(&root.claims));
        assert!(!f.kernel.tokens().is_active(&child.claims));
        assert!(matches!(
            ensure_budget_allows_child(&root.claims, &f.repo),
            Err(ArtifactError::Conflict(_))
        ));
        assert!(matches!(
            f.board()?
                .admit_pending_usage(f.root.as_str(), f.goal.as_str(), "next"),
            Err(BoardError::Conflict(_))
        ));
        assert_frozen(&f, "budget_exhausted", 2)?;
    }
    Ok(())
}

fn unmetered_exit(f: &Fixture) -> Test<Session> {
    let mut root = f.start_root()?;
    let inner = &f.kernel.inner;
    let missing_id = root.pipeline.missing_turn_request_id();
    let mut transcript = f.kernel.subscribe_transcript(&f.goal);
    assert!(matches!(
        consume_stdout_chunk(inner, &root.ctx, &mut root.pipeline, "unmetered tail")?,
        LineControl::Continue
    ));
    assert_eq!(f.board()?.goal_usage_report(&f.goal)?.requests, 0);
    for _ in 0..2 {
        assert!(matches!(
            finish_pipeline(inner, &root.ctx, &mut root.pipeline, EndReason::Eof)?,
            LineControl::Continue
        ));
    }
    assert_eq!(transcript.try_recv()?.payload["text"], "unmetered tail");
    assert_eq!(root.driver.finish_calls.load(Ordering::SeqCst), 1);
    let board = Blackboard::read_snapshot(&f.db)?;
    let row = board
        .usage_request_snapshot(f.root.as_str(), f.goal.as_str(), &missing_id)?
        .ok_or("no missing reading")?;
    assert!(row.settled && row.tokens.is_missing() && row.cost.is_missing());
    let report = board.goal_usage_report(&f.goal)?;
    assert_eq!(
        (report.requests, report.missing_tokens, report.missing_cost),
        (1, 1, 1)
    );
    assert!(report.pending() && !report.exhausted());
    Ok(root)
}

#[test]
fn restart_refuses_resumable_goal_with_durable_missing_reading() -> Test {
    let f = limited()?;
    unmetered_exit(&f)?;
    f.kernel.close_workspace(&f.ws);
    let next = restarted(&f)?;
    next.reconcile_workspace_once(&f.ws, 2, &f.repo)?;
    let meta = f
        .board()?
        .get_agent_session_meta(&f.goal)?
        .ok_or("restart metadata")?;
    assert!(meta.resumable);
    let resume = next.resume_goal(&f.repo, Default::default(), &f.goal, Default::default());
    assert!(
        matches!(resume, Err(ArtifactError::Conflict(ref s)) if s.contains("budget_unsettled")),
        "{resume:?}"
    );
    assert_eq!(f.runner.spawned_count(), 1);
    Ok(())
}

#[test]
fn exit_without_usage_finalizes_once_and_blocks_turn_handoff_and_resume() -> Test {
    let f = limited()?;
    let root = unmetered_exit(&f)?;
    let inner = &f.kernel.inner;
    let message = f.kernel.send_goal_message(
        &f.repo,
        &f.goal,
        GoalMessageRequest {
            content: "next".into(),
        },
    );
    assert!(matches!(message, Err(ArtifactError::Conflict(s)) if s.contains("settlement pending")));
    assert!(matches!(
        ensure_budget_allows_child(&root.claims, &f.repo),
        Err(ArtifactError::Conflict(_))
    ));
    assert!(perform_handoff(inner, &f.goal, &f.root, "unexpected_exit")?.is_none());
    assert_frozen(&f, "budget_exhausted", 1)
}

#[test]
fn child_meter_write_abort_freezes_goal_and_revokes_root_before_return() -> Test {
    let f = limited()?;
    let root = f.start_root()?;
    let (mut child, meta) = f.start_child("proc-probe", ProcessKind::Probe)?;
    assert_eq!(f.runner.active_count(), 2);
    rusqlite::Connection::open(&f.db)?.execute_batch(
        "CREATE TRIGGER reject_child BEFORE INSERT ON process_meter_requests
         WHEN NEW.process_id='proc-probe' BEGIN SELECT RAISE(ABORT, 'child meter fault'); END;",
    )?;
    let control = fragmented_usage(
        &f,
        &mut child,
        UsageSettlement {
            request_id: "failed".into(),
            tokens: Exact(4),
            cost: Missing,
        },
    )?;
    assert!(matches!(control, LineControl::Stop));
    assert!(!finish_child_pipeline(
        &f.kernel.inner,
        &meta,
        &child.ctx,
        &mut child.pipeline,
        EndReason::Terminated
    ));
    assert!(meta.cancel.load(Ordering::Acquire));
    assert!(!f.kernel.tokens().is_active(&root.claims));
    assert!(!f.kernel.tokens().is_active(&child.claims));
    let board = f.board()?;
    let row = board.get_process(&meta.proc_id)?.ok_or("child")?;
    assert_eq!(row.state, ProcessState::Reaped);
    assert!(
        row.exit_summary
            .as_deref()
            .is_some_and(|s| s.contains("usage_metering_failed"))
    );
    assert_eq!(board.goal_usage_report(&f.goal)?.requests, 0);
    assert_frozen(&f, "usage_metering_failed", 2)
}
