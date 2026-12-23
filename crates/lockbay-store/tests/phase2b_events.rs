use lockbay_core::{
    CapMask, ContextMode, GoalId, IsolationMode, MAX_WORKSPACE_EVENT_PAYLOAD_BYTES,
    NewWorkspaceEvent, PermissionMode, ProcessId, ProcessKind, ProcessState, ResyncReason,
    ReviewVerdict, ReviewVerdictStatus, WorkspaceEventKind, WorkspaceEventRecord,
};
use lockbay_store::{
    Blackboard, BoardError, EventPrunePolicy, NewGoal, NewProcess, NewProcessAsk,
    NewProcessVerdict, ProcessStatePatch, WorkspaceAgentOsSnapshotData, WorkspaceEventPage,
    usage::Limits,
};
use rusqlite::Connection;
use std::{
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::Duration,
};

type Test = Result<(), Box<dyn std::error::Error>>;

fn open_db(path: &Path) -> Result<Blackboard, Box<dyn std::error::Error>> {
    Ok(Blackboard::new(path)?)
}

fn event(ws: &str, kind: WorkspaceEventKind, payload: &str, ts: i64) -> NewWorkspaceEvent {
    NewWorkspaceEvent {
        workspace_id: ws.into(),
        kind,
        payload_version: 1,
        payload_json: payload.into(),
        created_at_ms: ts,
    }
}

fn new_goal(goal_id: &str, ws: &str) -> Result<NewGoal, Box<dyn std::error::Error>> {
    Ok(NewGoal {
        goal_id: goal_id.parse::<GoalId>()?,
        workspace_id: ws.into(),
        title: "title".into(),
        prompt: "prompt".into(),
        permission_mode: PermissionMode::Auto,
        isolation_mode: IsolationMode::SharedReadWrite,
        model_name: None,
        reasoning_effort: None,
        reference_dirs: vec![],
        usage_limits: Limits::default(),
    })
}

fn root_process(proc_id: &str, goal_id: &str) -> Result<NewProcess, Box<dyn std::error::Error>> {
    Ok(NewProcess {
        process_id: proc_id.parse::<ProcessId>()?,
        goal_id: goal_id.parse::<GoalId>()?,
        parent_id: None,
        kind: ProcessKind::Root,
        isolation_mode: IsolationMode::SharedReadWrite,
        context_mode: ContextMode::Persistent,
        cap_mask: CapMask::for_kind(ProcessKind::Root),
        depth: 0,
        generation: 1,
        preset_id: "claude".into(),
        model_name: None,
        reasoning_effort: None,
        worktree_path: None,
    })
}

fn head(
    board: &Blackboard,
    ws: &str,
) -> Result<lockbay_core::WorkspaceEventHead, Box<dyn std::error::Error>> {
    Ok(board.ensure_workspace_event_head(ws)?)
}

fn collect_seq(records: &[WorkspaceEventRecord]) -> Vec<i64> {
    records.iter().map(|r| r.seq).collect()
}

#[test]
fn two_workspaces_advance_independent_sequences_and_epochs() -> Test {
    let dir = tempfile::tempdir()?;
    let mut board = open_db(&dir.path().join("board.db"))?;
    for i in 1..=3 {
        let rec = board.append_workspace_event(&event(
            "ws-a",
            WorkspaceEventKind::GoalUpdated,
            &format!("{{\"i\":{i}}}"),
            100,
        ))?;
        assert_eq!(rec.seq, i);
    }
    for i in 1..=2 {
        let rec = board.append_workspace_event(&event(
            "ws-b",
            WorkspaceEventKind::ProcessUpdated,
            &format!("{{\"i\":{i}}}"),
            100,
        ))?;
        assert_eq!(rec.seq, i);
    }
    let a1 = head(&board, "ws-a")?;
    let b1 = head(&board, "ws-b")?;
    assert_eq!((a1.high_seq, a1.pruned_through), (3, 0));
    assert_eq!((b1.high_seq, b1.pruned_through), (2, 0));
    assert_ne!(a1.epoch, b1.epoch);
    assert_eq!(a1.epoch.len(), 36);
    assert_eq!(a1.epoch.as_bytes()[14], b'4');
    assert!(matches!(a1.epoch.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
    let c1 = head(&board, "ws-c")?;
    assert_eq!((c1.high_seq, c1.pruned_through), (0, 0));
    assert_eq!(head(&board, "ws-c")?.epoch, c1.epoch);
    Ok(())
}

#[test]
fn append_validates_input_and_payload_cap() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("board.db");
    let mut board = open_db(&path)?;
    assert!(
        board
            .append_workspace_event(&event("", WorkspaceEventKind::GoalUpdated, "{}", 1))
            .is_err()
    );
    let mut bad = event("ws-a", WorkspaceEventKind::GoalUpdated, "{}", 1);
    bad.payload_version = 0;
    assert!(board.append_workspace_event(&bad).is_err());
    let mut bad = event("ws-a", WorkspaceEventKind::GoalUpdated, "{}", 1);
    bad.created_at_ms = -1;
    assert!(board.append_workspace_event(&bad).is_err());
    assert!(
        board
            .append_workspace_event(&event(
                "ws-a",
                WorkspaceEventKind::GoalUpdated,
                "not-json",
                1
            ))
            .is_err()
    );
    let oversized = format!("\"{}\"", "a".repeat(MAX_WORKSPACE_EVENT_PAYLOAD_BYTES));
    assert_eq!(oversized.len(), MAX_WORKSPACE_EVENT_PAYLOAD_BYTES + 2);
    assert!(
        board
            .append_workspace_event(&event(
                "ws-a",
                WorkspaceEventKind::GoalUpdated,
                &oversized,
                1
            ))
            .is_err()
    );
    let admin = Connection::open(&path)?;
    let events: i64 = admin.query_row(
        "SELECT COUNT(*) FROM workspace_events WHERE workspace_id='ws-a';",
        [],
        |r| r.get(0),
    )?;
    let heads: i64 = admin.query_row(
        "SELECT COUNT(*) FROM workspace_event_heads WHERE workspace_id='ws-a';",
        [],
        |r| r.get(0),
    )?;
    assert_eq!((events, heads), (0, 0));
    let exact = format!("\"{}\"", "a".repeat(MAX_WORKSPACE_EVENT_PAYLOAD_BYTES - 2));
    assert_eq!(exact.len(), MAX_WORKSPACE_EVENT_PAYLOAD_BYTES);
    let rec =
        board.append_workspace_event(&event("ws-a", WorkspaceEventKind::GoalUpdated, &exact, 1))?;
    assert_eq!(rec.seq, 1);
    Ok(())
}

#[test]
fn same_tx_state_and_event_commit_together_and_rollback_has_no_gap() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("board.db");
    let mut board = open_db(&path)?;
    let goal = new_goal("goal-tx01", "ws-1")?;
    let (created_goal, records) = board.create_goal_with_events(
        &goal,
        &[event(
            "ws-1",
            WorkspaceEventKind::GoalUpdated,
            "{\"state\":\"ACTIVE\"}",
            10,
        )],
    )?;
    assert_eq!(records[0].seq, 1);
    assert_eq!(created_goal.workspace_id, "ws-1");

    let proc = root_process("proc-tx01", "goal-tx01")?;
    let (_, records) = board.create_process_with_events(
        &proc,
        &[event(
            "ws-1",
            WorkspaceEventKind::ProcessUpdated,
            "{\"state\":\"STARTING\"}",
            11,
        )],
    )?;
    assert_eq!(collect_seq(&records), vec![2]);
    let (_, records) = board.update_process_state_with_events(
        &"proc-tx01".parse()?,
        &ProcessStatePatch {
            next_state: ProcessState::Running,
            worktree_path: None,
            snapshot_commit: None,
            exit_summary: None,
        },
        &[event(
            "ws-1",
            WorkspaceEventKind::ProcessUpdated,
            "{\"state\":\"RUNNING\"}",
            12,
        )],
    )?;
    assert_eq!(collect_seq(&records), vec![3]);
    let (_, records) = board.update_goal_state_with_events(
        &"goal-tx01".parse()?,
        lockbay_core::GoalState::Reviewing,
        &[event(
            "ws-1",
            WorkspaceEventKind::GoalUpdated,
            "{\"state\":\"REVIEWING\"}",
            13,
        )],
    )?;
    assert_eq!(collect_seq(&records), vec![4]);

    // 第二条事件非法 -> 整个事务回滚：Goal 不落库、high_seq 不前进、无跳号。
    let rollback = board.create_goal_with_events(
        &new_goal("goal-tx02", "ws-1")?,
        &[
            event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", 14),
            event("ws-1", WorkspaceEventKind::GoalUpdated, "bad-json", 15),
        ],
    );
    assert!(matches!(rollback, Err(BoardError::Validation(_))));
    assert!(board.get_goal(&"goal-tx02".parse()?)?.is_none());
    assert_eq!(head(&board, "ws-1")?.high_seq, 4);

    // 状态转换冲突同样回滚事件。
    let conflict = board.update_goal_state_with_events(
        &"goal-tx01".parse()?,
        lockbay_core::GoalState::Reviewing,
        &[event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", 16)],
    );
    assert!(matches!(conflict, Err(BoardError::Conflict(_))));
    assert_eq!(head(&board, "ws-1")?.high_seq, 4);

    // 跨 workspace 事件注入被拒绝并回滚状态写入。
    let mismatch = board.create_process_with_events(
        &root_process("proc-tx02", "goal-tx01")?,
        &[event("ws-2", WorkspaceEventKind::ProcessUpdated, "{}", 17)],
    );
    assert!(matches!(mismatch, Err(BoardError::Validation(_))));
    assert!(board.get_process(&"proc-tx02".parse()?)?.is_none());

    let rec =
        board.append_workspace_event(&event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", 18))?;
    assert_eq!(rec.seq, 5);
    Ok(())
}

#[test]
fn commit_with_events_is_atomic_for_custom_work() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("board.db");
    let mut board = open_db(&path)?;
    let (goal, _) = board.create_goal_with_events(
        &new_goal("goal-cm01", "ws-1")?,
        &[event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", 1)],
    )?;
    let goal_id = goal.goal_id.as_str().to_owned();
    let (touched, records) = board.commit_with_events(
        &[event(
            "ws-1",
            WorkspaceEventKind::GoalUpdated,
            "{\"n\":2}",
            2,
        )],
        |tx| {
            let n = tx
                .execute(
                    "UPDATE goals SET title = 'updated' WHERE goal_id = ?1;",
                    [&goal_id],
                )
                .map_err(|err| BoardError::Store(lockbay_store::StoreError::Sql(err)))?;
            Ok(n)
        },
    )?;
    assert_eq!(touched, 1);
    assert_eq!(collect_seq(&records), vec![2]);
    assert_eq!(
        board.get_goal(&"goal-cm01".parse()?)?.map(|g| g.title),
        Some("updated".into())
    );

    let failed = board.commit_with_events(
        &[event(
            "ws-1",
            WorkspaceEventKind::GoalUpdated,
            "{\"n\":3}",
            3,
        )],
        |tx| {
            tx.execute(
                "UPDATE goals SET title = 'never' WHERE goal_id = ?1;",
                [&goal_id],
            )
            .map_err(|err| BoardError::Store(lockbay_store::StoreError::Sql(err)))?;
            Err::<(), _>(BoardError::Conflict("abort".into()))
        },
    );
    assert!(matches!(failed, Err(BoardError::Conflict(_))));
    assert_eq!(
        board.get_goal(&"goal-cm01".parse()?)?.map(|g| g.title),
        Some("updated".into())
    );
    assert_eq!(head(&board, "ws-1")?.high_seq, 2);
    Ok(())
}

#[test]
fn compound_methods_cover_asks_verdicts_reap_and_permission() -> Test {
    let dir = tempfile::tempdir()?;
    let mut board = open_db(&dir.path().join("board.db"))?;
    let gid: GoalId = "goal-cp01".parse()?;
    let root: ProcessId = "proc-cp01".parse()?;
    board.create_goal_with_events(
        &new_goal("goal-cp01", "ws-1")?,
        &[event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", 1)],
    )?;
    board.create_process_with_events(
        &root_process("proc-cp01", "goal-cp01")?,
        &[event("ws-1", WorkspaceEventKind::ProcessUpdated, "{}", 2)],
    )?;
    let (goal, _) = board.update_goal_permission_with_events(
        &gid,
        PermissionMode::Ask,
        &[event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", 3)],
    )?;
    assert_eq!(goal.permission_mode, PermissionMode::Ask);
    let (goal, _) = board.update_goal_permission_config_with_events(
        &gid,
        PermissionMode::Auto,
        Some("high"),
        &[event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", 4)],
    )?;
    assert_eq!(goal.reasoning_effort.as_deref(), Some("high"));

    let (ask, recs) = board.create_ask_with_events(
        &NewProcessAsk {
            ask_id: "ask-cp01".into(),
            goal_id: gid.clone(),
            from_process_id: root.clone(),
            to_process_id: None,
            question: "q?".into(),
        },
        &[event(
            "ws-1",
            WorkspaceEventKind::ProcessAskRequired,
            "{}",
            5,
        )],
    )?;
    assert_eq!(recs[0].seq, 5);
    assert_eq!(ask.status, lockbay_store::AskStatus::Open);
    let (_, recs) = board.escalate_ask_with_events(
        "ask-cp01",
        &[event(
            "ws-1",
            WorkspaceEventKind::ProcessAskRequired,
            "{}",
            6,
        )],
    )?;
    assert_eq!(recs[0].seq, 6);
    let (ask, recs) = board.reply_ask_with_events(
        "ask-cp01",
        "answer",
        &[event(
            "ws-1",
            WorkspaceEventKind::ProcessAskRequired,
            "{}",
            7,
        )],
    )?;
    assert_eq!(ask.status, lockbay_store::AskStatus::Answered);
    assert_eq!(recs[0].seq, 7);

    let ask_id = uuid_like_id("ask");
    board.create_ask_with_events(
        &NewProcessAsk {
            ask_id: ask_id.clone(),
            goal_id: gid.clone(),
            from_process_id: root.clone(),
            to_process_id: None,
            question: "q2?".into(),
        },
        &[event(
            "ws-1",
            WorkspaceEventKind::ProcessAskRequired,
            "{}",
            8,
        )],
    )?;
    let (cancelled, recs) = board.cancel_open_asks_with_events(
        &root,
        &[event(
            "ws-1",
            WorkspaceEventKind::ProcessAskRequired,
            "{}",
            9,
        )],
    )?;
    assert_eq!(cancelled, 1);
    assert_eq!(recs[0].seq, 9);

    let reviewer: ProcessId = "proc-cp02".parse()?;
    let mut rev = root_process("proc-cp02", "goal-cp01")?;
    rev.parent_id = Some(root.clone());
    rev.kind = ProcessKind::Reviewer;
    rev.isolation_mode = IsolationMode::SharedReadOnly;
    rev.context_mode = ContextMode::Fresh;
    rev.cap_mask = CapMask::for_kind(ProcessKind::Reviewer);
    rev.depth = 1;
    board.create_process_with_events(
        &rev,
        &[event("ws-1", WorkspaceEventKind::ProcessUpdated, "{}", 10)],
    )?;
    board.update_process_state_with_events(
        &reviewer,
        &ProcessStatePatch {
            next_state: ProcessState::Running,
            worktree_path: None,
            snapshot_commit: None,
            exit_summary: None,
        },
        &[event("ws-1", WorkspaceEventKind::ProcessUpdated, "{}", 11)],
    )?;
    let (verdict, recs) = board.record_verdict_with_events(
        &NewProcessVerdict {
            verdict_id: "vrd-cp01".into(),
            goal_id: gid.clone(),
            reviewer_process_id: reviewer.clone(),
            target_process_id: Some(root.clone()),
            verdict: ReviewVerdict {
                status: ReviewVerdictStatus::Pass,
                summary: "ok".into(),
                findings: vec![],
            },
            snapshot_commit: None,
        },
        &[event("ws-1", WorkspaceEventKind::ReviewCompleted, "{}", 12)],
    )?;
    assert_eq!(verdict.verdict.status, ReviewVerdictStatus::Pass);
    assert_eq!(recs[0].seq, 12);

    board.update_process_state_with_events(
        &reviewer,
        &ProcessStatePatch {
            next_state: ProcessState::Completed,
            worktree_path: None,
            snapshot_commit: None,
            exit_summary: Some("done".into()),
        },
        &[event("ws-1", WorkspaceEventKind::ProcessUpdated, "{}", 13)],
    )?;
    let (reaped, recs) = board.reap_process_with_events(
        &reviewer,
        Some("done"),
        &[event("ws-1", WorkspaceEventKind::ProcessReaped, "{}", 14)],
    )?;
    assert_eq!(reaped.state, ProcessState::Reaped);
    assert_eq!(recs[0].seq, 14);
    let again = board.reap_process_with_events(&reviewer, None, &[]);
    assert!(matches!(again, Err(BoardError::Conflict(_))));
    assert_eq!(head(&board, "ws-1")?.high_seq, 14);
    Ok(())
}

fn uuid_like_id(prefix: &str) -> String {
    format!("{prefix}-second")
}

#[test]
fn prune_respects_batch_limit_and_partial_bounds() -> Test {
    let dir = tempfile::tempdir()?;
    let mut board = open_db(&dir.path().join("board.db"))?;
    for i in 1..=1200 {
        board.append_workspace_event(&event(
            "ws-full",
            WorkspaceEventKind::GoalUpdated,
            "{\"x\":1}",
            1_000,
        ))?;
        let _ = i;
    }
    let defaults = EventPrunePolicy::default();
    assert_eq!(defaults.max_age_ms, 7 * 86_400_000);
    assert_eq!(defaults.max_rows, 50_000);
    assert_eq!(defaults.max_bytes, 64 * 1024 * 1024);
    assert_eq!(defaults.batch_limit, 500);
    assert_eq!(
        EventPrunePolicy {
            batch_limit: 0,
            ..defaults.clone()
        }
        .clamped_batch_limit(),
        1
    );
    let policy = EventPrunePolicy {
        max_rows: 0,
        max_age_ms: 1_000_000,
        batch_limit: 9_999,
        ..EventPrunePolicy::default()
    };
    assert_eq!(policy.clamped_batch_limit(), 500);
    let report = board.prune_workspace_events("ws-full", &policy, 1_000)?;
    assert_eq!(report.batches, 3);
    assert_eq!(report.pruned_rows, 1200);
    assert_eq!(report.pruned_bytes, 1200 * "{\"x\":1}".len());
    assert_eq!(report.remaining_rows, 0);
    assert_eq!(report.remaining_bytes, 0);
    assert_eq!(report.oldest_created_at_ms, None);
    assert_eq!(report.pruned_through, 1200);
    assert_eq!(report.high_seq, 1200);
    let again = board.prune_workspace_events("ws-full", &policy, 1_000)?;
    assert_eq!((again.batches, again.pruned_rows), (0, 0));
    let next = board.append_workspace_event(&event(
        "ws-full",
        WorkspaceEventKind::GoalUpdated,
        "{\"x\":2}",
        1_000,
    ))?;
    assert_eq!(next.seq, 1201);

    for _ in 1..=10 {
        board.append_workspace_event(&event(
            "ws-part",
            WorkspaceEventKind::ProcessUpdated,
            "{\"p\":123}",
            5_000,
        ))?;
    }
    let partial = EventPrunePolicy {
        max_rows: 4,
        max_age_ms: 1_000_000,
        ..EventPrunePolicy::default()
    };
    let report = board.prune_workspace_events("ws-part", &partial, 5_000)?;
    assert_eq!(report.batches, 1);
    assert_eq!(report.pruned_rows, 6);
    assert_eq!(report.remaining_rows, 4);
    assert_eq!(report.oldest_created_at_ms, Some(5_000));
    assert_eq!(report.pruned_through, 6);
    assert_eq!(report.high_seq, 10);
    let page = board.read_workspace_events_page(
        "ws-part",
        Some(&head(&board, "ws-part")?.epoch),
        Some(6),
        10,
    )?;
    match page {
        WorkspaceEventPage::Events {
            events, has_more, ..
        } => {
            assert_eq!(collect_seq(&events), vec![7, 8, 9, 10]);
            assert!(!has_more);
        }
        other => return Err(format!("unexpected page: {other:?}").into()),
    }
    Ok(())
}

#[test]
fn prune_max_bytes_keeps_newest_suffix_without_holes() -> Test {
    let dir = tempfile::tempdir()?;
    let mut board = open_db(&dir.path().join("board.db"))?;
    let payload = "{\"data\":\"0123456789abcdef\"}";
    for _ in 1..=5 {
        board.append_workspace_event(&event(
            "ws-bytes",
            WorkspaceEventKind::GoalUpdated,
            payload,
            1_000,
        ))?;
    }
    let policy = EventPrunePolicy {
        max_rows: 100,
        max_bytes: payload.len() * 2,
        max_age_ms: 1_000_000,
        ..EventPrunePolicy::default()
    };
    let report = board.prune_workspace_events("ws-bytes", &policy, 1_000)?;
    assert_eq!(report.pruned_rows, 3);
    assert_eq!(report.pruned_bytes, payload.len() * 3);
    assert_eq!(report.remaining_rows, 2);
    assert_eq!(report.remaining_bytes, payload.len() * 2);
    assert_eq!(report.pruned_through, 3);
    Ok(())
}

#[test]
fn prune_age_and_clock_rollback_never_create_holes() -> Test {
    let dir = tempfile::tempdir()?;
    let mut board = open_db(&dir.path().join("board.db"))?;
    for ts in [100_i64, 50, 300] {
        board.append_workspace_event(&event(
            "ws-all-old",
            WorkspaceEventKind::GoalUpdated,
            "{}",
            ts,
        ))?;
    }
    let old = EventPrunePolicy {
        max_age_ms: 200,
        ..EventPrunePolicy::default()
    };
    let report = board.prune_workspace_events("ws-all-old", &old, 1_000)?;
    assert_eq!(report.pruned_through, 3);
    assert_eq!(report.high_seq, 3);
    assert_eq!(report.remaining_rows, 0);

    for ts in [1_000_i64, 1_000, 1_000] {
        board.append_workspace_event(&event(
            "ws-rollback",
            WorkspaceEventKind::GoalUpdated,
            "{}",
            ts,
        ))?;
    }
    let rollback = EventPrunePolicy {
        max_age_ms: 0,
        max_rows: 100,
        ..EventPrunePolicy::default()
    };
    let report = board.prune_workspace_events("ws-rollback", &rollback, 500)?;
    assert_eq!((report.batches, report.pruned_rows), (0, 0));
    assert_eq!(report.pruned_through, 0);
    assert_eq!(report.remaining_rows, 3);

    for ts in [100_i64, 900, 1_000] {
        board.append_workspace_event(&event(
            "ws-mixed",
            WorkspaceEventKind::GoalUpdated,
            "{}",
            ts,
        ))?;
    }
    let report = board.prune_workspace_events("ws-mixed", &old, 1_000)?;
    assert_eq!(report.pruned_through, 1);
    assert_eq!(report.remaining_rows, 2);
    assert_eq!(report.oldest_created_at_ms, Some(900));
    let appended = board.append_workspace_event(&event(
        "ws-mixed",
        WorkspaceEventKind::GoalUpdated,
        "{}",
        1_001,
    ))?;
    assert_eq!(appended.seq, 4);
    let page = board.read_workspace_events_page(
        "ws-mixed",
        Some(&head(&board, "ws-mixed")?.epoch),
        Some(1),
        10,
    )?;
    match page {
        WorkspaceEventPage::Events {
            events, has_more, ..
        } => {
            assert_eq!(collect_seq(&events), vec![2, 3, 4]);
            assert!(!has_more);
        }
        other => return Err(format!("unexpected page: {other:?}").into()),
    }
    Ok(())
}

#[test]
fn prune_advances_pruned_through_even_when_rows_already_missing() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("board.db");
    let mut board = open_db(&path)?;
    for _ in 1..=3 {
        board.append_workspace_event(&event(
            "ws-empty",
            WorkspaceEventKind::GoalUpdated,
            "{}",
            10,
        ))?;
    }
    let admin = Connection::open(&path)?;
    admin.execute(
        "DELETE FROM workspace_events WHERE workspace_id='ws-empty';",
        [],
    )?;
    let report = board.prune_workspace_events(
        "ws-empty",
        &EventPrunePolicy {
            max_rows: 0,
            ..EventPrunePolicy::default()
        },
        10,
    )?;
    assert_eq!(report.batches, 0);
    assert_eq!(report.pruned_rows, 0);
    assert_eq!(report.pruned_through, 3);
    assert_eq!(report.high_seq, 3);
    assert_eq!(report.remaining_rows, 0);
    Ok(())
}

#[test]
fn paged_replay_covers_cursor_epoch_prune_ahead_and_gap_boundaries() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("board.db");
    let mut board = open_db(&path)?;
    for _ in 1..=5 {
        board.append_workspace_event(&event("ws-a", WorkspaceEventKind::GoalUpdated, "{}", 10))?;
    }
    let epoch = head(&board, "ws-a")?.epoch.clone();
    let expect_reason = |page: WorkspaceEventPage, want: ResyncReason| -> Test {
        match page {
            WorkspaceEventPage::ResyncRequired { reason, .. } if reason == want => Ok(()),
            other => Err(format!("expected {want:?}, got {other:?}").into()),
        }
    };
    expect_reason(
        board.read_workspace_events_page("ws-a", None, Some(0), 10)?,
        ResyncReason::MissingCursor,
    )?;
    expect_reason(
        board.read_workspace_events_page("ws-a", Some(&epoch), None, 10)?,
        ResyncReason::MissingCursor,
    )?;
    expect_reason(
        board.read_workspace_events_page("ws-a", Some("wrong-epoch"), Some(0), 10)?,
        ResyncReason::EpochMismatch,
    )?;
    expect_reason(
        board.read_workspace_events_page("ws-a", Some(&epoch), Some(6), 10)?,
        ResyncReason::AheadOfHead,
    )?;
    expect_reason(
        board.read_workspace_events_page("ws-a", Some(&epoch), Some(-1), 10)?,
        ResyncReason::Pruned,
    )?;

    let first = board.read_workspace_events_page("ws-a", Some(&epoch), Some(0), 2)?;
    match first {
        WorkspaceEventPage::Events {
            events,
            has_more,
            head,
        } => {
            assert_eq!(collect_seq(&events), vec![1, 2]);
            assert!(has_more);
            assert_eq!(head.high_seq, 5);
            assert_eq!(head.watermark_decimal(), "5");
        }
        other => return Err(format!("unexpected page: {other:?}").into()),
    }
    match board.read_workspace_events_page("ws-a", Some(&epoch), Some(4), 2)? {
        WorkspaceEventPage::Events {
            events, has_more, ..
        } => {
            assert_eq!(collect_seq(&events), vec![5]);
            assert!(!has_more);
        }
        other => return Err(format!("unexpected page: {other:?}").into()),
    }
    match board.read_workspace_events_page("ws-a", Some(&epoch), Some(5), 2)? {
        WorkspaceEventPage::Events {
            events, has_more, ..
        } => {
            assert!(events.is_empty());
            assert!(!has_more);
        }
        other => return Err(format!("unexpected page: {other:?}").into()),
    }
    // N = P (after_seq == pruned_through) 必须有效。
    for _ in 1..=3 {
        board.append_workspace_event(&event("ws-p", WorkspaceEventKind::GoalUpdated, "{}", 10))?;
    }
    let p_epoch = head(&board, "ws-p")?.epoch.clone();
    let report = board.prune_workspace_events(
        "ws-p",
        &EventPrunePolicy {
            max_rows: 1,
            ..EventPrunePolicy::default()
        },
        10,
    )?;
    assert_eq!((report.pruned_through, report.high_seq), (2, 3));
    match board.read_workspace_events_page("ws-p", Some(&p_epoch), Some(2), 10)? {
        WorkspaceEventPage::Events { events, .. } => assert_eq!(collect_seq(&events), vec![3]),
        other => return Err(format!("N = P must be valid, got {other:?}").into()),
    }
    expect_reason(
        board.read_workspace_events_page("ws-p", Some(&p_epoch), Some(1), 10)?,
        ResyncReason::Pruned,
    )?;

    // 人为删除中间行 -> GapDetected。
    let admin = Connection::open(&path)?;
    admin.execute(
        "DELETE FROM workspace_events WHERE workspace_id='ws-a' AND seq=3;",
        [],
    )?;
    expect_reason(
        board.read_workspace_events_page("ws-a", Some(&epoch), Some(0), 10)?,
        ResyncReason::GapDetected,
    )?;
    expect_reason(
        board.read_workspace_events_page("ws-a", Some(&epoch), Some(2), 10)?,
        ResyncReason::GapDetected,
    )?;
    // 截断尾部（high_seq 仍为 5，但 seq=5 缺失）同样触发 GapDetected。
    admin.execute(
        "DELETE FROM workspace_events WHERE workspace_id='ws-p' AND seq=3;",
        [],
    )?;
    expect_reason(
        board.read_workspace_events_page("ws-p", Some(&p_epoch), Some(2), 10)?,
        ResyncReason::GapDetected,
    )?;
    Ok(())
}

#[test]
fn database_rebuild_assigns_new_epoch() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("board.db");
    let first = {
        let board = open_db(&path)?;
        head(&board, "ws-a")?.epoch
    };
    for suffix in ["", "-wal", "-shm"] {
        let target = format!("{}{suffix}", path.display());
        if Path::new(&target).exists() {
            std::fs::remove_file(&target)?;
        }
    }
    let board = open_db(&path)?;
    let second = head(&board, "ws-a")?.epoch;
    assert_ne!(first, second);
    assert_eq!(second.len(), 36);
    Ok(())
}

fn verify_snapshot(snapshot: &WorkspaceAgentOsSnapshotData, seen: &AtomicUsize) -> Test {
    let w = snapshot.watermark();
    assert_eq!(w, snapshot.head.high_seq);
    assert_eq!(snapshot.watermark_decimal(), w.to_string());
    let cycles = w / 3;
    let rest = w % 3;
    let want_goals = cycles + i64::from(rest >= 1);
    let want_processes = cycles + i64::from(rest >= 2);
    assert_eq!(snapshot.goals.len() as i64, want_goals, "watermark {w}");
    assert_eq!(
        snapshot.processes.len() as i64,
        want_processes,
        "watermark {w}"
    );
    assert_eq!(snapshot.open_asks.len() as i64, cycles, "watermark {w}");
    for process in &snapshot.processes {
        assert!(
            snapshot
                .goals
                .iter()
                .any(|goal| goal.goal_id == process.goal_id),
            "dangling process at watermark {w}"
        );
    }
    let previous = seen.swap(w as usize, Ordering::SeqCst);
    assert!(w as usize >= previous, "snapshot watermark moved backwards");
    Ok(())
}

#[test]
fn single_read_tx_snapshot_stays_consistent_under_concurrent_writes() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("board.db");
    let board = open_db(&path)?;
    board.ensure_workspace_event_head("ws-1")?;
    let seen = AtomicUsize::new(0);
    thread::scope(|scope| -> Test {
        let writer_path = path.clone();
        let handle = scope.spawn(move || -> Result<(), String> {
            let mut writer = Blackboard::new(&writer_path).map_err(|e| e.to_string())?;
            for i in 0..60 {
                let goal_id = format!("goal-cc{i:03}");
                let proc_id = format!("proc-cc{i:03}");
                let ts = 1_000 + i as i64;
                writer
                    .create_goal_with_events(
                        &new_goal(&goal_id, "ws-1").map_err(|e| e.to_string())?,
                        &[event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", ts)],
                    )
                    .map_err(|e| e.to_string())?;
                writer
                    .create_process_with_events(
                        &root_process(&proc_id, &goal_id).map_err(|e| e.to_string())?,
                        &[event(
                            "ws-1",
                            WorkspaceEventKind::ProcessUpdated,
                            "{}",
                            ts + 1,
                        )],
                    )
                    .map_err(|e| e.to_string())?;
                writer
                    .create_ask_with_events(
                        &NewProcessAsk {
                            ask_id: format!("ask-cc{i:03}"),
                            goal_id: goal_id.parse::<GoalId>().map_err(|e| e.to_string())?,
                            from_process_id: proc_id
                                .parse::<ProcessId>()
                                .map_err(|e| e.to_string())?,
                            to_process_id: None,
                            question: "q?".into(),
                        },
                        &[event(
                            "ws-1",
                            WorkspaceEventKind::ProcessAskRequired,
                            "{}",
                            ts + 2,
                        )],
                    )
                    .map_err(|e| e.to_string())?;
                if i % 10 == 0 {
                    thread::sleep(Duration::from_millis(1));
                }
            }
            Ok(())
        });
        while !handle.is_finished() {
            let snapshot = board.read_workspace_agent_os_snapshot("ws-1")?;
            verify_snapshot(&snapshot, &seen)?;
        }
        handle
            .join()
            .map_err(|_| "writer panicked")?
            .map_err(std::io::Error::other)?;
        Ok(())
    })?;
    let final_snapshot = board.read_workspace_agent_os_snapshot("ws-1")?;
    verify_snapshot(&final_snapshot, &seen)?;
    assert_eq!(final_snapshot.watermark(), 180);
    assert_eq!(final_snapshot.goals.len(), 60);
    assert_eq!(final_snapshot.processes.len(), 60);
    assert_eq!(final_snapshot.open_asks.len(), 60);
    Ok(())
}

#[test]
fn snapshot_is_workspace_scoped_and_excludes_closed_asks() -> Test {
    let dir = tempfile::tempdir()?;
    let mut board = open_db(&dir.path().join("board.db"))?;
    let g1: GoalId = "goal-sn01".parse()?;
    let g2: GoalId = "goal-sn02".parse()?;
    board.create_goal_with_events(
        &new_goal("goal-sn01", "ws-1")?,
        &[event("ws-1", WorkspaceEventKind::GoalUpdated, "{}", 1)],
    )?;
    board.create_process_with_events(
        &root_process("proc-sn01", "goal-sn01")?,
        &[event("ws-1", WorkspaceEventKind::ProcessUpdated, "{}", 2)],
    )?;
    board.create_goal_with_events(
        &new_goal("goal-sn02", "ws-2")?,
        &[event("ws-2", WorkspaceEventKind::GoalUpdated, "{}", 1)],
    )?;
    board.create_process_with_events(
        &root_process("proc-sn02", "goal-sn02")?,
        &[event("ws-2", WorkspaceEventKind::ProcessUpdated, "{}", 2)],
    )?;
    for (ask_id, wa) in [
        ("ask-sn01", "ws-1"),
        ("ask-sn02", "ws-1"),
        ("ask-sn03", "ws-2"),
    ] {
        let goal = if wa == "ws-1" { g1.clone() } else { g2.clone() };
        let proc: ProcessId = if wa == "ws-1" {
            "proc-sn01".parse()?
        } else {
            "proc-sn02".parse()?
        };
        board.create_ask_with_events(
            &NewProcessAsk {
                ask_id: ask_id.into(),
                goal_id: goal,
                from_process_id: proc,
                to_process_id: None,
                question: "q?".into(),
            },
            &[event(wa, WorkspaceEventKind::ProcessAskRequired, "{}", 3)],
        )?;
    }
    board.reply_ask_with_events(
        "ask-sn02",
        "done",
        &[event(
            "ws-1",
            WorkspaceEventKind::ProcessAskRequired,
            "{}",
            4,
        )],
    )?;
    let snap1 = board.read_workspace_agent_os_snapshot("ws-1")?;
    assert_eq!(snap1.goals.len(), 1);
    assert_eq!(snap1.goals[0].goal_id, g1);
    assert_eq!(snap1.processes.len(), 1);
    assert_eq!(snap1.open_asks.len(), 1);
    assert_eq!(snap1.open_asks[0].ask_id, "ask-sn01");
    assert_eq!(snap1.watermark(), 5);
    let snap2 = board.read_workspace_agent_os_snapshot("ws-2")?;
    assert_eq!(snap2.goals.len(), 1);
    assert_eq!(snap2.goals[0].goal_id, g2);
    assert_eq!(snap2.open_asks.len(), 1);
    assert_eq!(snap2.open_asks[0].ask_id, "ask-sn03");
    assert_eq!(snap2.watermark(), 3);
    assert_ne!(snap1.head.epoch, snap2.head.epoch);
    Ok(())
}
