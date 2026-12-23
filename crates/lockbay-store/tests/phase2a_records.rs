use lockbay_store::{
    Blackboard, BoardError, ExecIdentityBind, ExecRecordKey, NewProcessExec, NewWorktreeRecord,
    ProcessExecState, WorktreeRecordState, WorktreeTransition,
};
use rusqlite::Connection;
use std::{error::Error, sync::Barrier, thread};
type Test = Result<(), Box<dyn Error>>;

const T0: &str = "2026-01-01T00:00:00.000Z";
const T1: &str = "2026-01-01T01:00:00.000Z";
const T2: &str = "2026-01-01T02:00:00.000Z";
const T3: &str = "2026-01-01T03:00:00.000Z";

fn assert_validation<T: std::fmt::Debug>(result: Result<T, BoardError>) {
    assert!(
        matches!(result, Err(BoardError::Validation(_))),
        "expected Validation, got {result:?}"
    );
}

fn assert_conflict<T: std::fmt::Debug>(result: Result<T, BoardError>) {
    assert!(
        matches!(result, Err(BoardError::Conflict(_))),
        "expected Conflict, got {result:?}"
    );
}

fn assert_not_found<T: std::fmt::Debug>(result: Result<T, BoardError>) {
    assert!(
        matches!(result, Err(BoardError::NotFound(_))),
        "expected NotFound, got {result:?}"
    );
}

fn new_record(
    workspace_id: &str,
    worktree_id: &str,
    process_id: Option<&str>,
    created_at: &str,
) -> NewWorktreeRecord {
    NewWorktreeRecord {
        workspace_id: workspace_id.into(),
        worktree_id: worktree_id.into(),
        process_id: process_id.map(str::to_owned),
        goal_id: Some("goal-1".into()),
        generation: Some(1),
        branch: "feat/x".into(),
        base_oid: None,
        snapshot_oid: None,
        state: WorktreeRecordState::Prepared,
        retained_at: None,
        expires_at: None,
        reason: None,
        operation_id: None,
        last_error: None,
        created_at: created_at.into(),
        updated_at: created_at.into(),
    }
}

fn transition(
    workspace_id: &str,
    worktree_id: &str,
    from: WorktreeRecordState,
    next: WorktreeRecordState,
    expected_revision: Option<u64>,
) -> WorktreeTransition {
    WorktreeTransition {
        workspace_id: workspace_id.into(),
        worktree_id: worktree_id.into(),
        expected_revision,
        allowed_from: vec![from],
        next_state: next,
        process_id: None,
        goal_id: None,
        generation: None,
        branch: None,
        base_oid: None,
        snapshot_oid: None,
        retained_at: None,
        expires_at: None,
        reason: None,
        operation_id: None,
        last_error: None,
        updated_at: "2026-01-01T12:00:00Z".into(),
    }
}

fn seed_goal_process(board: &mut Blackboard) -> Test {
    use lockbay_core::{CapMask, ContextMode, IsolationMode, PermissionMode, ProcessKind};
    use lockbay_store::usage::Limits;
    use lockbay_store::{NewGoal, NewProcess};
    let goal_id: lockbay_core::GoalId = "goal-1".parse()?;
    let process_id: lockbay_core::ProcessId = "proc-1".parse()?;
    board.create_goal(&NewGoal {
        goal_id: goal_id.clone(),
        workspace_id: "ws-1".into(),
        title: "title".into(),
        prompt: "prompt".into(),
        permission_mode: PermissionMode::Auto,
        isolation_mode: IsolationMode::Worktree,
        model_name: None,
        reasoning_effort: None,
        reference_dirs: vec![],
        usage_limits: Limits::default(),
    })?;
    board.create_process(&NewProcess {
        process_id,
        goal_id,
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
    Ok(())
}

fn launch(process_id: &str, exec_seq: u32, created_at: &str) -> NewProcessExec {
    NewProcessExec {
        process_id: process_id.into(),
        generation: 1,
        exec_seq,
        instance_id: format!("inst-{process_id}-{exec_seq}"),
        created_at: created_at.into(),
        updated_at: created_at.into(),
    }
}

fn exec_key(process_id: &str, exec_seq: u32) -> ExecRecordKey {
    ExecRecordKey {
        process_id: process_id.into(),
        generation: 1,
        exec_seq,
    }
}

fn bind(
    process_id: &str,
    exec_seq: u32,
    os_pid: u32,
    token: &str,
    updated_at: &str,
) -> ExecIdentityBind {
    ExecIdentityBind {
        process_id: process_id.into(),
        generation: 1,
        exec_seq,
        os_pid,
        pid_start_token: token.into(),
        updated_at: updated_at.into(),
    }
}

#[test]
fn states_parse_and_classify() -> Test {
    let all = [
        (WorktreeRecordState::Prepared, "prepared", false),
        (WorktreeRecordState::Running, "running", false),
        (WorktreeRecordState::SnapshotReady, "snapshot_ready", false),
        (WorktreeRecordState::Merging, "merging", false),
        (WorktreeRecordState::Merged, "merged", false),
        (WorktreeRecordState::FailedRetained, "failed_retained", true),
        (WorktreeRecordState::CrashRetained, "crash_retained", true),
        (
            WorktreeRecordState::ConflictRetained,
            "conflict_retained",
            true,
        ),
        (
            WorktreeRecordState::CancelledRetained,
            "cancelled_retained",
            true,
        ),
        (WorktreeRecordState::GcEligible, "gc_eligible", false),
        (WorktreeRecordState::TearingDown, "tearing_down", false),
        (WorktreeRecordState::Removed, "removed", false),
        (WorktreeRecordState::Unresolved, "unresolved", false),
    ];
    for (state, raw, retained) in all {
        assert_eq!(state.as_str(), raw);
        assert_eq!(WorktreeRecordState::parse(raw)?, state);
        assert_eq!(state.is_retained(), retained);
    }
    assert!(matches!(
        WorktreeRecordState::parse("PREPARED"),
        Err(BoardError::Validation(_))
    ));
    assert!(matches!(
        WorktreeRecordState::parse("unknown"),
        Err(BoardError::Validation(_))
    ));
    for (state, raw) in [
        (ProcessExecState::Launching, "launching"),
        (ProcessExecState::Active, "active"),
        (ProcessExecState::Exited, "exited"),
        (ProcessExecState::Terminated, "terminated"),
        (ProcessExecState::Unresolved, "unresolved"),
        (ProcessExecState::Reconciled, "reconciled"),
    ] {
        assert_eq!(state.as_str(), raw);
        assert_eq!(ProcessExecState::parse(raw)?, state);
    }
    assert!(matches!(
        ProcessExecState::parse("Active"),
        Err(BoardError::Validation(_))
    ));
    Ok(())
}

#[test]
fn worktree_record_ttl_is_write_once_and_never_refreshed() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ttl.db");
    let board = Blackboard::new(&path)?;
    let created = board.insert_worktree_record(&new_record("ws-1", "wt-1", Some("proc-1"), T0))?;
    assert_eq!(created.revision, 1);
    assert_eq!(created.state, WorktreeRecordState::Prepared);
    assert_eq!(created.retained_at, None);
    assert_eq!(created.expires_at, None);

    let mut first = transition(
        "ws-1",
        "wt-1",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::FailedRetained,
        Some(1),
    );
    first.retained_at = Some(T1.into());
    first.expires_at = Some("2026-01-02T01:00:00.000Z".into());
    first.reason = Some("boom".into());
    first.operation_id = Some("op-1".into());
    first.last_error = Some("failed".into());
    first.updated_at = T1.into();
    let retained = board.transition_worktree_record(&first)?;
    assert_eq!(retained.revision, 2);
    assert_eq!(retained.state, WorktreeRecordState::FailedRetained);
    assert_eq!(retained.retained_at.as_deref(), Some(T1));
    assert_eq!(
        retained.expires_at.as_deref(),
        Some("2026-01-02T01:00:00.000Z")
    );
    assert_eq!(retained.reason.as_deref(), Some("boom"));
    assert_eq!(retained.operation_id.as_deref(), Some("op-1"));
    assert_eq!(retained.last_error.as_deref(), Some("failed"));
    assert_eq!(retained.process_id.as_deref(), Some("proc-1"));
    assert_eq!(retained.branch, "feat/x");

    let mut again = transition(
        "ws-1",
        "wt-1",
        WorktreeRecordState::FailedRetained,
        WorktreeRecordState::CrashRetained,
        Some(2),
    );
    again.retained_at = Some(T2.into());
    again.expires_at = Some("2026-02-01T00:00:00Z".into());
    again.reason = Some("reaped".into());
    again.updated_at = T2.into();
    let reentered = board.transition_worktree_record(&again)?;
    assert_eq!(reentered.revision, 3);
    assert_eq!(reentered.state, WorktreeRecordState::CrashRetained);
    assert_eq!(reentered.retained_at.as_deref(), Some(T1));
    assert_eq!(
        reentered.expires_at.as_deref(),
        Some("2026-01-02T01:00:00.000Z")
    );
    assert_eq!(reentered.reason.as_deref(), Some("reaped"));

    drop(board);
    let board = Blackboard::new(&path)?;
    let reloaded = board
        .get_worktree_record("ws-1", "wt-1")?
        .ok_or("missing record after restart")?;
    assert_eq!(reloaded.retained_at.as_deref(), Some(T1));
    assert_eq!(
        reloaded.expires_at.as_deref(),
        Some("2026-01-02T01:00:00.000Z")
    );
    let mut conflict = transition(
        "ws-1",
        "wt-1",
        WorktreeRecordState::CrashRetained,
        WorktreeRecordState::ConflictRetained,
        Some(3),
    );
    conflict.retained_at = Some(T3.into());
    conflict.expires_at = Some("2026-03-01T00:00:00Z".into());
    let conflicted = board.transition_worktree_record(&conflict)?;
    assert_eq!(conflicted.revision, 4);
    assert_eq!(conflicted.retained_at.as_deref(), Some(T1));
    assert_eq!(
        conflicted.expires_at.as_deref(),
        Some("2026-01-02T01:00:00.000Z")
    );

    let gc = board.transition_worktree_record(&transition(
        "ws-1",
        "wt-1",
        WorktreeRecordState::ConflictRetained,
        WorktreeRecordState::GcEligible,
        Some(4),
    ))?;
    assert_eq!(gc.revision, 5);
    assert_eq!(gc.retained_at.as_deref(), Some(T1));
    assert_eq!(gc.expires_at.as_deref(), Some("2026-01-02T01:00:00.000Z"));
    let removed = board.transition_worktree_record(&transition(
        "ws-1",
        "wt-1",
        WorktreeRecordState::GcEligible,
        WorktreeRecordState::Removed,
        Some(5),
    ))?;
    assert_eq!(removed.revision, 6);
    assert_eq!(removed.state, WorktreeRecordState::Removed);
    assert_eq!(removed.retained_at.as_deref(), Some(T1));
    assert_eq!(
        removed.expires_at.as_deref(),
        Some("2026-01-02T01:00:00.000Z")
    );

    board.insert_worktree_record(&new_record("ws-1", "wt-2", None, T0))?;
    let missing = transition(
        "ws-1",
        "wt-2",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::FailedRetained,
        Some(1),
    );
    assert_validation(board.transition_worktree_record(&missing));
    let mut blank = missing.clone();
    blank.retained_at = Some("   ".into());
    blank.expires_at = Some(T2.into());
    assert_validation(board.transition_worktree_record(&blank));
    let mut partial = missing;
    partial.retained_at = Some(T1.into());
    assert_validation(board.transition_worktree_record(&partial));
    let untouched = board
        .get_worktree_record("ws-1", "wt-2")?
        .ok_or("missing wt-2")?;
    assert_eq!(untouched.revision, 1);
    assert_eq!(untouched.state, WorktreeRecordState::Prepared);

    let mut bad_insert = new_record("ws-1", "wt-3", None, T0);
    bad_insert.state = WorktreeRecordState::FailedRetained;
    assert_validation(board.insert_worktree_record(&bad_insert));
    let mut bad_retention = new_record("ws-1", "wt-4", None, T0);
    bad_retention.retained_at = Some(T1.into());
    bad_retention.expires_at = Some(T2.into());
    assert_validation(board.insert_worktree_record(&bad_retention));
    let mut bad_generation = new_record("ws-1", "wt-5", None, T0);
    bad_generation.generation = Some(0);
    assert_validation(board.insert_worktree_record(&bad_generation));
    let mut blank_branch = new_record("ws-1", "wt-6", None, T0);
    blank_branch.branch = " ".into();
    assert_validation(board.insert_worktree_record(&blank_branch));
    assert_conflict(board.insert_worktree_record(&new_record("ws-1", "wt-1", None, T0)));
    Ok(())
}

#[test]
fn worktree_transition_rejects_stale_revision_and_concurrent_cas() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("cas.db");
    let board = Blackboard::new(&path)?;
    board.insert_worktree_record(&new_record("ws-1", "wt-cas", Some("proc-1"), T0))?;

    let stale = transition(
        "ws-1",
        "wt-cas",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::Running,
        Some(2),
    );
    assert_conflict(board.transition_worktree_record(&stale));
    let mut wrong_from = transition(
        "ws-1",
        "wt-cas",
        WorktreeRecordState::Running,
        WorktreeRecordState::Running,
        Some(1),
    );
    assert_conflict(board.transition_worktree_record(&wrong_from));
    wrong_from.allowed_from = vec![];
    assert_conflict(board.transition_worktree_record(&wrong_from));
    let running = board.transition_worktree_record(&transition(
        "ws-1",
        "wt-cas",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::Running,
        Some(1),
    ))?;
    assert_eq!(running.revision, 2);

    let board_a = Blackboard::new(&path)?;
    let board_b = Blackboard::new(&path)?;
    let barrier = std::sync::Arc::new(Barrier::new(2));
    let make = || {
        let mut change = transition(
            "ws-1",
            "wt-cas",
            WorktreeRecordState::Running,
            WorktreeRecordState::SnapshotReady,
            Some(2),
        );
        change.allowed_from = vec![
            WorktreeRecordState::Running,
            WorktreeRecordState::SnapshotReady,
        ];
        change.updated_at = T2.into();
        change
    };
    let change_a = make();
    let change_b = make();
    let barrier_a = std::sync::Arc::clone(&barrier);
    let barrier_b = std::sync::Arc::clone(&barrier);
    let h_a = thread::spawn(move || {
        barrier_a.wait();
        board_a.transition_worktree_record(&change_a)
    });
    let h_b = thread::spawn(move || {
        barrier_b.wait();
        board_b.transition_worktree_record(&change_b)
    });
    let result_a = h_a.join().map_err(|_| "thread a panicked")?;
    let result_b = h_b.join().map_err(|_| "thread b panicked")?;
    let results = (result_a, result_b);
    let wins = [&results.0, &results.1]
        .iter()
        .filter(|result| result.is_ok())
        .count();
    let conflicts = [&results.0, &results.1]
        .iter()
        .filter(|result| matches!(result, Err(BoardError::Conflict(_))))
        .count();
    assert_eq!((wins, conflicts), (1, 1), "results: {:?}", results);
    let final_record = board
        .get_worktree_record("ws-1", "wt-cas")?
        .ok_or("missing cas record")?;
    assert_eq!(final_record.revision, 3);
    assert_eq!(final_record.state, WorktreeRecordState::SnapshotReady);
    Ok(())
}

#[test]
fn worktree_lists_and_expired_boundary() -> Test {
    let dir = tempfile::tempdir()?;
    let board = Blackboard::new(&dir.path().join("lists.db"))?;
    board.insert_worktree_record(&new_record("ws-1", "wt-a", Some("proc-1"), T0))?;
    board.insert_worktree_record(&new_record(
        "ws-1",
        "wt-b",
        Some("proc-1"),
        "2026-01-01T00:00:02Z",
    ))?;
    board.insert_worktree_record(&new_record(
        "ws-1",
        "wt-c",
        Some("proc-2"),
        "2026-01-01T00:00:03Z",
    ))?;
    board.insert_worktree_record(&new_record("ws-2", "wt-d", Some("proc-1"), T0))?;
    board.insert_worktree_record(&new_record("ws-1", "wt-g", Some("proc-3"), T0))?;

    let all = board.list_worktree_records("ws-1")?;
    let ids: Vec<&str> = all
        .iter()
        .map(|record| record.worktree_id.as_str())
        .collect();
    assert_eq!(ids, vec!["wt-a", "wt-g", "wt-b", "wt-c"]);
    let by_process = board.find_worktree_records_by_process("ws-1", "proc-1")?;
    let proc_ids: Vec<&str> = by_process
        .iter()
        .map(|record| record.worktree_id.as_str())
        .collect();
    assert_eq!(proc_ids, vec!["wt-a", "wt-b"]);
    assert!(
        board
            .find_worktree_records_by_process("ws-1", "proc-9")?
            .is_empty()
    );

    let mut retain_a = transition(
        "ws-1",
        "wt-a",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::FailedRetained,
        Some(1),
    );
    retain_a.retained_at = Some(T0.into());
    retain_a.expires_at = Some("2026-01-02T00:00:00Z".into());
    board.transition_worktree_record(&retain_a)?;
    let mut retain_b = transition(
        "ws-1",
        "wt-b",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::ConflictRetained,
        Some(1),
    );
    retain_b.retained_at = Some(T0.into());
    retain_b.expires_at = Some("2026-01-03T00:00:00Z".into());
    board.transition_worktree_record(&retain_b)?;
    let mut retain_c = transition(
        "ws-1",
        "wt-c",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::CrashRetained,
        Some(1),
    );
    retain_c.retained_at = Some(T0.into());
    retain_c.expires_at = Some("2026-01-02T00:00:00Z".into());
    board.transition_worktree_record(&retain_c)?;
    let mut retain_d = transition(
        "ws-2",
        "wt-d",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::CancelledRetained,
        Some(1),
    );
    retain_d.retained_at = Some(T0.into());
    retain_d.expires_at = Some("2026-01-02T00:00:00Z".into());
    board.transition_worktree_record(&retain_d)?;
    let mut retain_g = transition(
        "ws-1",
        "wt-g",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::CancelledRetained,
        Some(1),
    );
    retain_g.retained_at = Some(T0.into());
    retain_g.expires_at = Some("2026-01-02T00:00:00Z".into());
    board.transition_worktree_record(&retain_g)?;
    board.insert_worktree_record(&new_record("ws-1", "wt-f", Some("proc-4"), T0))?;
    let mut retained_f = transition(
        "ws-1",
        "wt-f",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::FailedRetained,
        Some(1),
    );
    retained_f.retained_at = Some(T0.into());
    retained_f.expires_at = Some("2026-01-01T00:00:00Z".into());
    board.transition_worktree_record(&retained_f)?;
    board.transition_worktree_record(&transition(
        "ws-1",
        "wt-f",
        WorktreeRecordState::FailedRetained,
        WorktreeRecordState::GcEligible,
        Some(2),
    ))?;

    let ids_of = |records: Vec<lockbay_store::WorktreeRecord>| -> Vec<String> {
        records
            .into_iter()
            .map(|record| record.worktree_id)
            .collect()
    };
    assert!(
        board
            .list_expired_retained_worktrees("ws-1", "2026-01-01T23:59:59Z")?
            .is_empty()
    );
    assert_eq!(
        ids_of(board.list_expired_retained_worktrees("ws-1", "2026-01-02T00:00:00Z")?),
        vec!["wt-a", "wt-c", "wt-g"]
    );
    assert_eq!(
        ids_of(board.list_expired_retained_worktrees("ws-1", "2026-01-02T00:00:01Z")?),
        vec!["wt-a", "wt-c", "wt-g"]
    );
    assert_eq!(
        ids_of(board.list_expired_retained_worktrees("ws-1", "2026-01-03T00:00:00Z")?),
        vec!["wt-a", "wt-c", "wt-g", "wt-b"]
    );
    assert_eq!(
        ids_of(board.list_expired_retained_worktrees("ws-2", "2026-01-02T00:00:00Z")?),
        vec!["wt-d"]
    );
    assert_validation(board.list_expired_retained_worktrees("ws-1", " "));
    Ok(())
}

#[test]
fn process_exec_launch_bind_and_active_exec_seq_cache() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("execs.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board)?;

    let created = board.insert_process_exec_launching(&launch("proc-1", 1, T0))?;
    assert_eq!(created.state, ProcessExecState::Launching);
    assert_eq!(created.os_pid, None);
    assert_eq!(created.pid_start_token, None);
    assert_eq!(created.generation, 1);
    assert_eq!(created.exec_seq, 1);
    assert_eq!(created.instance_id, "inst-proc-1-1");
    assert_eq!(created.created_at, T0);
    assert_eq!(created.updated_at, T0);
    let conn = Connection::open(&path)?;
    let cached: Option<i64> = conn.query_row(
        "SELECT active_exec_seq FROM processes WHERE process_id='proc-1';",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(cached, Some(1));

    board.insert_process_exec_launching(&launch("proc-1", 2, T1))?;
    let cached: Option<i64> = conn.query_row(
        "SELECT active_exec_seq FROM processes WHERE process_id='proc-1';",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(cached, Some(2));
    board.insert_process_exec_launching(&launch("proc-other", 1, T0))?;
    assert_conflict(board.insert_process_exec_launching(&launch("proc-1", 1, T0)));
    let mut zero_gen = launch("proc-1", 3, T0);
    zero_gen.generation = 0;
    assert_validation(board.insert_process_exec_launching(&zero_gen));
    let mut zero_seq = launch("proc-1", 0, T0);
    zero_seq.exec_seq = 0;
    assert_validation(board.insert_process_exec_launching(&zero_seq));
    let mut empty_instance = launch("proc-1", 3, T0);
    empty_instance.instance_id = "  ".into();
    assert_validation(board.insert_process_exec_launching(&empty_instance));
    let mut empty_process = launch(" ", 1, T0);
    empty_process.process_id = " ".into();
    assert_validation(board.insert_process_exec_launching(&empty_process));

    let active =
        board.bind_process_exec_identity(&bind("proc-1", 1, 4242, "win:filetime:123", T2))?;
    assert_eq!(active.state, ProcessExecState::Active);
    assert_eq!(active.os_pid, Some(4242));
    assert_eq!(active.pid_start_token.as_deref(), Some("win:filetime:123"));
    assert_eq!(active.updated_at, T2);
    assert_conflict(board.bind_process_exec_identity(&bind("proc-1", 1, 4243, "second", T3)));
    assert_not_found(board.bind_process_exec_identity(&bind("proc-1", 99, 1, "token", T3)));
    board.insert_process_exec_launching(&launch("proc-1", 3, T2))?;
    assert_validation(board.bind_process_exec_identity(&bind("proc-1", 3, 0, "tok", T3)));
    assert_validation(board.bind_process_exec_identity(&bind("proc-1", 3, 7, "  ", T3)));
    board.transition_process_exec_state(
        &exec_key("proc-1", 3),
        ProcessExecState::Terminated,
        T3,
    )?;
    assert_conflict(board.bind_process_exec_identity(&bind("proc-1", 3, 7, "tok", T3)));
    let cached: Option<i64> = conn.query_row(
        "SELECT active_exec_seq FROM processes WHERE process_id='proc-1';",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(cached, Some(3));
    Ok(())
}

#[test]
fn process_exec_state_machine_transitions_and_rejections() -> Test {
    type StepResult = Result<(), Box<dyn Error>>;
    let dir = tempfile::tempdir()?;
    let board = Blackboard::new(&dir.path().join("machine.db"))?;
    let launched_active = |process_id: &str| -> StepResult {
        board.insert_process_exec_launching(&launch(process_id, 1, T0))?;
        board.bind_process_exec_identity(&bind(process_id, 1, 900, "tok", T1))?;
        Ok(())
    };

    launched_active("proc-a")?;
    let exited = board.transition_process_exec_state(
        &exec_key("proc-a", 1),
        ProcessExecState::Exited,
        T2,
    )?;
    assert_eq!(exited.state, ProcessExecState::Exited);
    assert_eq!(exited.updated_at, T2);
    let reconciled = board.transition_process_exec_state(
        &exec_key("proc-a", 1),
        ProcessExecState::Reconciled,
        T3,
    )?;
    assert_eq!(reconciled.state, ProcessExecState::Reconciled);
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-a", 1),
        ProcessExecState::Active,
        T3,
    ));
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-a", 1),
        ProcessExecState::Launching,
        T3,
    ));
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-a", 1),
        ProcessExecState::Terminated,
        T3,
    ));

    launched_active("proc-b")?;
    board.transition_process_exec_state(
        &exec_key("proc-b", 1),
        ProcessExecState::Terminated,
        T2,
    )?;
    board.transition_process_exec_state(
        &exec_key("proc-b", 1),
        ProcessExecState::Reconciled,
        T3,
    )?;
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-b", 1),
        ProcessExecState::Exited,
        T3,
    ));

    launched_active("proc-c")?;
    board.transition_process_exec_state(
        &exec_key("proc-c", 1),
        ProcessExecState::Unresolved,
        T2,
    )?;
    board.transition_process_exec_state(
        &exec_key("proc-c", 1),
        ProcessExecState::Terminated,
        T3,
    )?;
    board.transition_process_exec_state(
        &exec_key("proc-c", 1),
        ProcessExecState::Reconciled,
        T3,
    )?;

    launched_active("proc-d")?;
    board.transition_process_exec_state(
        &exec_key("proc-d", 1),
        ProcessExecState::Unresolved,
        T2,
    )?;
    board.transition_process_exec_state(
        &exec_key("proc-d", 1),
        ProcessExecState::Reconciled,
        T3,
    )?;

    board.insert_process_exec_launching(&launch("proc-e", 1, T0))?;
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Active,
        T1,
    ));
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Launching,
        T1,
    ));
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Exited,
        T1,
    ));
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Launching,
        T1,
    ));
    board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Unresolved,
        T1,
    )?;
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Active,
        T2,
    ));
    board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Terminated,
        T2,
    )?;
    board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Reconciled,
        T3,
    )?;

    board.insert_process_exec_launching(&launch("proc-f", 1, T0))?;
    board.transition_process_exec_state(
        &exec_key("proc-f", 1),
        ProcessExecState::Terminated,
        T1,
    )?;
    board.transition_process_exec_state(
        &exec_key("proc-f", 1),
        ProcessExecState::Reconciled,
        T2,
    )?;

    board.insert_process_exec_launching(&launch("proc-g", 1, T0))?;
    board.transition_process_exec_state(
        &exec_key("proc-g", 1),
        ProcessExecState::Reconciled,
        T1,
    )?;

    launched_active("proc-h")?;
    board.transition_process_exec_state(&exec_key("proc-h", 1), ProcessExecState::Exited, T2)?;
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-h", 1),
        ProcessExecState::Terminated,
        T3,
    ));
    assert_conflict(board.transition_process_exec_state(
        &exec_key("proc-h", 1),
        ProcessExecState::Active,
        T3,
    ));

    assert_not_found(board.transition_process_exec_state(
        &exec_key("proc-missing", 1),
        ProcessExecState::Terminated,
        T1,
    ));
    let mut bad_key = exec_key("proc-a", 1);
    bad_key.generation = 0;
    assert_validation(board.transition_process_exec_state(
        &bad_key,
        ProcessExecState::Terminated,
        T1,
    ));
    assert_validation(board.transition_process_exec_state(
        &exec_key("proc-a", 0),
        ProcessExecState::Terminated,
        T1,
    ));
    assert_validation(board.transition_process_exec_state(
        &exec_key("proc-a", 1),
        ProcessExecState::Terminated,
        "  ",
    ));
    Ok(())
}

#[test]
fn process_execs_enforce_identity_pair_and_strict_checks() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("checks.db");
    drop(Blackboard::new(&path)?);
    let conn = Connection::open(&path)?;
    let invalid = [
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
         pid_start_token,state,created_at,updated_at) \
         VALUES('p',1,1,'i',123,NULL,'active','t','t');",
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
         pid_start_token,state,created_at,updated_at) \
         VALUES('p',1,1,'i',NULL,'tok','active','t','t');",
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
         pid_start_token,state,created_at,updated_at) \
         VALUES('p',1,1,'i',0,'tok','active','t','t');",
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
         pid_start_token,state,created_at,updated_at) \
         VALUES('p',0,1,'i',NULL,NULL,'launching','t','t');",
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
         pid_start_token,state,created_at,updated_at) \
         VALUES('p',1,0,'i',NULL,NULL,'launching','t','t');",
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
         pid_start_token,state,created_at,updated_at) \
         VALUES('p',1,1,'i',NULL,NULL,'bogus','t','t');",
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
         pid_start_token,state,created_at,updated_at) \
         VALUES('p',1,1,'i','not-an-int','tok','active','t','t');",
    ];
    for sql in invalid {
        assert!(conn.execute(sql, []).is_err(), "must reject: {sql}");
    }
    conn.execute(
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,\
         pid_start_token,state,created_at,updated_at) \
         VALUES('p',1,1,'i',123,'tok','active','t','t');",
        [],
    )?;
    assert!(
        conn.execute(
            "UPDATE process_execs SET pid_start_token=NULL WHERE process_id='p';",
            []
        )
        .is_err()
    );
    assert!(
        conn.execute(
            "UPDATE process_execs SET os_pid=NULL WHERE process_id='p';",
            []
        )
        .is_err()
    );
    conn.execute(
        "UPDATE process_execs SET os_pid=124, pid_start_token='tok2' WHERE process_id='p';",
        [],
    )?;
    Ok(())
}

#[test]
fn unreconciled_process_execs_filters_states_and_orders() -> Test {
    let dir = tempfile::tempdir()?;
    let board = Blackboard::new(&dir.path().join("unreconciled.db"))?;
    board.insert_process_exec_launching(&launch("proc-a", 1, T0))?;
    board.insert_process_exec_launching(&launch("proc-b", 1, T1))?;
    board.bind_process_exec_identity(&bind("proc-b", 1, 100, "tok", T1))?;
    board.insert_process_exec_launching(&launch("proc-b", 2, T3))?;
    board.insert_process_exec_launching(&launch("proc-c", 1, T0))?;
    board.bind_process_exec_identity(&bind("proc-c", 1, 101, "tok", T0))?;
    board.transition_process_exec_state(&exec_key("proc-c", 1), ProcessExecState::Exited, T2)?;
    board.insert_process_exec_launching(&launch("proc-d", 1, T0))?;
    board.transition_process_exec_state(
        &exec_key("proc-d", 1),
        ProcessExecState::Terminated,
        T1,
    )?;
    board.insert_process_exec_launching(&launch("proc-e", 1, T2))?;
    board.transition_process_exec_state(
        &exec_key("proc-e", 1),
        ProcessExecState::Unresolved,
        T3,
    )?;
    board.insert_process_exec_launching(&launch("proc-f", 1, T0))?;
    board.bind_process_exec_identity(&bind("proc-f", 1, 102, "tok", T1))?;
    board.transition_process_exec_state(&exec_key("proc-f", 1), ProcessExecState::Exited, T2)?;
    board.transition_process_exec_state(
        &exec_key("proc-f", 1),
        ProcessExecState::Reconciled,
        T3,
    )?;

    let pending = board.list_unreconciled_process_execs()?;
    let summary: Vec<(&str, u32, ProcessExecState)> = pending
        .iter()
        .map(|record| (record.process_id.as_str(), record.exec_seq, record.state))
        .collect();
    assert_eq!(
        summary,
        vec![
            ("proc-a", 1, ProcessExecState::Launching),
            ("proc-b", 1, ProcessExecState::Active),
            ("proc-e", 1, ProcessExecState::Unresolved),
            ("proc-b", 2, ProcessExecState::Launching),
        ]
    );
    let active_b = board
        .get_process_exec(&exec_key("proc-b", 1))?
        .ok_or("missing proc-b")?;
    assert_eq!(active_b.os_pid, Some(100));
    assert_eq!(active_b.pid_start_token.as_deref(), Some("tok"));
    assert_eq!(
        board
            .get_process_exec(&exec_key("proc-c", 1))?
            .map(|r| r.state),
        Some(ProcessExecState::Exited)
    );
    assert!(
        board
            .get_process_exec(&exec_key("proc-missing", 1))?
            .is_none()
    );
    Ok(())
}

fn retained_record(
    workspace_id: &str,
    worktree_id: &str,
    retained_at: &str,
    expires_at: &str,
) -> NewWorktreeRecord {
    let mut rec = new_record(workspace_id, worktree_id, None, T0);
    rec.state = WorktreeRecordState::FailedRetained;
    rec.retained_at = Some(retained_at.into());
    rec.expires_at = Some(expires_at.into());
    rec
}

#[test]
fn worktree_timestamps_are_canonicalized_on_write() -> Test {
    let dir = tempfile::tempdir()?;
    let board = Blackboard::new(&dir.path().join("canon.db"))?;
    let mut rec = retained_record(
        "ws-1",
        "wt-canon",
        "2026-12-22T00:00:00+00:00",
        "2026-12-22T09:00:01+08:00",
    );
    rec.created_at = "2026-12-22T00:00:00Z".into();
    rec.updated_at = "2026-12-22T00:00:00.5Z".into();
    let created = board.insert_worktree_record(&rec)?;
    assert_eq!(
        created.retained_at.as_deref(),
        Some("2026-12-22T00:00:00.000Z")
    );
    assert_eq!(
        created.expires_at.as_deref(),
        Some("2026-12-22T01:00:01.000Z")
    );
    assert_eq!(created.created_at, "2026-12-22T00:00:00.000Z");
    assert_eq!(created.updated_at, "2026-12-22T00:00:00.500Z");

    let mut change = transition(
        "ws-1",
        "wt-canon",
        WorktreeRecordState::FailedRetained,
        WorktreeRecordState::FailedRetained,
        Some(1),
    );
    change.updated_at = "2026-12-22T00:00:02+00:00".into();
    let untouched = board.transition_worktree_record(&change)?;
    assert_eq!(untouched.updated_at, "2026-12-22T00:00:02.000Z");
    assert_eq!(
        untouched.retained_at.as_deref(),
        Some("2026-12-22T00:00:00.000Z")
    );
    assert_eq!(
        untouched.expires_at.as_deref(),
        Some("2026-12-22T01:00:01.000Z")
    );

    let sub_millis = retained_record(
        "ws-1",
        "wt-micro",
        "2026-12-21T20:00:00-05:00",
        "2026-12-22T00:00:00.123456Z",
    );
    let created = board.insert_worktree_record(&sub_millis)?;
    assert_eq!(
        created.retained_at.as_deref(),
        Some("2026-12-22T01:00:00.000Z")
    );
    assert_eq!(
        created.expires_at.as_deref(),
        Some("2026-12-22T00:00:00.123Z")
    );
    Ok(())
}

#[test]
fn worktree_timestamps_reject_invalid_rfc3339() -> Test {
    let dir = tempfile::tempdir()?;
    let board = Blackboard::new(&dir.path().join("invalid-ts.db"))?;
    let invalid = [
        "not-a-timestamp",
        "2026-12-22T01:00:00",
        "2026-12-22T01:00:00+24:00",
        "2026-12-22T01:00:00+08:60",
        "2026-12-22T01:00:00Zx",
        "2026-13-01T00:00:00Z",
        "2026-02-30T00:00:00Z",
        "2026-12-22T24:00:00Z",
        "2026-12-22T01:60:00Z",
        "2026-12-22T01:00:60Z",
        "2026-12-22T01:00:00.Z",
    ];
    for (index, raw) in invalid.iter().enumerate() {
        let mut rec = retained_record("ws-1", &format!("wt-bad-{index}"), T0, T1);
        rec.expires_at = Some((*raw).into());
        assert_validation(board.insert_worktree_record(&rec));
        let mut bad_retained = retained_record("ws-1", &format!("wt-bad-r{index}"), raw, T1);
        bad_retained.created_at = T0.into();
        assert_validation(board.insert_worktree_record(&bad_retained));
        let mut bad_meta = new_record("ws-1", &format!("wt-bad-m{index}"), None, T0);
        bad_meta.updated_at = (*raw).into();
        assert_validation(board.insert_worktree_record(&bad_meta));
        assert_validation(board.list_expired_retained_worktrees("ws-1", raw));
    }
    assert!(board.list_worktree_records("ws-1")?.is_empty());

    let created = board.insert_worktree_record(&retained_record("ws-1", "wt-ok", T0, T1))?;
    let mut bad_update = transition(
        "ws-1",
        "wt-ok",
        WorktreeRecordState::FailedRetained,
        WorktreeRecordState::FailedRetained,
        Some(1),
    );
    bad_update.updated_at = "2026-12-22T01:00:00".into();
    assert_validation(board.transition_worktree_record(&bad_update));
    assert_eq!(
        board
            .get_worktree_record("ws-1", "wt-ok")?
            .map(|r| r.revision),
        Some(created.revision)
    );
    board.insert_worktree_record(&new_record("ws-1", "wt-ok2", None, T0))?;
    let mut bad_retained = transition(
        "ws-1",
        "wt-ok2",
        WorktreeRecordState::Prepared,
        WorktreeRecordState::FailedRetained,
        Some(1),
    );
    bad_retained.retained_at = Some("not-a-timestamp".into());
    bad_retained.expires_at = Some(T2.into());
    assert_validation(board.transition_worktree_record(&bad_retained));
    let mut bad_expires = bad_retained.clone();
    bad_expires.retained_at = Some(T0.into());
    bad_expires.expires_at = Some("2026-12-22T01:00:00".into());
    assert_validation(board.transition_worktree_record(&bad_expires));
    let untouched = board
        .get_worktree_record("ws-1", "wt-ok2")?
        .ok_or("missing wt-ok2")?;
    assert_eq!(untouched.revision, 1);
    assert_eq!(untouched.state, WorktreeRecordState::Prepared);
    Ok(())
}

#[test]
fn expired_query_compares_exact_utc_instants() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("expired-exact.db");
    let board = Blackboard::new(&path)?;
    for (id, expires) in [
        ("wt-500", "2026-12-22T01:00:00.500Z"),
        ("wt-zero", "2026-12-22T01:00:00.000Z"),
        ("wt-offset", "2026-12-22T09:00:00.250+08:00"),
        ("wt-later", "2026-12-22T02:00:00.000Z"),
    ] {
        board.insert_worktree_record(&retained_record(
            "ws-1",
            id,
            "2026-12-22T00:00:00.000Z",
            expires,
        ))?;
    }
    let ids = |now: &str| -> std::result::Result<Vec<String>, BoardError> {
        board
            .list_expired_retained_worktrees("ws-1", now)
            .map(|rows| rows.into_iter().map(|row| row.worktree_id).collect())
    };
    assert_eq!(ids("2026-12-22T01:00:00Z")?, vec!["wt-zero"]);
    assert_eq!(ids("2026-12-22T01:00:00+00:00")?, vec!["wt-zero"]);
    assert_eq!(ids("2026-12-22T09:00:00+08:00")?, vec!["wt-zero"]);
    assert_eq!(ids("2026-12-22T01:00:00.249+00:00")?, vec!["wt-zero"]);
    assert_eq!(
        ids("2026-12-22T01:00:00.250Z")?,
        vec!["wt-zero", "wt-offset"]
    );
    assert_eq!(
        ids("2026-12-22T01:00:00.499Z")?,
        vec!["wt-zero", "wt-offset"]
    );
    assert_eq!(
        ids("2026-12-22T09:00:00.499+08:00")?,
        vec!["wt-zero", "wt-offset"]
    );
    assert_eq!(
        ids("2026-12-22T01:00:00.500Z")?,
        vec!["wt-zero", "wt-offset", "wt-500"]
    );
    assert_eq!(
        ids("2026-12-22T01:00:00.500+00:00")?,
        vec!["wt-zero", "wt-offset", "wt-500"]
    );
    assert_eq!(
        ids("2026-12-22T02:00:00Z")?,
        vec!["wt-zero", "wt-offset", "wt-500", "wt-later"]
    );

    let conn = Connection::open(&path)?;
    conn.execute(
        "UPDATE worktree_records SET expires_at='2026-12-22T01:30:00+00:00' \
         WHERE workspace_id='ws-1' AND worktree_id='wt-later';",
        [],
    )?;
    conn.execute(
        "UPDATE worktree_records SET expires_at='2026-12-22T09:00:00.500+08:00' \
         WHERE workspace_id='ws-1' AND worktree_id='wt-500';",
        [],
    )?;
    assert_eq!(ids("2026-12-22T01:00:00Z")?, vec!["wt-zero"]);
    assert_eq!(
        ids("2026-12-22T01:00:00.500Z")?,
        vec!["wt-zero", "wt-offset", "wt-500"]
    );
    assert_eq!(
        ids("2026-12-22T01:30:00.000Z")?,
        vec!["wt-zero", "wt-offset", "wt-500", "wt-later"]
    );
    conn.execute(
        "UPDATE worktree_records SET expires_at='not-a-timestamp' \
         WHERE workspace_id='ws-1' AND worktree_id='wt-later';",
        [],
    )?;
    assert_validation(board.list_expired_retained_worktrees("ws-1", "2026-12-22T03:00:00Z"));
    assert_eq!(
        board
            .get_worktree_record("ws-1", "wt-zero")?
            .map(|r| r.state),
        Some(WorktreeRecordState::FailedRetained)
    );
    Ok(())
}
