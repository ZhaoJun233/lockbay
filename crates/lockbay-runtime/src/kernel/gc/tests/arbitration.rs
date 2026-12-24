use super::*;
use crate::kernel::{
    MergeWorkerRequest, ProcessClaims, TeardownRequest, worktree_archive::head_oid,
};
use crate::manual::Terminals;
use lockbay_core::CapMask;
use lockbay_store::{Blackboard, WorktreeRecordState as State};
use std::sync::{Barrier, mpsc};

type Test = std::result::Result<(), Box<dyn std::error::Error>>;
fn claims(ws: &str) -> std::result::Result<ProcessClaims, Box<dyn std::error::Error>> {
    Ok(ProcessClaims {
        workspace_id: ws.into(),
        goal_id: "goal-1".parse()?,
        process_id: "proc-root".parse()?,
        kind: ProcessKind::Root,
        cap_mask: CapMask::for_kind(ProcessKind::Root),
        depth: 0,
        generation: 1,
        exec_seq: 1,
        issued_at: chrono::Utc::now(),
    })
}
fn request(revision: u64) -> TeardownRequest {
    TeardownRequest {
        expected_revision: revision,
        operation_id: "manual".into(),
    }
}

#[test]
fn all_mutations_wait_on_one_lock_and_only_one_removes() -> Test {
    let temp = tempdir()?;
    let root = dunce::canonicalize(temp.path())?;
    let (kernel, pid, path) = retained_worktree_fixture(&root)?;
    let ws = repo_workspace(&root)?;
    let board = Blackboard::new(&db_path(&root)?)?;
    let row = board.get_worktree_record(&ws, pid.as_str())?.ok_or("row")?;
    let claim = claims(&ws)?;
    let (tx, rx) = mpsc::channel();
    let start = Barrier::new(4);
    let guard = kernel
        .inner
        .worktree_arbiter
        .lock()
        .map_err(|_| "poisoned")?;
    std::thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            let result = kernel.teardown_worktree(&root, &ws, pid.as_str(), request(row.revision));
            let _ = tx.send(usize::from(result.is_ok()));
        });
        scope.spawn(|| {
            start.wait();
            let result = kernel.gc_worktrees_at(&root, Duration::ZERO, "2026-01-03T00:00:00Z");
            let _ = tx.send(result.map_or(10, |report| report.worktrees_removed));
        });
        scope.spawn(|| {
            start.wait();
            let result = kernel.merge_worker(
                &claim,
                &root,
                &Terminals::default(),
                MergeWorkerRequest {
                    worker_process_id: pid.to_string(),
                },
            );
            let _ = tx.send(if matches!(result, Err(E::Conflict(_))) {
                0
            } else {
                10
            });
        });
        start.wait();
        assert!(rx.recv_timeout(Duration::from_millis(200)).is_err());
        assert!(path.exists());
        drop(guard);
    });
    drop(tx);
    let outcomes: Vec<_> = rx.into_iter().collect();
    assert_eq!(outcomes.len(), 3);
    assert_eq!(outcomes.iter().sum::<usize>(), 1);
    assert!(!path.exists());
    let done = board
        .get_worktree_record(&ws, pid.as_str())?
        .ok_or("missing")?;
    assert_eq!(done.state, State::Removed);
    assert_eq!(done.revision, row.revision + 2);
    Ok(())
}

#[test]
fn merge_rejects_running_and_retries_active_conflict_but_teardown_cannot() -> Test {
    let temp = tempdir()?;
    let root = dunce::canonicalize(temp.path())?;
    let (kernel, pid, path) = retained_worktree_fixture(&root)?;
    let ws = repo_workspace(&root)?;
    let db = db_path(&root)?;
    let board = Blackboard::new(&db)?;
    let conn = rusqlite::Connection::open(&db)?;
    let oid = head_oid(&path)?.ok_or("HEAD")?;
    conn.execute_batch(
        "UPDATE goals SET state='ACTIVE'; UPDATE worktree_records SET state='running';",
    )?;
    conn.execute(
        "UPDATE processes SET kind='worker',snapshot_commit=?1",
        [&oid],
    )?;
    let claim = claims(&ws)?;
    let merge = || {
        kernel.merge_worker(
            &claim,
            &root,
            &Terminals::default(),
            MergeWorkerRequest {
                worker_process_id: pid.to_string(),
            },
        )
    };
    assert!(matches!(merge(), Err(E::Conflict(_))));
    conn.execute(
        "UPDATE worktree_records SET state='conflict_retained',snapshot_oid=?1",
        [&oid],
    )?;
    let row = board.get_worktree_record(&ws, pid.as_str())?.ok_or("row")?;
    assert!(matches!(
        kernel.teardown_worktree(&root, &ws, pid.as_str(), request(row.revision)),
        Err(E::Conflict(_))
    ));
    let audit = serde_json::to_value(kernel.worktree_ledger(&root, Duration::ZERO)?)?;
    assert_eq!(audit["items"][0]["can_teardown"], false);
    assert!(merge()?.worktree_removed);
    assert!(!path.exists());
    assert_eq!(
        board
            .get_worktree_record(&ws, pid.as_str())?
            .ok_or("row")?
            .state,
        State::Removed
    );
    Ok(())
}

#[test]
fn late_task_binding_rolls_back_with_error_and_preserves_ttl() -> Test {
    let temp = tempdir()?;
    let root = dunce::canonicalize(temp.path())?;
    let (kernel, pid, path) = retained_worktree_fixture(&root)?;
    let ws = repo_workspace(&root)?;
    let db = db_path(&root)?;
    let board = Blackboard::new(&db)?;
    let read = || board.get_worktree_record(&ws, pid.as_str());
    let row = read()?.ok_or("row")?;
    let conn = rusqlite::Connection::open(&db)?;
    conn.execute_batch("CREATE TRIGGER late_task AFTER UPDATE ON worktree_records WHEN NEW.state='tearing_down' BEGIN INSERT INTO tasks(task_id,title,prompt,status,worktree_id,created_at,updated_at) VALUES('late','late','late','RUNNING',NEW.worktree_id,'t','t'); END;")?;
    assert!(
        kernel
            .teardown_worktree(&root, &ws, pid.as_str(), request(row.revision))
            .is_err()
    );
    assert!(path.join("unpublished.txt").exists());
    let failed = read()?.ok_or("row")?;
    assert_eq!(failed.state, row.state);
    assert_eq!(failed.revision, row.revision + 2);
    assert!(failed.last_error.is_some());
    assert_eq!(failed.expires_at, row.expires_at);
    conn.execute_batch("DROP TRIGGER late_task; DELETE FROM tasks WHERE task_id='late';")?;
    kernel.teardown_worktree(&root, &ws, pid.as_str(), request(failed.revision))?;
    assert!(read()?.ok_or("row")?.last_error.is_none());
    Ok(())
}

#[test]
fn post_merge_errors_never_reopen_merge_admission() -> Test {
    use crate::kernel::{
        merge_arbiter::archive_merge_failure, worktree_arbiter::Action,
        worktree_archive::ArchiveContext,
    };
    use crate::worktrees::{MergeFailure, MergeState};
    let temp = tempdir()?;
    let root = dunce::canonicalize(temp.path())?;
    let (_kernel, pid, _) = retained_worktree_fixture(&root)?;
    let ws = repo_workspace(&root)?;
    let db = db_path(&root)?;
    let board = Blackboard::new(&db)?;
    let conn = rusqlite::Connection::open(&db)?;
    let ctx = ArchiveContext {
        repo_root: &root,
        db_path: &db,
        workspace_id: &ws,
        now_rfc3339: "2026-01-03T00:00:00.000Z",
        ttl_ms: 5000,
    };
    for (state, next) in [
        (
            MergeState::Merged {
                merged_oid: "a".repeat(40),
            },
            State::FailedRetained,
        ),
        (
            MergeState::AlreadyMerged {
                head: "b".repeat(40),
            },
            State::FailedRetained,
        ),
        (MergeState::HeadUnknown, State::Unresolved),
    ] {
        conn.execute_batch("UPDATE worktree_records SET state='merging',operation_id='merge-test',retained_at=NULL,expires_at=NULL,last_error=NULL;")?;
        let read = || board.get_worktree_record(&ws, pid.as_str());
        let before = read()?.ok_or("reservation")?;
        let failure = MergeFailure {
            state,
            source: E::Conflict("restore failed".into()),
        };
        let error = archive_merge_failure(&ctx, &before, failure);
        let after = read()?.ok_or("archive")?;
        assert_eq!(after.state, next, "{error}");
        assert_eq!(after.revision, before.revision + 1);
        assert_eq!(after.last_error, Some(error.to_string()));
        assert!(!Action::Merge.admits(after.state, false, true));
    }
    Ok(())
}
