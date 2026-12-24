use super::{WorktreeOwner, WorktreeRecordState as State, WorktreeReservation};
use crate::{Blackboard, BoardError};
use rusqlite::params;

type Test = Result<(), Box<dyn std::error::Error>>;
const NOW: &str = "2026-01-01T00:00:00.000Z";

fn insert(b: &Blackboard, id: &str, state: State) -> Test {
    b.conn.execute("INSERT INTO worktree_records(workspace_id,worktree_id,branch,state,created_at,updated_at) VALUES ('ws',?1,'lockbay/x',?2,?3,?3)",params![id,state.as_str(),NOW])?;
    Ok(())
}
#[test]
fn ownership_considers_task_paths_and_collisions() -> Test {
    let tmp = tempfile::tempdir()?;
    let b = Blackboard::new(&tmp.path().join("board.db"))?;
    insert(&b, "custom", State::Running)?;
    insert(&b, "orphan", State::Unresolved)?;
    b.conn.execute_batch("INSERT INTO tasks(task_id,title,prompt,worktree_id,worktree_path,created_at,updated_at) VALUES('task-a','t','p','proc-task','C:\\repo\\.lockbay\\worktrees\\bound','t','t');")?;
    let classify = |id| b.worktree_owner("ws", id).map(|r| r.0);
    assert_eq!(classify("custom")?, WorktreeOwner::KernelManaged);
    assert_eq!(classify("orphan")?, WorktreeOwner::Unresolved);
    assert_eq!(classify("bound")?, WorktreeOwner::TaskManaged);
    assert_eq!(classify("proc-task")?, WorktreeOwner::TaskManaged);
    assert_eq!(classify("proc-unknown")?, WorktreeOwner::Unknown);
    if cfg!(any(windows, target_os = "macos")) {
        assert_eq!(classify("CuStOm")?, WorktreeOwner::KernelManaged);
        assert_eq!(classify("BOUND")?, WorktreeOwner::TaskManaged);
    } else {
        assert_eq!(classify("CuStOm")?, WorktreeOwner::Unknown);
        assert_eq!(classify("BOUND")?, WorktreeOwner::Unknown);
        insert(&b, "CuStOm", State::Unresolved)?;
        assert_eq!(classify("CuStOm")?, WorktreeOwner::Unresolved);
        assert_eq!(classify("custom")?, WorktreeOwner::KernelManaged);
    }
    insert(&b, "bound", State::Removed)?;
    assert_eq!(classify("bound")?, WorktreeOwner::Unresolved);
    Ok(())
}
#[test]
fn reservations_are_atomic_replayable_and_exclusive() -> Test {
    let tmp = tempfile::tempdir()?;
    let b = Blackboard::new(&tmp.path().join("board.db"))?;
    insert(&b, "x", State::GcEligible)?;
    let row = b.get_worktree_record("ws", "x")?.ok_or("row")?;
    assert!(b.reserve_worktree(&row, "bad\n", NOW, |_| Ok(())).is_err());
    assert!(
        b.reserve_worktree(&row, "id", NOW, |_| Err(BoardError::Conflict(
            "blocked".into()
        )))
        .is_err()
    );
    let mut stale = row.clone();
    stale.revision = 2;
    assert!(b.reserve_worktree(&stale, "id", NOW, |_| Ok(())).is_err());
    let WorktreeReservation::Claimed(tearing) = b.reserve_worktree(&row, "id", NOW, |_| Ok(()))?
    else {
        return Err("expected reservation".into());
    };
    assert_eq!(tearing.revision, 2);
    assert_eq!(tearing.state, State::TearingDown);
    assert_eq!(
        b.reserve_worktree(&row, "id", NOW, |_| Ok(()))?,
        WorktreeReservation::Existing(tearing.clone())
    );
    assert!(b.reserve_worktree(&row, "other", NOW, |_| Ok(())).is_err());
    assert!(
        b.reserve_worktree_merge(&tearing, "other", NOW, |_| Ok(()))
            .is_err()
    );
    b.conn
        .execute_batch("UPDATE worktree_records SET state='removed',revision=3;")?;
    assert!(
        matches!(b.reserve_worktree(&row, "id", NOW, |_| Ok(()))?, WorktreeReservation::Existing(rec) if rec.revision==3)
    );
    assert!(b.reserve_worktree(&row, "other", NOW, |_| Ok(())).is_err());
    Ok(())
}

#[test]
fn concurrent_clicks_return_only_one_claim() -> Test {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("board.db");
    let board = Blackboard::new(&path)?;
    insert(&board, "same", State::GcEligible)?;
    let row = board.get_worktree_record("ws", "same")?.ok_or("missing")?;
    let start = std::sync::Barrier::new(2);
    let outcomes = std::thread::scope(|scope| {
        let run = || -> Result<bool, BoardError> {
            let conn = Blackboard::new(&path)?;
            start.wait();
            Ok(matches!(
                conn.reserve_worktree(&row, "same", NOW, |_| Ok(()))?,
                WorktreeReservation::Claimed(_)
            ))
        };
        let thread = scope.spawn(run);
        (run(), thread.join())
    });
    assert_ne!(outcomes.0?, outcomes.1.map_err(|_| "worker panic")??);
    Ok(())
}
