use super::{Fixture, Test, merge_failure::finish_worker, reconcile::row, trees};
use crate::{
    ArtifactError,
    kernel::{
        MergeWorkerRequest, MergeWorkerResponse, ProcessClaims, TeardownRequest,
        child_finish::freeze_worker_snapshot,
        worktree_archive::{head_oid, record_worker_spawned},
    },
    worktrees::Worktree,
};
use lockbay_core::ProcessKind;
use lockbay_store::WorktreeRecordState as State;
use std::{fs, sync::Barrier, thread};

struct Candidate<'a> {
    f: &'a Fixture,
    id: &'static str,
    claims: ProcessClaims,
    tree: Worktree,
    patch: String,
    oid: String,
    revision: u64,
}

impl<'a> Candidate<'a> {
    fn prepare(f: &'a Fixture, id: &'static str) -> Test<Self> {
        let claims = f.start_root()?.claims;
        let tree = trees::create(f, id)?;
        let session = f.start_child(id, ProcessKind::Worker)?;
        record_worker_spawned(&f.db, &f.ws, f.goal.as_str(), id, tree.planned_path())?;
        fs::write(tree.planned_path().join("shared.txt"), format!("{id}\n"))?;
        let oid = freeze_worker_snapshot(&f.repo, &session.1.proc_id)?;
        let ready = finish_worker(f, session, &oid)?;
        assert_eq!(ready.state, State::SnapshotReady);
        let patch = tree.diff()?.diff;
        assert!(patch.contains(&format!("+{id}")), "{patch}");
        Ok(Self {
            f,
            id,
            claims,
            tree,
            patch,
            oid,
            revision: ready.revision,
        })
    }

    fn merge(&self) -> crate::artifacts::Result<MergeWorkerResponse> {
        self.f.kernel.merge_worker(
            &self.claims,
            &self.f.repo,
            &Default::default(),
            MergeWorkerRequest {
                worker_process_id: self.id.into(),
            },
        )
    }
}

fn race(a: &Candidate<'_>, b: &Candidate<'_>) -> Test<(MergeWorkerResponse, MergeWorkerResponse)> {
    let start = Barrier::new(3);
    let held = a.f.kernel.inner.lock_worktree_arbiter()?;
    thread::scope(|scope| {
        let one = scope.spawn(|| {
            start.wait();
            a.merge()
        });
        let two = scope.spawn(|| {
            start.wait();
            b.merge()
        });
        start.wait();
        let blocked = !one.is_finished() && !two.is_finished();
        drop(held);
        assert!(blocked);
        Ok((
            one.join().map_err(|_| "first merge")??,
            two.join().map_err(|_| "second merge")??,
        ))
    })
}

fn teardown_after_goal_exit(loser: &Candidate<'_>) -> Test {
    let f = loser.f;
    let before = row(f, loser.id)?;
    let teardown = || {
        f.kernel.teardown_worktree(
            &f.repo,
            &f.ws,
            loser.id,
            TeardownRequest {
                expected_revision: before.revision,
                operation_id: "manual".into(),
            },
        )
    };
    let active = teardown();
    assert!(
        matches!(active, Err(ArtifactError::Conflict(ref msg)) if msg.contains("conflict_retained")),
        "{active:?}"
    );
    assert_eq!(row(f, loser.id)?, before);
    assert_eq!(loser.tree.diff()?.diff, loser.patch);
    let live = f
        .kernel
        .inner
        .roots
        .lock()
        .map_err(|_| "root lock")?
        .remove(&f.goal)
        .ok_or("root")?;
    live.lock().map_err(|_| "live root lock")?.kill_tree();
    f.kernel.sweep_orphans_body(&f.repo, &f.ws)?;
    assert!(
        f.board()?
            .get_goal(&f.goal)?
            .ok_or("goal")?
            .state
            .is_terminal()
    );
    assert_eq!(row(f, loser.id)?, before);
    let done = teardown()?;
    assert_eq!(done.state, "removed");
    assert_eq!(done.revision, before.revision + 2);
    assert!(!done.already_removed);
    assert!(!loser.tree.planned_path().try_exists()?);
    let replay = teardown()?;
    assert!(replay.already_removed);
    assert_eq!(replay.revision, done.revision);
    Ok(())
}

#[test]
fn two_goals_serialize_merges_and_retain_the_losing_diff_until_terminal_teardown() -> Test {
    let f = trees::repository()?;
    let second = f.second_goal()?;
    let base = head_oid(&f.repo)?.ok_or("initial HEAD")?;
    // Distinct goals prevent the per-goal cleanup lock from serializing the two calls.
    let a = Candidate::prepare(&f, "proc-left")?;
    let b = Candidate::prepare(&second, "proc-right")?;
    assert_eq!(f.runner.spawned_count(), 4);
    assert_eq!(f.runner.active_count(), 2);
    assert_eq!(head_oid(&f.repo)?.as_deref(), Some(base.as_str()));
    let conn = rusqlite::Connection::open(&f.db)?;
    conn.execute_batch(
        "CREATE TABLE trace(worker TEXT, state TEXT);
        CREATE TRIGGER record_step AFTER UPDATE OF state ON worktree_records
        BEGIN INSERT INTO trace VALUES(NEW.worktree_id,NEW.state); END;",
    )?;
    let (left, right) = race(&a, &b)?;
    let (winner, merged, loser, conflict) = if left.merged {
        (&a, left, &b, right)
    } else {
        (&b, right, &a, left)
    };
    assert!(merged.merged && merged.worktree_removed && merged.conflicts.is_empty());
    assert_eq!(merged.worker_process_id, winner.id);
    assert!(!conflict.merged && !conflict.worktree_removed && conflict.merge_commit.is_none());
    assert_eq!(conflict.worker_process_id, loser.id);
    assert_eq!(conflict.conflicts, ["shared.txt"]);
    let steps = conn
        .prepare("SELECT worker, state FROM trace ORDER BY rowid")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        steps
            .iter()
            .map(|(id, state)| (id.as_str(), state.as_str()))
            .collect::<Vec<_>>(),
        [
            (winner.id, "merging"),
            (winner.id, "merged"),
            (winner.id, "tearing_down"),
            (winner.id, "removed"),
            (loser.id, "merging"),
            (loser.id, "conflict_retained"),
        ]
    );
    let head = head_oid(&f.repo)?.ok_or("merged HEAD")?;
    assert_ne!(head, base);
    assert_eq!(merged.merge_commit.as_deref(), Some(head.as_str()));
    assert!(!f.repo.join(".git/MERGE_HEAD").try_exists()?);
    assert_eq!(
        fs::read_to_string(f.repo.join("shared.txt"))?.trim_end(),
        winner.id
    );
    assert!(!winner.tree.planned_path().try_exists()?);
    let removed = row(&f, winner.id)?;
    assert_eq!(
        (removed.state, removed.revision),
        (State::Removed, winner.revision + 4)
    );
    assert_eq!(removed.snapshot_oid.as_deref(), Some(winner.oid.as_str()));
    let kept = row(&f, loser.id)?;
    assert_eq!(
        (kept.state, kept.revision),
        (State::ConflictRetained, loser.revision + 2)
    );
    assert_eq!(kept.reason.as_deref(), Some("merge_conflict"));
    assert_eq!(kept.snapshot_oid.as_deref(), Some(loser.oid.as_str()));
    assert_eq!(head_oid(loser.tree.planned_path())?, kept.snapshot_oid);
    assert_ne!(kept.operation_id, removed.operation_id);
    teardown_after_goal_exit(loser)?;
    assert_eq!(head_oid(&f.repo)?.as_deref(), Some(head.as_str()));
    Ok(())
}

#[test]
fn late_ownership_change_after_head_advances_cannot_merge_the_snapshot_twice() -> Test {
    let f = trees::repository()?;
    let worker = Candidate::prepare(&f, "proc-late")?;
    let base = head_oid(&f.repo)?.ok_or("base")?;
    let conn = rusqlite::Connection::open(&f.db)?;
    conn.execute_batch(
        "CREATE TRIGGER late_claim AFTER UPDATE OF state ON worktree_records
         WHEN NEW.state='tearing_down' BEGIN
         INSERT INTO tasks(task_id,title,prompt,status,worktree_id,created_at,updated_at)
         VALUES('late','t','p','RUNNING',NEW.worktree_id,'t','t'); END;",
    )?;
    let err = worker.merge().err().ok_or("cleanup succeeded")?;
    assert!(
        err.to_string().contains("cleanup reservation changed"),
        "{err}"
    );
    let advanced = head_oid(&f.repo)?.ok_or("HEAD")?;
    assert_ne!(advanced, base);
    assert_eq!(
        fs::read_to_string(f.repo.join("shared.txt"))?.trim_end(),
        worker.id
    );
    let retained = row(&f, worker.id)?;
    assert_eq!(retained.state, State::FailedRetained);
    assert_eq!(retained.last_error, Some(err.to_string()));
    assert_eq!(worker.tree.diff()?.diff, worker.patch);
    conn.execute_batch("DROP TRIGGER late_claim; DELETE FROM tasks WHERE task_id='late';")?;
    assert!(
        matches!(worker.merge(), Err(ArtifactError::Conflict(s)) if s.contains("unavailable for merge"))
    );
    assert_eq!(head_oid(&f.repo)?.as_deref(), Some(advanced.as_str()));
    assert_eq!(row(&f, worker.id)?, retained);
    Ok(())
}
