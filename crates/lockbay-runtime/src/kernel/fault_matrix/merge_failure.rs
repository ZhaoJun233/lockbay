use super::{DUE, Fixture, NOW, Test, live::Session, reconcile::row};
use crate::{
    ArtifactError,
    kernel::{
        MergeWorkerRequest,
        child_monitor::ChildMeta,
        child_settlement::finish_child,
        merge_arbiter::archive_merge_failure,
        worktree_arbiter::{Action, WorktreeProvisioner, admitted},
        worktree_archive::{
            ArchiveContext, WorktreeKey, mark_worktree_merged_removed, mark_worktree_running,
            mark_worktree_snapshot_ready,
        },
    },
    worktrees::{MergeFailure, MergeState},
};
use lockbay_core::{DriverEvent, EndReason, PermissionMode, ProcessKind, ProcessState};
use lockbay_store::{BoardError, WorktreeRecord, WorktreeRecordState as State};
use std::fs;

pub(super) fn finish_worker(
    f: &Fixture,
    (mut worker, meta): (Session, ChildMeta),
    oid: &str,
) -> Test<WorktreeRecord> {
    let board = f.board()?;
    let key = WorktreeKey {
        workspace_id: &f.ws,
        worktree_id: meta.proc_id.as_str(),
    };
    mark_worktree_running(&board, key, NOW)?;
    let events = worker
        .pipeline
        .finish(EndReason::ProcessExited { exit_code: Some(0) })?;
    assert!(matches!(events.as_slice(), [DriverEvent::Completed { .. }]));
    let inner = &f.kernel.inner;
    let live = inner.children.remove(&meta.proc_id).ok_or("live worker")?;
    live.lock().map_err(|_| "worker lock")?.kill_tree();
    assert!(inner.tokens.revoke_process(&meta.proc_id));
    inner.coord.forget_process(&meta.proc_id);
    let ready = mark_worktree_snapshot_ready(&board, key, oid, NOW)?;
    drop(board);
    finish_child(
        inner,
        &meta,
        ProcessState::Completed,
        "done".into(),
        Some(oid.into()),
    );
    assert_eq!(
        f.board()?
            .get_process(&meta.proc_id)?
            .ok_or("worker")?
            .state,
        ProcessState::Reaped
    );
    Ok(ready)
}

#[test]
fn advanced_head_with_restore_or_cleanup_fault_never_reopens_merge_admission() -> Test {
    let f = Fixture::new(PermissionMode::Auto, Default::default())?;
    let claims = f.start_root()?.claims;
    let ctx = ArchiveContext {
        repo_root: &f.repo,
        db_path: &f.db,
        workspace_id: &f.ws,
        now_rfc3339: NOW,
        ttl_ms: 1000,
    };
    let oid = "b".repeat(40);
    for (id, failure) in [
        (
            "proc-restore",
            Some(MergeState::Merged {
                merged_oid: "c".repeat(40),
            }),
        ),
        (
            "proc-recovery",
            Some(MergeState::AlreadyMerged {
                head: "d".repeat(40),
            }),
        ),
        ("proc-cleanup", None),
    ] {
        let path = f.repo.join(".lockbay/worktrees").join(id);
        fs::create_dir_all(&path)?;
        let diff = path.join("diff");
        fs::write(&diff, id)?;
        let ready = finish_worker(&f, f.start_child(id, ProcessKind::Worker)?, &oid)?;
        let guard = WorktreeProvisioner::acquire(&f.kernel, &f.repo, &f.ws, Some(1))?;
        let board = f.board()?;
        assert!(admitted(&board, &f.repo, &ready, Action::Merge)?);
        let reservation = board.reserve_worktree_merge(&ready, "merge", NOW, |_| Ok(()))?;
        drop(board);
        let (error, reason, steps) = match failure {
            Some(state) => {
                let failure = MergeFailure {
                    state,
                    source: ArtifactError::Conflict("restore fault".into()),
                };
                (
                    archive_merge_failure(&ctx, &reservation, failure),
                    "merged_restore_failed",
                    1,
                )
            }
            None => {
                // No Git registration exists in this fixture, so cleanup must fail closed.
                let err = mark_worktree_merged_removed(&ctx, &reservation, "merged")
                    .err()
                    .ok_or("unsafe cleanup succeeded")?;
                assert!(err.to_string().contains("layout mismatch"), "{err}");
                (err, "merged", 3)
            }
        };
        drop(guard);
        let failed = row(&f, id)?;
        assert_eq!(failed.state, State::FailedRetained);
        assert_eq!(failed.last_error, Some(error.to_string()));
        assert_eq!(failed.reason.as_deref(), Some(reason));
        assert_eq!(failed.operation_id, reservation.operation_id);
        assert_eq!(failed.revision, reservation.revision + steps);
        assert_eq!(failed.expires_at.as_deref(), Some(DUE));
        assert_eq!(failed.snapshot_oid.as_deref(), Some(oid.as_str()));
        let result = f.kernel.merge_worker(
            &claims,
            &f.repo,
            &Default::default(),
            MergeWorkerRequest {
                worker_process_id: id.into(),
            },
        );
        assert!(
            matches!(result, Err(ArtifactError::Conflict(ref s)) if s.contains("unavailable for merge")),
            "{result:?}"
        );
        assert!(matches!(
            f.board()?
                .reserve_worktree_merge(&ready, "retry", DUE, |_| Ok(())),
            Err(BoardError::Conflict(_))
        ));
        assert_eq!(row(&f, id)?, failed);
        assert_eq!(fs::read_to_string(diff)?, id);
    }
    Ok(())
}
