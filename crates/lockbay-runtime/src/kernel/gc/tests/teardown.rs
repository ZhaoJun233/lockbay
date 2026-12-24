use super::*;
use crate::kernel::{TeardownRequest, WorktreeOwner, worktree_arbiter::Action};
use crate::worktrees::Worktree;
use lockbay_store::{Blackboard, WorktreeRecordState as State};

type Test = std::result::Result<(), Box<dyn std::error::Error>>;
fn req(rev: u64, op: &str) -> TeardownRequest {
    TeardownRequest {
        expected_revision: rev,
        operation_id: op.to_owned(),
    }
}

#[test]
fn all_states_admission_matrix() {
    use State::*;
    for (state, merge, manual, gc) in [
        (Prepared, false, false, false),
        (Running, false, false, false),
        (SnapshotReady, true, false, false),
        (Merging, false, false, false),
        (Merged, false, false, false),
        (TearingDown, false, false, false),
        (FailedRetained, false, true, true),
        (CrashRetained, false, true, true),
        (CancelledRetained, false, true, true),
        (ConflictRetained, true, false, true),
        (GcEligible, false, true, true),
        (Removed, false, false, false),
        (Unresolved, false, false, false),
    ] {
        assert_eq!(Action::Merge.admits(state, false, true), merge, "{state:?}");
        assert!(!Action::Merge.admits(state, true, true));
        assert_eq!(
            Action::Manual.admits(state, false, true),
            manual,
            "{state:?}"
        );
        assert_eq!(
            Action::Manual.admits(state, true, false),
            manual || state == ConflictRetained
        );
        assert_eq!(Action::Gc.admits(state, false, true), gc, "{state:?}");
        assert_eq!(Action::Gc.admits(state, true, false), state == GcEligible);
    }
}

#[test]
fn ownership_audit_teardown_and_replay() -> Test {
    let temp = tempdir()?;
    let root = dunce::canonicalize(temp.path())?;
    let (kernel, pid, path) = retained_worktree_fixture(&root)?;
    let id = pid.as_str();
    let ws = repo_workspace(&root)?;
    kernel.inner.bind_workspace_lease(&ws, 1, &root)?;
    assert_eq!(
        kernel.classify_worktree_owner(&ws, id)?,
        WorktreeOwner::KernelManaged
    );
    #[cfg(windows)]
    assert_eq!(
        kernel.classify_worktree_owner(&ws, &id.to_ascii_uppercase())?,
        WorktreeOwner::KernelManaged
    );
    let db = db_path(&root)?;
    let conn = rusqlite::Connection::open(&db)?;
    conn.execute_batch("INSERT INTO tasks(task_id,title,prompt,worktree_id,created_at,updated_at) VALUES ('task-test','t','p','proc-task','t','t'); INSERT INTO worktree_records(workspace_id,worktree_id,branch,state,created_at,updated_at) SELECT workspace_id,'unowned','lockbay/unowned','unresolved',created_at,updated_at FROM worktree_records;")?;
    for (candidate, owner) in [
        ("proc-task", WorktreeOwner::TaskManaged),
        ("unowned", WorktreeOwner::Unresolved),
        ("proc-other", WorktreeOwner::Unknown),
    ] {
        assert_eq!(kernel.classify_worktree_owner(&ws, candidate)?, owner);
        assert!(matches!(
            kernel.teardown_worktree(&root, &ws, candidate, req(1, "one")),
            Err(E::Conflict(_))
        ));
    }
    let audit = || -> Result<serde_json::Value> {
        Ok(
            serde_json::to_value(kernel.worktree_ledger(&root, Duration::ZERO)?)
                .map_err(std::io::Error::other)?["items"][0]
                .clone(),
        )
    };
    let before = audit()?;
    assert_eq!(before["can_merge"], false);
    assert_eq!(before["can_teardown"], true);
    assert_eq!(before["state"], "failed_retained");
    assert_eq!(before["reason"], "fixture");
    let rev = before["revision"].as_u64().ok_or("revision")?;
    assert!(matches!(
        kernel.teardown_worktree(&root, &ws, id, req(rev - 1, "one")),
        Err(E::Conflict(_))
    ));
    assert!(path.exists());
    let done = kernel.teardown_worktree(&root, &ws, id, req(rev, "one"))?;
    assert_eq!(done.revision, rev + 2);
    assert!(!done.already_removed);
    assert_eq!(done.state, "removed");
    assert!(!path.exists());
    let replay = kernel.teardown_worktree(&root, &ws, id, req(rev, "one"))?;
    assert!(replay.already_removed);
    assert_eq!(replay.revision, done.revision);
    assert!(matches!(
        kernel.teardown_worktree(&root, &ws, id, req(done.revision, "other")),
        Err(E::Conflict(_))
    ));
    assert_eq!(audit()?["can_teardown"], false);
    Ok(())
}

#[test]
fn crash_after_git_before_tombstone_requires_matching_operation() -> Test {
    let temp = tempdir()?;
    let root = dunce::canonicalize(temp.path())?;
    let (kernel, pid, path) = retained_worktree_fixture(&root)?;
    let ws = repo_workspace(&root)?;
    let id = pid.as_str();
    let board = Blackboard::new(&db_path(&root)?)?;
    let row = board.get_worktree_record(&ws, id)?.ok_or("row")?;
    let lockbay_store::worktree_records::WorktreeReservation::Claimed(reserved) =
        board.reserve_worktree(&row, "crash", &row.updated_at, |_| Ok(()))?
    else {
        return Err("not reserved".into());
    };
    assert!(
        kernel
            .teardown_worktree(&root, &ws, id, req(row.revision, "crash"))
            .is_err()
    );
    assert!(path.exists());
    Worktree::locate(&root, pid.as_safe_id())?.remove_for_retry()?;
    assert!(!path.exists());
    assert!(
        kernel
            .teardown_worktree(&root, &ws, id, req(reserved.revision, "other"))
            .is_err()
    );
    let done = kernel.teardown_worktree(&root, &ws, id, req(row.revision, "crash"))?;
    assert_eq!(done.state, "removed");
    assert_eq!(done.revision, reserved.revision + 1);
    assert!(
        kernel
            .teardown_worktree(&root, &ws, id, req(row.revision, "crash"))?
            .already_removed
    );
    Ok(())
}

#[test]
fn unsafe_worktree_is_never_force_removed() -> Test {
    let temp = tempdir()?;
    let root = dunce::canonicalize(temp.path())?;
    let (kernel, pid, path) = retained_worktree_fixture(&root)?;
    let ws = repo_workspace(&root)?;
    let id = pid.as_str();
    let row = Blackboard::new(&db_path(&root)?)?
        .get_worktree_record(&ws, id)?
        .ok_or("row")?;
    fs::write(
        root.join(format!(".lockbay/env-links/{id}.json")),
        "invalid",
    )?;
    assert!(
        kernel
            .teardown_worktree(&root, &ws, id, req(row.revision, "unsafe"))
            .is_err()
    );
    assert!(
        kernel
            .gc_worktrees_at(&root, Duration::ZERO, "2026-01-02T00:00:00Z")
            .is_err()
    );
    assert!(path.join("unpublished.txt").exists());
    assert_eq!(
        Blackboard::new(&db_path(&root)?)?.get_worktree_record(&ws, id)?,
        Some(row)
    );
    Ok(())
}

#[test]
fn request_and_lease_fail_closed() -> Test {
    assert!(
        serde_json::from_str::<TeardownRequest>(
            r#"{"expected_revision":1,"operation_id":"ok","extra":0}"#
        )
        .is_err()
    );
    let temp = tempdir()?;
    let root = dunce::canonicalize(temp.path())?;
    let (kernel, pid, path) = retained_worktree_fixture(&root)?;
    let ws = repo_workspace(&root)?;
    let terminals = crate::manual::Terminals::default();
    for op in ["", "\n", "\u{7f}", "中文", &"x".repeat(129)] {
        assert!(matches!(
            kernel.prepare_worktree_teardown(&root, &terminals, pid.as_safe_id(), req(1, op)),
            Err(E::Invalid(_))
        ));
    }
    kernel.invalidate_workspace_reconcile(&ws);
    assert!(matches!(
        kernel.prepare_worktree_teardown(&root, &terminals, pid.as_safe_id(), req(2, "ok")),
        Err(E::Conflict(_))
    ));
    assert!(kernel.gc_worktrees(&root, Duration::ZERO).is_err());
    assert!(path.exists());
    Ok(())
}
