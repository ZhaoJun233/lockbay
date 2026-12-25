use super::{
    BEFORE, DUE, Fixture, NOW, Test,
    reconcile::{crash_worker, exec_state, reconcile_at, restarted, row},
    trees,
};
use crate::{
    ArtifactError,
    kernel::{
        TeardownRequest,
        runner::{
            ExecRecordLifecycle, OsIdentityToken, ProcessIdentityVerifier, VerifyTerminateOutcome,
        },
        worktree_archive::{WorktreeKey, mark_worktree_running},
    },
};
use lockbay_core::{PermissionMode, ProcessKind};
use lockbay_store::{NewProcessExec, ProcessExecState, WorktreeRecordState as State};
use std::{
    fs,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

struct Exited(OsIdentityToken, AtomicUsize);

impl ProcessIdentityVerifier for Exited {
    fn capture(&self, _: u32) -> crate::artifacts::Result<OsIdentityToken> {
        panic!("unexpected capture")
    }
    fn verify_and_terminate(&self, expected: &OsIdentityToken) -> VerifyTerminateOutcome {
        assert_eq!(expected, &self.0);
        self.1.fetch_add(1, Ordering::SeqCst);
        VerifyTerminateOutcome::AlreadyExited
    }
}

fn seed(f: &Fixture) -> Test<Exited> {
    f.create_running(&f.process(f.root.as_str(), ProcessKind::Root)?)?;
    let id = "proc-launching";
    f.create_running(&f.process(id, ProcessKind::Worker)?)?;
    let board = f.board()?;
    mark_worktree_running(
        &board,
        WorktreeKey {
            workspace_id: &f.ws,
            worktree_id: id,
        },
        NOW,
    )?;
    let rec = ExecRecordLifecycle::begin_exec_launch(
        &board,
        &NewProcessExec {
            process_id: id.into(),
            generation: 1,
            exec_seq: 1,
            instance_id: "lost".into(),
            created_at: NOW.into(),
            updated_at: NOW.into(),
        },
    )?;
    assert_eq!(rec.state, ProcessExecState::Launching);
    assert!(rec.os_pid.is_none() && rec.pid_start_token.is_none());
    Ok(Exited(crash_worker(f, "proc-active")?, AtomicUsize::new(0)))
}

fn restart_twice(f: &Fixture) -> Test<crate::kernel::AgentOsKernel> {
    let verifier = seed(f)?;
    let first = restarted(f)?;
    let report = reconcile_at(f, &first, &verifier, NOW)?;
    assert_eq!(
        (
            report.launching_cleaned,
            report.reconciled_exited,
            report.retained_worktrees
        ),
        (1, 1, 2)
    );
    assert_eq!(verifier.1.load(Ordering::SeqCst), 1);
    let kept = [row(f, "proc-launching")?, row(f, "proc-active")?];
    for tree in &kept {
        assert_eq!(
            exec_state(f, &tree.worktree_id)?,
            ProcessExecState::Reconciled
        );
        assert_eq!(tree.state, State::CrashRetained);
        assert_eq!(tree.retained_at.as_deref(), Some(NOW));
        assert_eq!(tree.expires_at.as_deref(), Some(DUE));
    }
    let second = restarted(f)?;
    second.inner.bind_workspace_lease(&f.ws, 3, &f.repo)?;
    let next = reconcile_at(f, &second, &verifier, BEFORE)?;
    assert_eq!(next, Default::default());
    assert_eq!(second.sweep_orphans_body(&f.repo, &f.ws)?, 3);
    second
        .inner
        .reconcile_gate
        .reconcile_once(&f.ws, 3, || Ok(()))?;
    assert_eq!(
        second
            .gc_worktrees_at(&f.repo, Duration::ZERO, BEFORE)?
            .worktrees_removed,
        0
    );
    assert_eq!(verifier.1.load(Ordering::SeqCst), 1);
    for tree in &kept {
        assert_eq!(row(f, &tree.worktree_id)?, *tree);
    }
    Ok(second)
}

#[test]
fn launching_and_active_keep_first_ttl_across_restarts_and_gc_at_equality() -> Test {
    let f = trees::repository()?;
    let ids = ["proc-active", "proc-launching"];
    for id in ids {
        let tree = trees::create(&f, id)?;
        fs::write(tree.planned_path().join("sentinel"), id)?;
    }
    let second = restart_twice(&f)?;
    for id in ids {
        let marker = f.repo.join(".lockbay/worktrees").join(id).join("sentinel");
        assert_eq!(fs::read_to_string(marker)?, id);
    }
    assert_eq!(
        f.board()?
            .list_expired_retained_worktrees(&f.ws, BEFORE)?
            .len(),
        0
    );
    assert_eq!(
        f.board()?
            .list_expired_retained_worktrees(&f.ws, DUE)?
            .len(),
        2
    );
    let gc = || second.gc_worktrees_at(&f.repo, Duration::from_secs(90), DUE);
    assert_eq!(gc()?.worktrees_removed, 2);
    for id in ids {
        let done = row(&f, id)?;
        assert_eq!(done.state, State::Removed);
        assert_eq!(done.retained_at.as_deref(), Some(NOW));
        assert_eq!(done.expires_at.as_deref(), Some(DUE));
        assert!(!f.repo.join(".lockbay/worktrees").join(id).try_exists()?);
        assert!(!crate::worktrees::Worktree::has_owned_artifact(
            &f.repo,
            &id.parse()?
        )?);
    }
    assert_eq!(gc()?.worktrees_removed, 0);
    Ok(())
}

#[test]
fn ambiguous_ownership_and_unreadable_ledger_preserve_due_worktrees() -> Test {
    let f = Fixture::new(PermissionMode::Auto, Default::default())?;
    let second = restart_twice(&f)?;
    let active = row(&f, "proc-active")?;
    let marker = f.repo.join(".lockbay/worktrees/proc-active/diff");
    let conn = rusqlite::Connection::open(&f.db)?;
    conn.execute_batch(
        "INSERT INTO tasks(task_id,title,prompt,status,worktree_id,created_at,updated_at)
        VALUES('late','t','p','RUNNING','proc-active','t','t');",
    )?;
    let gc = || second.gc_worktrees_at(&f.repo, Duration::from_secs(90), DUE);
    let err = gc().err().ok_or("ambiguous owner accepted")?;
    assert!(
        matches!(err, ArtifactError::Conflict(ref s) if s.contains("ambiguous task ownership")),
        "{err}"
    );
    assert_eq!(row(&f, &active.worktree_id)?, active);
    assert_eq!(fs::read_to_string(&marker)?, "proc-active");
    let teardown = || {
        second.teardown_worktree(
            &f.repo,
            &f.ws,
            &active.worktree_id,
            TeardownRequest {
                expected_revision: active.revision,
                operation_id: "manual".into(),
            },
        )
    };
    assert!(matches!(teardown(), Err(ArtifactError::Conflict(s)) if s.contains("Unresolved")));
    conn.execute_batch("DROP TABLE worktree_records;")?;
    assert!(gc().is_err());
    assert!(teardown().is_err());
    assert!(
        second
            .classify_worktree_owner(&f.ws, &active.worktree_id)
            .is_err()
    );
    assert_eq!(fs::read_to_string(marker)?, "proc-active");
    Ok(())
}
