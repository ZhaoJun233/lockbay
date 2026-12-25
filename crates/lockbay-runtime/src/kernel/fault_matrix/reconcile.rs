use super::{BEFORE, DUE, Fixture, NOW, Test};
use crate::{
    ArtifactError,
    kernel::{
        AgentOsKernel, ReconcileReport, TeardownRequest, WorktreeOwner,
        runner::{
            OsIdentityToken, PlatformFingerprint, ProcessIdentityVerifier, ReconcileAction,
            ReconcileContext, VerifyTerminateOutcome, in_memory::MockDriver,
            reconcile_workspace_execs,
        },
        worktree_archive::{WorktreeKey, mark_worktree_running},
    },
};
use lockbay_core::{PermissionMode, ProcessKind};
use lockbay_store::{
    ExecRecordKey, ProcessExecState, WorktreeRecord, WorktreeRecordState as State,
};
use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

pub(super) fn restarted(f: &Fixture) -> Test<AgentOsKernel> {
    let mut kernel = AgentOsKernel::new(f.kernel.inner.data_dir.clone(), 0, None);
    Arc::get_mut(&mut kernel.inner)
        .ok_or("shared restart")?
        .runner = f.runner.clone();
    assert_ne!(
        f.kernel.inner.daemon_instance_id,
        kernel.inner.daemon_instance_id
    );
    Ok(kernel)
}

pub(super) fn row(f: &Fixture, id: &str) -> Test<WorktreeRecord> {
    f.board()?
        .get_worktree_record(&f.ws, id)?
        .ok_or_else(|| format!("missing tree {id}").into())
}

pub(super) fn exec_state(f: &Fixture, id: &str) -> Test<ProcessExecState> {
    Ok(f.board()?
        .get_process_exec(&ExecRecordKey {
            process_id: id.into(),
            generation: 1,
            exec_seq: 1,
        })?
        .ok_or("missing exec")?
        .state)
}

pub(super) fn crash_worker(f: &Fixture, id: &str) -> Test<OsIdentityToken> {
    let worker = f.process(id, ProcessKind::Worker)?;
    let path = f.repo.join(".lockbay/worktrees").join(id);
    fs::create_dir_all(&path)?;
    fs::write(path.join("diff"), id)?;
    f.create_running(&worker)?;
    let board = f.board()?;
    let key = WorktreeKey {
        workspace_id: &f.ws,
        worktree_id: id,
    };
    mark_worktree_running(&board, key, NOW)?;
    let (launch, _) = f.launch(&worker, 1, Arc::new(MockDriver::new()))?;
    assert_eq!(exec_state(f, id)?, ProcessExecState::Active);
    // Lose the handle before attaching ExecRecordGuard, as with a daemon crash.
    launch
        .exec
        .identity_token()?
        .ok_or_else(|| "missing mock identity".into())
}

pub(super) fn reconcile_at(
    f: &Fixture,
    kernel: &AgentOsKernel,
    verifier: &dyn ProcessIdentityVerifier,
    now: &str,
) -> Test<ReconcileReport> {
    let board = f.board()?;
    Ok(reconcile_workspace_execs(
        &board,
        &ReconcileContext {
            workspace_id: &f.ws,
            current_daemon_instance_id: &kernel.inner.daemon_instance_id,
            now_rfc3339: now,
            worktree_ttl_ms: 1000,
            trusted_store: &kernel.inner.trusted_execs,
            verifier,
            live_exec_keys: &kernel.live_exec_keys()?,
        },
    )?)
}

struct Identity {
    actual: OsIdentityToken,
    checks: AtomicUsize,
    kills: AtomicUsize,
}

impl ProcessIdentityVerifier for Identity {
    fn capture(&self, _: u32) -> crate::artifacts::Result<OsIdentityToken> {
        panic!("reconciliation cannot establish authority from a bare pid")
    }
    fn verify_and_terminate(&self, expected: &OsIdentityToken) -> VerifyTerminateOutcome {
        self.checks.fetch_add(1, Ordering::SeqCst);
        if expected == &self.actual {
            self.kills.fetch_add(1, Ordering::SeqCst);
            return VerifyTerminateOutcome::Terminated {
                partial_cleanup: false,
                detail: None,
            };
        }
        VerifyTerminateOutcome::RefusedUnresolved {
            reason: "reused pid".into(),
        }
    }
}

fn linux(pid: u32, boot: &str) -> OsIdentityToken {
    OsIdentityToken::new(
        pid,
        PlatformFingerprint::Linux {
            boot_id: boot.into(),
            pid_ns: "pid:[1]".into(),
            start_time_ticks: "77".into(),
        },
    )
}

#[test]
fn missing_mismatched_or_cross_boot_identity_never_kills_or_expires_the_tree() -> Test {
    for (fault, reason) in [
        ("missing", "missing_os_identity"),
        ("mismatch", "trusted_exec_record_missing_or_mismatch"),
        ("reboot", "reused pid"),
    ] {
        let f = Fixture::new(PermissionMode::Auto, Default::default())?;
        f.create_running(&f.process(f.root.as_str(), ProcessKind::Root)?)?;
        let id = "proc-crash";
        let token = crash_worker(&f, id)?;
        let kernel = restarted(&f)?;
        let conn = rusqlite::Connection::open(&f.db)?;
        let actual = match fault {
            "missing" => {
                conn.execute(
                    "UPDATE process_execs SET os_pid=NULL,pid_start_token=NULL",
                    [],
                )?;
                token
            }
            "mismatch" => {
                conn.execute("UPDATE process_execs SET pid_start_token='other'", [])?;
                token
            }
            _ => {
                let store = &kernel.inner.trusted_execs;
                let mut record = store
                    .list_workspace_records(&f.ws)?
                    .pop()
                    .ok_or("no record")?;
                let old = linux(token.os_pid, "earlier-boot");
                record.platform_fingerprint = old.platform_fingerprint;
                record.pid_start_token = old.pid_start_token;
                store.record_active(&record)?;
                conn.execute(
                    "UPDATE process_execs SET pid_start_token=?1",
                    [&record.pid_start_token],
                )?;
                linux(token.os_pid, "current-boot")
            }
        };
        let verifier = Identity {
            actual,
            checks: AtomicUsize::new(0),
            kills: AtomicUsize::new(0),
        };
        let first = reconcile_at(&f, &kernel, &verifier, NOW)?;
        assert_eq!((first.unresolved, first.unresolved_worktrees), (1, 1));
        let expected = if fault == "missing" {
            ReconcileAction::MissingIdentity
        } else {
            ReconcileAction::Unresolved
        };
        assert_eq!(first.details[0].action, expected);
        assert_eq!(first.details[0].reason.as_deref(), Some(reason));
        assert_eq!(exec_state(&f, id)?, ProcessExecState::Unresolved);
        let before = row(&f, id)?;
        assert_eq!(before.state, State::Unresolved);
        assert!(before.expires_at.is_none() && before.retained_at.is_none());
        kernel.reconcile_workspace_with_verifier(&f.ws, 2, &f.repo, &verifier)?;
        assert_eq!(
            kernel.classify_worktree_owner(&f.ws, id)?,
            WorktreeOwner::Unresolved
        );
        for now in [BEFORE, DUE] {
            assert_eq!(
                kernel
                    .gc_worktrees_at(&f.repo, Duration::ZERO, now)?
                    .worktrees_removed,
                0
            );
        }
        let request = TeardownRequest {
            expected_revision: before.revision,
            operation_id: "manual".into(),
        };
        assert!(matches!(
            kernel.teardown_worktree(&f.repo, &f.ws, id, request),
            Err(ArtifactError::Conflict(_))
        ));
        assert_eq!(row(&f, id)?, before);
        assert_eq!(
            fs::read_to_string(f.repo.join(".lockbay/worktrees/proc-crash/diff"))?,
            id
        );
        assert_eq!(
            verifier.checks.load(Ordering::SeqCst),
            if fault == "reboot" { 2 } else { 0 }
        );
        assert_eq!(verifier.kills.load(Ordering::SeqCst), 0);
        assert_eq!(f.runner.terminated_count(), 0);
    }
    Ok(())
}
