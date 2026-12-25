use super::{
    Fixture, NOW, Test,
    reconcile::{exec_state, restarted, row},
};
use crate::{
    ArtifactError,
    kernel::{
        ReconcileRunState, SpawnProbeRequest, TeardownRequest,
        runner::{OsIdentityToken, ProcessIdentityVerifier, VerifyTerminateOutcome},
    },
};
use lockbay_core::PermissionMode;
use lockbay_store::{ProcessExecState, WorktreeRecordState};
use std::{
    fs,
    sync::{
        Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

struct HoldVerification {
    pid: u32,
    entered: mpsc::Sender<()>,
    release: Mutex<mpsc::Receiver<()>>,
    calls: AtomicUsize,
}

impl ProcessIdentityVerifier for HoldVerification {
    fn capture(&self, _: u32) -> crate::artifacts::Result<OsIdentityToken> {
        panic!("unexpected pid capture")
    }

    fn verify_and_terminate(&self, expected: &OsIdentityToken) -> VerifyTerminateOutcome {
        assert_eq!(expected.os_pid, self.pid);
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered
                .send(())
                .unwrap_or_else(|e| panic!("gate observer: {e}"));
            self.release
                .lock()
                .unwrap_or_else(|e| panic!("gate lock: {e}"))
                .recv()
                .unwrap_or_else(|e| panic!("gate release: {e}"));
        }
        VerifyTerminateOutcome::RefusedUnresolved {
            reason: "pid reused".into(),
        }
    }
}

#[test]
fn startup_and_lazy_open_share_one_lease_gate_for_spawn_gc_and_teardown() -> Test {
    let f = Fixture::new(PermissionMode::Auto, Default::default())?;
    let claims = f.start_root()?.claims;
    let id = "proc-orphan";
    let path = f.repo.join(".lockbay/worktrees").join(id);
    fs::create_dir_all(&path)?;
    fs::write(path.join("sentinel"), "unowned")?;
    let kernel = restarted(&f)?;
    let (entered, ready) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let verifier = HoldVerification {
        pid: kernel.inner.trusted_execs.list_workspace_records(&f.ws)?[0].os_pid,
        entered,
        release: Mutex::new(wait),
        calls: AtomicUsize::new(0),
    };
    let gate = &kernel.inner.reconcile_gate;
    kernel.inner.bind_workspace_lease(&f.ws, 2, &f.repo)?;
    let spawn = || {
        kernel.spawn_probe(
            &claims,
            &f.repo,
            Default::default(),
            SpawnProbeRequest {
                prompt: "check".into(),
                preset_id: None,
                model_name: None,
                reasoning_effort: None,
                custom_cmd: None,
                summary_context: None,
                max_exec_ms: None,
            },
        )
    };
    let gc = || kernel.gc_worktrees_at(&f.repo, Duration::ZERO, NOW);
    let teardown = || {
        kernel.teardown_worktree(
            &f.repo,
            &f.ws,
            id,
            TeardownRequest {
                expected_revision: 1,
                operation_id: "teardown".into(),
            },
        )
    };
    for err in [spawn().err(), gc().err(), teardown().err()] {
        assert!(
            matches!(err, Some(ArtifactError::Conflict(ref s)) if s.contains("not been reconciled")),
            "{err:?}"
        );
    }
    let start = Barrier::new(5);
    let open = || kernel.reconcile_workspace_with_verifier(&f.ws, 2, &f.repo, &verifier);
    thread::scope(|scope| -> Test {
        let startup = scope.spawn(open);
        // Only bound a broken verifier. Gate ordering is determined by channel messages.
        ready.recv_timeout(Duration::from_secs(30))?;
        let lazy = scope.spawn(|| {
            start.wait();
            open()
        });
        let child = scope.spawn(|| {
            start.wait();
            spawn()
        });
        let sweep = scope.spawn(|| {
            start.wait();
            (gc(), gate.is_reconciled(&f.ws, 2))
        });
        let remove = scope.spawn(|| {
            start.wait();
            teardown()
        });
        start.wait();
        let blocked = !lazy.is_finished()
            && !child.is_finished()
            && !sweep.is_finished()
            && !remove.is_finished();
        let reconciled = gate.is_reconciled(&f.ws, 2);
        let before = f.board()?.get_worktree_record(&f.ws, id)?;
        let spawned = f.runner.spawned_count();
        release.send(())?;
        drop(release);
        assert!(blocked && !reconciled && before.is_none());
        assert_eq!(spawned, 1);
        assert_eq!(
            startup.join().map_err(|_| "startup")??,
            ReconcileRunState::Executed
        );
        assert!(matches!(
            lazy.join().map_err(|_| "lazy open")??,
            ReconcileRunState::WaitedForCompletion | ReconcileRunState::AlreadyReconciled
        ));
        let result = child.join().map_err(|_| "spawn")?;
        assert!(
            matches!(result, Err(ArtifactError::Conflict(ref s)) if s.contains("terminal")),
            "{result:?}"
        );
        let (report, ready) = sweep.join().map_err(|_| "gc")?;
        assert!(ready);
        assert_eq!(report?.worktrees_removed, 0);
        let result = remove.join().map_err(|_| "teardown")?;
        assert!(
            matches!(result, Err(ArtifactError::Conflict(ref s)) if s.contains("Unresolved")),
            "{result:?}"
        );
        Ok(())
    })?;
    assert_eq!(row(&f, id)?.state, WorktreeRecordState::Unresolved);
    assert_eq!(
        exec_state(&f, f.root.as_str())?,
        ProcessExecState::Unresolved
    );
    assert_eq!(open()?, ReconcileRunState::AlreadyReconciled);
    kernel.ensure_workspace_reconciled(&f.ws, 2, &f.repo)?;
    assert_eq!(verifier.calls.load(Ordering::SeqCst), 1);
    let next = kernel.reconcile_workspace_with_verifier(&f.ws, 3, &f.repo, &verifier)?;
    assert_eq!(next, ReconcileRunState::Executed);
    assert_eq!(verifier.calls.load(Ordering::SeqCst), 2);
    assert!(matches!(open(), Err(ArtifactError::Conflict(s)) if s.contains("stale")));
    assert_eq!(fs::read_to_string(path.join("sentinel"))?, "unowned");
    assert_eq!(f.runner.spawned_count(), 1);
    Ok(())
}
