//! 工作区租约单次对账闸口、`process_execs`/可信执行记录/`worktree_records` 对账核心与启动生命周期薄封装。

pub use super::reconcile_execs::reconcile_workspace_execs;
pub use super::reconcile_gate::{ReconcileRunState, WorkspaceReconcileGate};
pub use super::reconcile_lifecycle::{ExecRecordLifecycle, FinishExecRecord};
pub use super::reconcile_types::{
    ReconcileAction, ReconcileContext, ReconcileDetail, ReconcileReport,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        artifacts::{ArtifactError, Result},
        kernel::runner::{
            ExecIdentityKey, OsIdentityToken, OsProcessIdentityVerifier, PlatformFingerprint,
            ProcessIdentityVerifier, TrustedExecRecord, TrustedExecStore, VerifyTerminateOutcome,
            os_identity::mock::{MockIdentityVerifier, mock_identity_token},
        },
    };
    use lockbay_store::{
        Blackboard, ExecIdentityBind, ExecRecordKey, NewProcessExec, NewWorktreeRecord,
        ProcessExecRecord, ProcessExecState, WorktreeRecord, WorktreeRecordState,
    };
    use std::{
        collections::HashSet,
        process::{Child, Command, Stdio},
    };

    const WS: &str = "ws-reconcile";
    const OLD_DAEMON: &str = "daemon-old";
    const NEW_DAEMON: &str = "daemon-new";
    const NOW: &str = "2026-12-22T00:00:00.000Z";
    const TTL_MS: i64 = 3_600_000;
    const EXPIRES: &str = "2026-12-22T01:00:00.000Z";

    struct Fixture {
        _dir: tempfile::TempDir,
        db_path: std::path::PathBuf,
        board: Blackboard,
        store: TrustedExecStore,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
            let db_path = dir.path().join("board.db");
            let board = Blackboard::new(&db_path).unwrap_or_else(|e| panic!("open board: {e}"));
            let store = TrustedExecStore::new(dir.path());
            Self {
                _dir: dir,
                db_path,
                board,
                store,
            }
        }

        fn launch(
            &self,
            process_id: &str,
            generation: u32,
            exec_seq: u32,
            instance: &str,
            now: &str,
        ) -> ProcessExecRecord {
            self.board
                .insert_process_exec_launching(&NewProcessExec {
                    process_id: process_id.to_owned(),
                    generation,
                    exec_seq,
                    instance_id: instance.to_owned(),
                    created_at: now.to_owned(),
                    updated_at: now.to_owned(),
                })
                .unwrap_or_else(|e| panic!("insert launching: {e}"))
        }

        fn bind(
            &self,
            process_id: &str,
            generation: u32,
            exec_seq: u32,
            token: &OsIdentityToken,
            now: &str,
        ) -> ProcessExecRecord {
            self.board
                .bind_process_exec_identity(&ExecIdentityBind {
                    process_id: process_id.to_owned(),
                    generation,
                    exec_seq,
                    os_pid: token.os_pid,
                    pid_start_token: token.pid_start_token.clone(),
                    updated_at: now.to_owned(),
                })
                .unwrap_or_else(|e| panic!("bind identity: {e}"))
        }

        fn trusted_record(
            &self,
            process_id: &str,
            generation: u64,
            exec_seq: u64,
            token: &OsIdentityToken,
            now: &str,
        ) -> TrustedExecRecord {
            TrustedExecRecord {
                daemon_instance_id: OLD_DAEMON.to_owned(),
                workspace_id: WS.to_owned(),
                workspace_lease_gen: 7,
                process_id: process_id.to_owned(),
                generation,
                exec_seq,
                os_pid: token.os_pid,
                pid_start_token: token.pid_start_token.clone(),
                platform_fingerprint: token.platform_fingerprint.clone(),
                recorded_at: now.to_owned(),
            }
        }

        fn record_trusted(
            &self,
            process_id: &str,
            generation: u64,
            exec_seq: u64,
            token: &OsIdentityToken,
            now: &str,
        ) {
            let rec = self.trusted_record(process_id, generation, exec_seq, token, now);
            self.store
                .record_active(&rec)
                .unwrap_or_else(|e| panic!("record trusted: {e}"));
        }

        fn active_exec(
            &self,
            process_id: &str,
            generation: u32,
            exec_seq: u32,
            token: &OsIdentityToken,
            now: &str,
        ) {
            let _ = self.launch(process_id, generation, exec_seq, OLD_DAEMON, now);
            let _ = self.bind(process_id, generation, exec_seq, token, now);
            self.record_trusted(
                process_id,
                u64::from(generation),
                u64::from(exec_seq),
                token,
                now,
            );
        }

        fn worktree(
            &self,
            process_id: &str,
            state: WorktreeRecordState,
            retained: Option<(&str, &str)>,
            now: &str,
        ) -> WorktreeRecord {
            self.board
                .insert_worktree_record(&NewWorktreeRecord {
                    workspace_id: WS.to_owned(),
                    worktree_id: format!("{process_id}-wt"),
                    process_id: Some(process_id.to_owned()),
                    goal_id: None,
                    generation: Some(1),
                    branch: format!("lockbay/{process_id}"),
                    base_oid: None,
                    snapshot_oid: None,
                    state,
                    retained_at: retained.map(|(at, _)| at.to_owned()),
                    expires_at: retained.map(|(_, expires)| expires.to_owned()),
                    reason: None,
                    operation_id: None,
                    last_error: None,
                    created_at: now.to_owned(),
                    updated_at: now.to_owned(),
                })
                .unwrap_or_else(|e| panic!("insert worktree: {e}"))
        }

        fn get_worktree(&self, process_id: &str) -> WorktreeRecord {
            self.board
                .get_worktree_record(WS, &format!("{process_id}-wt"))
                .unwrap_or_else(|e| panic!("get worktree: {e}"))
                .unwrap_or_else(|| panic!("worktree missing: {process_id}"))
        }

        fn exec_key(process_id: &str, generation: u32, exec_seq: u32) -> ExecRecordKey {
            ExecRecordKey {
                process_id: process_id.to_owned(),
                generation,
                exec_seq,
            }
        }

        fn exec_state(&self, process_id: &str, generation: u32, exec_seq: u32) -> ProcessExecState {
            self.board
                .get_process_exec(&Self::exec_key(process_id, generation, exec_seq))
                .unwrap_or_else(|e| panic!("get exec: {e}"))
                .unwrap_or_else(|| panic!("exec missing: {process_id}"))
                .state
        }

        fn store_records(&self) -> Vec<TrustedExecRecord> {
            self.store
                .list_workspace_records(WS)
                .unwrap_or_else(|e| panic!("list trusted records: {e}"))
        }
    }

    fn token_for(pid: u32) -> OsIdentityToken {
        mock_identity_token(pid)
            .unwrap_or_else(|| panic!("no mock identity token on this platform"))
    }

    fn altered_token(pid: u32) -> OsIdentityToken {
        let original = token_for(pid);
        #[cfg(windows)]
        {
            let PlatformFingerprint::Windows {
                creation_time_ticks,
            } = original.platform_fingerprint
            else {
                panic!("expected windows mock fingerprint");
            };
            OsIdentityToken::new(
                pid,
                PlatformFingerprint::Windows {
                    creation_time_ticks: format!("{creation_time_ticks}9"),
                },
            )
        }
        #[cfg(target_os = "linux")]
        {
            let PlatformFingerprint::Linux {
                boot_id,
                pid_ns,
                start_time_ticks,
            } = original.platform_fingerprint
            else {
                panic!("expected linux mock fingerprint");
            };
            OsIdentityToken::new(
                pid,
                PlatformFingerprint::Linux {
                    boot_id: format!("{boot_id}-other"),
                    pid_ns,
                    start_time_ticks: format!("{start_time_ticks}9"),
                },
            )
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            original
        }
    }

    fn live_set() -> HashSet<ExecIdentityKey> {
        HashSet::new()
    }

    fn reconcile(
        fx: &Fixture,
        verifier: &dyn ProcessIdentityVerifier,
        live: &HashSet<ExecIdentityKey>,
        now: &str,
        ttl_ms: i64,
    ) -> Result<ReconcileReport> {
        let ctx = ReconcileContext {
            workspace_id: WS,
            current_daemon_instance_id: NEW_DAEMON,
            now_rfc3339: now,
            worktree_ttl_ms: ttl_ms,
            trusted_store: &fx.store,
            verifier,
            live_exec_keys: live,
        };
        reconcile_workspace_execs(&fx.board, &ctx)
    }

    #[test]
    fn already_exited_reconciles_and_retains_worktree_with_single_ttl() {
        let fx = Fixture::new();
        let token = token_for(101);
        fx.worktree("proc-1", WorktreeRecordState::Running, None, NOW);
        fx.active_exec("proc-1", 1, 1, &token, NOW);
        let verifier = MockIdentityVerifier::new();
        verifier.register(token.clone());
        verifier.mark_exited(token.os_pid);
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.reconciled_exited, 1);
        assert_eq!(report.reconciled_terminated, 0);
        assert_eq!(report.partial_cleanup, 0);
        assert_eq!(report.unresolved, 0);
        assert_eq!(report.launching_cleaned, 0);
        assert_eq!(report.retained_worktrees, 1);
        assert_eq!(report.unresolved_worktrees, 0);
        assert_eq!(report.details.len(), 1);
        assert_eq!(report.details[0].action, ReconcileAction::AlreadyExited);
        assert_eq!(verifier.verify_calls(), 1);
        assert!(verifier.terminated_pids().is_empty());
        assert_eq!(fx.exec_state("proc-1", 1, 1), ProcessExecState::Reconciled);
        assert!(fx.store_records().is_empty());
        let wt = fx.get_worktree("proc-1");
        assert_eq!(wt.state, WorktreeRecordState::CrashRetained);
        assert_eq!(wt.retained_at.as_deref(), Some(NOW));
        assert_eq!(wt.expires_at.as_deref(), Some(EXPIRES));
        assert_eq!(wt.reason.as_deref(), Some("process_already_exited"));

        let later = "2026-12-22T05:00:00+00:00";
        let second = reconcile(&fx, &verifier, &live, later, 7_200_000)
            .unwrap_or_else(|e| panic!("second reconcile: {e}"));
        assert_eq!(second, ReconcileReport::default());
        let wt_after = fx.get_worktree("proc-1");
        assert_eq!(wt_after.retained_at.as_deref(), Some(NOW));
        assert_eq!(wt_after.expires_at.as_deref(), Some(EXPIRES));
        assert_eq!(wt_after.revision, wt.revision);
    }

    #[test]
    fn second_reconcile_does_not_refresh_existing_worktree_ttl() {
        let fx = Fixture::new();
        let old_retained = Some(("2026-12-21T00:00:00+00:00", "2026-12-21T01:00:00+00:00"));
        let initial = fx.worktree(
            "proc-2",
            WorktreeRecordState::FailedRetained,
            old_retained,
            "2026-12-21T00:00:00+00:00",
        );
        let token = token_for(202);
        fx.active_exec("proc-2", 1, 1, &token, NOW);
        let verifier = MockIdentityVerifier::new();
        verifier.register(token.clone());
        verifier.mark_exited(token.os_pid);
        let live = live_set();
        let report = reconcile(
            &fx,
            &verifier,
            &live,
            "2026-12-22T06:00:00+00:00",
            7_200_000,
        )
        .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.reconciled_exited, 1);
        assert_eq!(report.retained_worktrees, 1);
        let wt = fx.get_worktree("proc-2");
        assert_eq!(wt.state, WorktreeRecordState::CrashRetained);
        assert_eq!(wt.retained_at, initial.retained_at);
        assert_eq!(wt.expires_at, initial.expires_at);
        assert_eq!(wt.revision, initial.revision + 1);
    }

    #[test]
    fn live_verified_process_is_terminated_through_trusted_chain() {
        let fx = Fixture::new();
        let token = token_for(303);
        fx.worktree("proc-3", WorktreeRecordState::SnapshotReady, None, NOW);
        fx.active_exec("proc-3", 1, 1, &token, NOW);
        let verifier = MockIdentityVerifier::new();
        verifier.register(token.clone());
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.reconciled_terminated, 1);
        assert_eq!(report.reconciled_exited, 0);
        assert_eq!(report.retained_worktrees, 1);
        assert_eq!(
            report.details.first().map(|d| d.action),
            Some(ReconcileAction::Terminated)
        );
        assert_eq!(verifier.terminated_pids(), vec![token.os_pid]);
        assert_eq!(fx.exec_state("proc-3", 1, 1), ProcessExecState::Reconciled);
        assert!(fx.store_records().is_empty());
        let wt = fx.get_worktree("proc-3");
        assert_eq!(wt.state, WorktreeRecordState::CrashRetained);
        assert_eq!(wt.expires_at.as_deref(), Some(EXPIRES));
    }

    #[test]
    fn db_pid_without_private_record_is_refused_without_termination() {
        let fx = Fixture::new();
        let token = token_for(404);
        fx.worktree("proc-4", WorktreeRecordState::Running, None, NOW);
        let _ = fx.launch("proc-4", 1, 1, OLD_DAEMON, NOW);
        let _ = fx.bind("proc-4", 1, 1, &token, NOW);
        let verifier = MockIdentityVerifier::new();
        verifier.register(token.clone());
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.unresolved, 1);
        assert_eq!(report.reconciled_exited, 0);
        assert_eq!(report.reconciled_terminated, 0);
        assert_eq!(verifier.verify_calls(), 0);
        assert!(verifier.terminated_pids().is_empty());
        assert_eq!(fx.exec_state("proc-4", 1, 1), ProcessExecState::Unresolved);
        assert!(fx.store_records().is_empty());
        let wt = fx.get_worktree("proc-4");
        assert_eq!(wt.state, WorktreeRecordState::Unresolved);
        assert!(wt.expires_at.is_none());
        assert!(
            wt.reason
                .as_deref()
                .unwrap_or("")
                .contains("trusted_exec_record_missing_or_mismatch")
        );
        let detail = report
            .details
            .first()
            .unwrap_or_else(|| panic!("missing detail"));
        assert_eq!(detail.action, ReconcileAction::Unresolved);
        assert!(
            detail
                .reason
                .as_deref()
                .unwrap_or("")
                .contains("trusted_exec_record_missing_or_mismatch")
        );
    }

    #[test]
    fn mismatched_identity_or_reused_pid_is_refused_and_retains_worktree() {
        let fx = Fixture::new();
        let db_token = token_for(505);
        let private_token = altered_token(505);
        fx.worktree("proc-5a", WorktreeRecordState::Running, None, NOW);
        let _ = fx.launch("proc-5a", 1, 1, OLD_DAEMON, NOW);
        let _ = fx.bind("proc-5a", 1, 1, &db_token, NOW);
        fx.record_trusted("proc-5a", 1, 1, &private_token, NOW);
        let verifier = MockIdentityVerifier::new();
        verifier.register(private_token.clone());
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.unresolved, 1);
        assert_eq!(verifier.verify_calls(), 0);
        assert!(verifier.terminated_pids().is_empty());
        assert_eq!(fx.exec_state("proc-5a", 1, 1), ProcessExecState::Unresolved);
        assert_eq!(
            fx.get_worktree("proc-5a").state,
            WorktreeRecordState::Unresolved
        );

        let fx2 = Fixture::new();
        let expected = token_for(606);
        let actual = altered_token(606);
        fx2.worktree("proc-6", WorktreeRecordState::Running, None, NOW);
        fx2.active_exec("proc-6", 1, 1, &expected, NOW);
        let verifier2 = MockIdentityVerifier::new();
        verifier2.register(actual);
        let report2 = reconcile(&fx2, &verifier2, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report2.unresolved, 1);
        assert_eq!(verifier2.verify_calls(), 1);
        assert!(verifier2.terminated_pids().is_empty());
        assert_eq!(fx2.exec_state("proc-6", 1, 1), ProcessExecState::Unresolved);
        assert!(fx2.store_records().iter().any(|r| r.process_id == "proc-6"));
        let detail = report2
            .details
            .first()
            .unwrap_or_else(|| panic!("missing detail"));
        assert!(
            detail
                .reason
                .as_deref()
                .unwrap_or("")
                .contains("fingerprint_mismatch")
        );
        let wt = fx2.get_worktree("proc-6");
        assert_eq!(wt.state, WorktreeRecordState::Unresolved);
        assert!(
            wt.reason
                .as_deref()
                .unwrap_or("")
                .contains("fingerprint_mismatch")
        );
    }

    #[test]
    fn interrupted_launching_without_private_record_is_cleaned_without_signalling() {
        let fx = Fixture::new();
        fx.worktree("proc-7", WorktreeRecordState::Running, None, NOW);
        let _ = fx.launch("proc-7", 1, 1, OLD_DAEMON, NOW);
        let verifier = MockIdentityVerifier::new();
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.launching_cleaned, 1);
        assert_eq!(report.retained_worktrees, 1);
        assert_eq!(report.reconciled_exited, 0);
        assert_eq!(report.reconciled_terminated, 0);
        assert_eq!(verifier.verify_calls(), 0);
        assert!(verifier.terminated_pids().is_empty());
        assert_eq!(fx.exec_state("proc-7", 1, 1), ProcessExecState::Reconciled);
        assert!(fx.store_records().is_empty());
        let wt = fx.get_worktree("proc-7");
        assert_eq!(wt.state, WorktreeRecordState::CrashRetained);
        assert_eq!(wt.retained_at.as_deref(), Some(NOW));
        assert_eq!(wt.expires_at.as_deref(), Some(EXPIRES));
        assert_eq!(wt.reason.as_deref(), Some("process_launching_interrupted"));
    }

    fn interrupted_launch(token: &OsIdentityToken) -> Fixture {
        let fx = Fixture::new();
        fx.worktree("proc-lost", WorktreeRecordState::Running, None, NOW);
        let rec = fx.launch("proc-lost", 1, 2, OLD_DAEMON, NOW);
        assert!(rec.os_pid.is_none() && rec.pid_start_token.is_none());
        fx.record_trusted("proc-lost", 1, 2, token, NOW);
        fx
    }

    fn assert_launch_protected(fx: &Fixture, report: &ReconcileReport, token: &OsIdentityToken) {
        assert_eq!((report.launching_cleaned, report.unresolved), (0, 1));
        assert_eq!(report.unresolved_worktrees, 1);
        assert_eq!(
            fx.exec_state("proc-lost", 1, 2),
            ProcessExecState::Unresolved
        );
        assert_eq!(
            fx.store_records(),
            [fx.trusted_record("proc-lost", 1, 2, token, NOW)]
        );
        let wt = fx.get_worktree("proc-lost");
        assert_eq!(wt.state, WorktreeRecordState::Unresolved);
        assert!(wt.retained_at.is_none() && wt.expires_at.is_none());
    }

    #[test]
    fn interrupted_launching_verifies_private_identity_before_cleanup() -> Result<()> {
        for alive in [false, true] {
            let token = token_for(707);
            let fx = interrupted_launch(&token);
            let verifier = MockIdentityVerifier::new();
            verifier.register(token.clone());
            if !alive {
                verifier.mark_exited(token.os_pid);
            }
            let report = reconcile(&fx, &verifier, &live_set(), NOW, TTL_MS)?;
            assert_eq!(verifier.verify_calls(), 1);
            assert_eq!(
                verifier.terminated_pids(),
                if alive { vec![707] } else { vec![] }
            );
            assert_eq!((report.launching_cleaned, report.unresolved), (1, 0));
            assert_eq!(report.details[0].os_pid, Some(707));
            assert_eq!(
                fx.exec_state("proc-lost", 1, 2),
                ProcessExecState::Reconciled
            );
            assert!(fx.store_records().is_empty());
            let wt = fx.get_worktree("proc-lost");
            assert_eq!(wt.state, WorktreeRecordState::CrashRetained);
            assert_eq!(wt.expires_at.as_deref(), Some(EXPIRES));
        }
        Ok(())
    }

    #[test]
    fn interrupted_launching_protects_live_refused_and_partial_cleanup() -> Result<()> {
        let token = token_for(708);
        let verifier = MockIdentityVerifier::new();
        verifier.register(altered_token(708));
        for check in [
            &verifier as &dyn ProcessIdentityVerifier,
            &PartialCleanupVerifier,
        ] {
            let fx = interrupted_launch(&token);
            let live = HashSet::from([ExecIdentityKey::new("proc-lost", 1, 2)]);
            let skipped = reconcile(&fx, check, &live, NOW, TTL_MS)?;
            assert_eq!(skipped.skipped_live, 1);
            assert_eq!(fx.store_records().len(), 1);
            assert_eq!(
                fx.exec_state("proc-lost", 1, 2),
                ProcessExecState::Launching
            );
            let first = reconcile(&fx, check, &live_set(), NOW, TTL_MS)?;
            assert_launch_protected(&fx, &first, &token);
            let before = fx.get_worktree("proc-lost");
            let second = reconcile(&fx, check, &live_set(), NOW, TTL_MS)?;
            assert_launch_protected(&fx, &second, &token);
            assert_eq!(fx.get_worktree("proc-lost"), before);
        }
        assert_eq!(verifier.verify_calls(), 1);
        assert!(verifier.terminated_pids().is_empty());
        Ok(())
    }

    #[test]
    #[cfg(any(windows, target_os = "linux"))]
    fn interrupted_launching_never_forgets_a_real_suspended_child() -> Result<()> {
        check_interrupted_child(OsProcessIdentityVerifier::new(), false)
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn interrupted_launching_preserves_the_live_child_on_enosys() -> Result<()> {
        check_interrupted_child(OsProcessIdentityVerifier::with_pidfd_unavailable(), true)
    }

    #[cfg(any(windows, target_os = "linux"))]
    fn check_interrupted_child(verifier: OsProcessIdentityVerifier, refused: bool) -> Result<()> {
        use crate::kernel::runner::{ExecutionRunner, OsProcessRunner, SpawnSpec};

        #[cfg(windows)]
        let (program, argv) = ("ping", vec!["-n".into(), "30".into(), "127.0.0.1".into()]);
        #[cfg(target_os = "linux")]
        let (program, argv) = ("/usr/bin/sleep", vec!["30".into()]);
        let mut exec = OsProcessRunner.spawn(SpawnSpec {
            program: program.into(),
            argv,
            cwd: std::env::current_dir()?,
            env: vec![],
            extra_env: vec![],
            proc_token: None,
            process_id: "proc-lost".into(),
            raw_tail: None,
            same_package_dir: None,
        })?;
        let token = exec
            .identity_token()?
            .unwrap_or_else(|| panic!("missing token"));
        let fx = interrupted_launch(&token);
        assert_eq!(exec.try_wait()?, None);
        let report = reconcile(&fx, &verifier, &live_set(), NOW, TTL_MS)?;
        assert_eq!(exec.try_wait()?.is_none(), refused, "{report:?}");
        #[cfg(target_os = "linux")]
        {
            assert_launch_protected(&fx, &report, &token);
            let reason = report.details[0].reason.as_deref().unwrap_or_default();
            assert!(reason.contains(if refused {
                "ENOSYS"
            } else {
                "pidfd_single_process_only"
            }));
        }
        #[cfg(windows)]
        {
            assert_eq!(report.launching_cleaned, 1);
            assert!(fx.store_records().is_empty());
            assert_eq!(
                fx.exec_state("proc-lost", 1, 2),
                ProcessExecState::Reconciled
            );
        }
        assert!(!exec.terminate_and_wait()?.success);
        Ok(())
    }

    #[test]
    fn corrupt_launching_with_identity_is_marked_unresolved() {
        let fx = Fixture::new();
        let token = token_for(1001);
        fx.worktree("proc-10", WorktreeRecordState::Running, None, NOW);
        let _ = fx.launch("proc-10", 1, 1, OLD_DAEMON, NOW);
        let conn =
            rusqlite::Connection::open(&fx.db_path).unwrap_or_else(|e| panic!("open db: {e}"));
        conn.execute(
            "UPDATE process_execs SET os_pid=?1, pid_start_token=?2 \
         WHERE process_id='proc-10' AND generation=1 AND exec_seq=1;",
            rusqlite::params![i64::from(token.os_pid), token.pid_start_token],
        )
        .unwrap_or_else(|e| panic!("corrupt launching: {e}"));
        let verifier = MockIdentityVerifier::new();
        verifier.register(token.clone());
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.unresolved, 1);
        assert_eq!(verifier.verify_calls(), 0);
        assert_eq!(fx.exec_state("proc-10", 1, 1), ProcessExecState::Unresolved);
        assert_eq!(
            fx.get_worktree("proc-10").state,
            WorktreeRecordState::Unresolved
        );
        assert_eq!(
            report.details.first().map(|d| d.action),
            Some(ReconcileAction::LaunchingCorrupt)
        );
    }

    #[test]
    fn live_exec_keys_are_skipped_without_termination() {
        let fx = Fixture::new();
        let token = token_for(808);
        fx.worktree("proc-8", WorktreeRecordState::Running, None, NOW);
        fx.active_exec("proc-8", 1, 1, &token, NOW);
        let verifier = MockIdentityVerifier::new();
        verifier.register(token.clone());
        let mut live = live_set();
        live.insert(ExecIdentityKey::new("proc-8", 1, 1));
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.skipped_live, 1);
        assert_eq!(
            report.reconciled_exited
                + report.reconciled_terminated
                + report.unresolved
                + report.partial_cleanup,
            0
        );
        assert_eq!(verifier.verify_calls(), 0);
        assert_eq!(fx.exec_state("proc-8", 1, 1), ProcessExecState::Active);
        assert_eq!(
            fx.get_worktree("proc-8").state,
            WorktreeRecordState::Running
        );
        assert_eq!(fx.store_records().len(), 1);
        assert_eq!(
            report.details.first().map(|d| d.action),
            Some(ReconcileAction::SkippedLive)
        );
    }

    #[test]
    fn orphan_private_records_are_verified_or_kept_unresolved() {
        let fx = Fixture::new();
        let exited = token_for(901);
        fx.record_trusted("proc-9", 1, 1, &exited, NOW);
        let verifier = MockIdentityVerifier::new();
        verifier.register(exited.clone());
        verifier.mark_exited(exited.os_pid);
        let current_token = token_for(902);
        let current_rec = TrustedExecRecord {
            daemon_instance_id: NEW_DAEMON.to_owned(),
            ..fx.trusted_record("proc-9b", 1, 1, &current_token, NOW)
        };
        fx.store
            .record_active(&current_rec)
            .unwrap_or_else(|e| panic!("record current: {e}"));
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.orphan_removed, 1);
        assert_eq!(report.orphan_unresolved, 0);
        assert_eq!(verifier.verify_calls(), 1);
        let remaining = fx.store_records();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].process_id, "proc-9b");
        assert!(verifier.terminated_pids().is_empty());

        let fx2 = Fixture::new();
        let unknown = token_for(903);
        fx2.worktree("proc-9c", WorktreeRecordState::Running, None, NOW);
        fx2.record_trusted("proc-9c", 1, 1, &unknown, NOW);
        let verifier2 = MockIdentityVerifier::new();
        let report2 = reconcile(&fx2, &verifier2, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report2.orphan_unresolved, 1);
        assert_eq!(report2.orphan_removed, 0);
        assert!(verifier2.terminated_pids().is_empty());
        assert_eq!(fx2.store_records().len(), 1);
        let wt = fx2.get_worktree("proc-9c");
        assert_eq!(wt.state, WorktreeRecordState::Unresolved);
        assert!(wt.reason.as_deref().unwrap_or("").contains("pid_not_found"));
        assert_eq!(
            report2.details.first().map(|d| d.action),
            Some(ReconcileAction::OrphanUnresolved)
        );

        let fx3 = Fixture::new();
        let terminal_token = token_for(904);
        let _ = fx3.launch("proc-9d", 1, 1, OLD_DAEMON, NOW);
        let _ = fx3.bind("proc-9d", 1, 1, &terminal_token, NOW);
        fx3.board
            .transition_process_exec_state(
                &Fixture::exec_key("proc-9d", 1, 1),
                ProcessExecState::Exited,
                NOW,
            )
            .unwrap_or_else(|e| panic!("transition: {e}"));
        fx3.record_trusted("proc-9d", 1, 1, &terminal_token, NOW);
        let verifier3 = MockIdentityVerifier::new();
        verifier3.register(terminal_token.clone());
        verifier3.mark_exited(terminal_token.os_pid);
        let report3 = reconcile(&fx3, &verifier3, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report3.orphan_removed, 1);
        assert!(fx3.store_records().is_empty());
        assert_eq!(fx3.exec_state("proc-9d", 1, 1), ProcessExecState::Exited);
    }

    struct PartialCleanupVerifier;

    impl ProcessIdentityVerifier for PartialCleanupVerifier {
        fn capture(&self, _pid: u32) -> Result<OsIdentityToken> {
            Err(ArtifactError::Invalid("unused capture".into()))
        }

        fn verify_and_terminate(&self, _expected: &OsIdentityToken) -> VerifyTerminateOutcome {
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: true,
                detail: Some("stub_partial".into()),
            }
        }
    }

    #[test]
    fn partial_cleanup_is_retained_unresolved_and_recheck_preserves_revision() {
        let fx = Fixture::new();
        let token = token_for(1200);
        fx.worktree("proc-partial", WorktreeRecordState::Running, None, NOW);
        fx.active_exec("proc-partial", 1, 1, &token, NOW);
        let live = live_set();
        let report = reconcile(&fx, &PartialCleanupVerifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.partial_cleanup, 1);
        assert_eq!(report.unresolved, 0);
        assert_eq!(report.unresolved_worktrees, 1);
        assert_eq!(
            fx.exec_state("proc-partial", 1, 1),
            ProcessExecState::Unresolved
        );
        assert!(fx.store_records().is_empty());
        let wt = fx.get_worktree("proc-partial");
        assert_eq!(wt.state, WorktreeRecordState::Unresolved);
        assert_eq!(wt.reason.as_deref(), Some("stub_partial"));
        assert_eq!(
            report.details.first().map(|d| d.action),
            Some(ReconcileAction::PartialCleanup)
        );

        let verifier = MockIdentityVerifier::new();
        let second =
            reconcile(&fx, &verifier, &live, NOW, TTL_MS).unwrap_or_else(|e| panic!("second: {e}"));
        assert_eq!(second.unresolved, 1);
        assert_eq!(
            second.details.first().map(|d| d.action),
            Some(ReconcileAction::Unresolved)
        );
        let wt_after = fx.get_worktree("proc-partial");
        assert_eq!(wt_after.state, WorktreeRecordState::Unresolved);
        assert_eq!(wt_after.revision, wt.revision);
        assert_eq!(wt_after.reason, wt.reason);
    }

    #[test]
    fn lifecycle_begin_commit_and_finish_roundtrip_with_rollback() {
        let fx = Fixture::new();
        let token = token_for(1100);
        let req = NewProcessExec {
            process_id: "proc-lc".to_owned(),
            generation: 1,
            exec_seq: 1,
            instance_id: NEW_DAEMON.to_owned(),
            created_at: NOW.to_owned(),
            updated_at: NOW.to_owned(),
        };
        let launched = ExecRecordLifecycle::begin_exec_launch(&fx.board, &req)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(launched.state, ProcessExecState::Launching);
        assert!(launched.os_pid.is_none());
        assert!(ExecRecordLifecycle::begin_exec_launch(&fx.board, &req).is_err());
        let record = fx.trusted_record("proc-lc", 1, 1, &token, NOW);
        let bound = ExecRecordLifecycle::commit_exec_identity(&fx.board, &fx.store, &record, NOW)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(bound.state, ProcessExecState::Active);
        assert_eq!(bound.os_pid, Some(token.os_pid));
        assert_eq!(
            bound.pid_start_token.as_deref(),
            Some(token.pid_start_token.as_str())
        );
        assert_eq!(fx.store_records().len(), 1);
        assert!(
            ExecRecordLifecycle::commit_exec_identity(&fx.board, &fx.store, &record, NOW).is_err()
        );
        let restored = fx.store_records();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0].os_pid, token.os_pid);
        let key = Fixture::exec_key("proc-lc", 1, 1);
        let invalid = FinishExecRecord {
            workspace_id: WS,
            key: &key,
            final_state: ProcessExecState::Active,
        };
        assert!(
            ExecRecordLifecycle::finish_exec_record(&fx.board, &fx.store, &invalid, NOW).is_err()
        );
        assert_eq!(fx.exec_state("proc-lc", 1, 1), ProcessExecState::Active);
        let finish = FinishExecRecord {
            workspace_id: WS,
            key: &key,
            final_state: ProcessExecState::Exited,
        };
        let finished = ExecRecordLifecycle::finish_exec_record(&fx.board, &fx.store, &finish, NOW)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(finished.state, ProcessExecState::Exited);
        assert!(fx.store_records().is_empty());

        let token2 = token_for(1101);
        let rollback_rec = fx.trusted_record("proc-missing", 1, 1, &token2, NOW);
        assert!(
            ExecRecordLifecycle::commit_exec_identity(&fx.board, &fx.store, &rollback_rec, NOW)
                .is_err()
        );
        assert!(fx.store_records().is_empty());

        let req3 = NewProcessExec {
            process_id: "proc-lc3".to_owned(),
            generation: 1,
            exec_seq: 1,
            instance_id: NEW_DAEMON.to_owned(),
            created_at: NOW.to_owned(),
            updated_at: NOW.to_owned(),
        };
        let _ = ExecRecordLifecycle::begin_exec_launch(&fx.board, &req3)
            .unwrap_or_else(|e| panic!("{e}"));
        let rec3 = fx.trusted_record("proc-lc3", 1, 1, &token2, NOW);
        let _ = ExecRecordLifecycle::commit_exec_identity(&fx.board, &fx.store, &rec3, NOW)
            .unwrap_or_else(|e| panic!("{e}"));
        let key3 = Fixture::exec_key("proc-lc3", 1, 1);
        let finish3 = FinishExecRecord {
            workspace_id: WS,
            key: &key3,
            final_state: ProcessExecState::Unresolved,
        };
        let done3 = ExecRecordLifecycle::finish_exec_record(&fx.board, &fx.store, &finish3, NOW)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(done3.state, ProcessExecState::Unresolved);
    }

    #[cfg(any(windows, target_os = "linux"))]
    fn spawn_target_child() -> Child {
        #[cfg(windows)]
        {
            Command::new("ping")
                .args(["-n", "30", "127.0.0.1"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap_or_else(|e| panic!("spawn ping failed: {e}"))
        }
        #[cfg(target_os = "linux")]
        {
            Command::new("sleep")
                .arg("30")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap_or_else(|e| panic!("spawn sleep failed: {e}"))
        }
    }

    #[test]
    #[cfg(any(windows, target_os = "linux"))]
    fn real_live_child_is_verified_and_terminated() {
        let mut child = spawn_target_child();
        let verifier = OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let fx = Fixture::new();
        fx.worktree("proc-real", WorktreeRecordState::Running, None, NOW);
        fx.active_exec("proc-real", 1, 1, &token, NOW);
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        let status = child.wait().unwrap_or_else(|e| panic!("wait failed: {e}"));
        assert!(!status.success(), "terminated child must not exit cleanly");
        assert!(fx.store_records().is_empty());
        #[cfg(windows)]
        {
            assert_eq!(report.reconciled_terminated, 1);
            assert_eq!(report.partial_cleanup, 0);
            assert_eq!(
                fx.exec_state("proc-real", 1, 1),
                ProcessExecState::Reconciled
            );
            let wt = fx.get_worktree("proc-real");
            assert_eq!(wt.state, WorktreeRecordState::CrashRetained);
            assert_eq!(wt.expires_at.as_deref(), Some(EXPIRES));
        }
        #[cfg(target_os = "linux")]
        {
            assert_eq!(report.partial_cleanup, 1);
            assert_eq!(report.reconciled_terminated, 0);
            assert_eq!(report.unresolved, 0);
            assert_eq!(
                fx.exec_state("proc-real", 1, 1),
                ProcessExecState::Unresolved
            );
            let wt = fx.get_worktree("proc-real");
            assert_eq!(wt.state, WorktreeRecordState::Unresolved);
            assert!(
                wt.reason
                    .as_deref()
                    .unwrap_or("")
                    .contains("pidfd_single_process_only_no_cgroup_v2")
            );
            let detail = report
                .details
                .first()
                .unwrap_or_else(|| panic!("missing detail"));
            assert_eq!(detail.action, ReconcileAction::PartialCleanup);
        }
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn pidfd_unavailable_refuses_and_never_falls_back_to_kill() {
        let mut child = spawn_target_child();
        let real = OsProcessIdentityVerifier::new();
        let token = real
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let fx = Fixture::new();
        fx.worktree("proc-enosys", WorktreeRecordState::Running, None, NOW);
        fx.active_exec("proc-enosys", 1, 1, &token, NOW);
        let verifier = OsProcessIdentityVerifier::with_pidfd_unavailable();
        let live = live_set();
        let report = reconcile(&fx, &verifier, &live, NOW, TTL_MS)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        let alive = matches!(child.try_wait(), Ok(None));
        let _ = child.kill();
        let _ = child.wait();
        assert!(alive, "refused ENOSYS path must not signal the child");
        assert_eq!(report.unresolved, 1);
        assert_eq!(report.partial_cleanup, 0);
        let detail = report
            .details
            .first()
            .unwrap_or_else(|| panic!("missing detail"));
        assert_eq!(detail.action, ReconcileAction::Unresolved);
        assert!(
            detail
                .reason
                .as_deref()
                .unwrap_or("")
                .contains("pidfd_open_unavailable:ENOSYS")
        );
        assert_eq!(
            fx.exec_state("proc-enosys", 1, 1),
            ProcessExecState::Unresolved
        );
        let wt = fx.get_worktree("proc-enosys");
        assert_eq!(wt.state, WorktreeRecordState::Unresolved);
        assert!(
            wt.reason
                .as_deref()
                .unwrap_or("")
                .contains("pidfd_open_unavailable:ENOSYS")
        );
        assert_eq!(fx.store_records().len(), 1);
    }
}
