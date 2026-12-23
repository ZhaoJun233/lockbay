use super::{
    exec_records::{ExecIdentityKey, TrustedExecTarget},
    os_identity::VerifyTerminateOutcome,
    reconcile_types::{ReconcileAction, ReconcileContext, ReconcileReport},
    reconcile_worktree::{RetentionTarget, retain_process_worktrees},
};
use crate::artifacts::Result;
use lockbay_store::Blackboard;
use std::collections::HashSet;

/// 情况 C：核查旧 `daemon_instance_id` 遗留、无未决 DB 对应的私有可信记录；
/// 必须经双重匹配核验已退出或拒绝未决，绝不静默丢弃仍存活的未知进程。
pub(super) fn reconcile_orphan_records(
    board: &Blackboard,
    ctx: &ReconcileContext<'_>,
    known_keys: &HashSet<ExecIdentityKey>,
    known_processes: &HashSet<String>,
    report: &mut ReconcileReport,
) -> Result<()> {
    let records = ctx.trusted_store.list_workspace_records(ctx.workspace_id)?;
    for rec in records {
        if rec.daemon_instance_id == ctx.current_daemon_instance_id {
            continue;
        }
        let key = ExecIdentityKey::new(rec.process_id.clone(), rec.generation, rec.exec_seq);
        if ctx.live_exec_keys.contains(&key) || known_keys.contains(&key) {
            continue;
        }
        let target = TrustedExecTarget {
            workspace_id: ctx.workspace_id,
            key: &key,
            os_pid: rec.os_pid,
            pid_start_token: &rec.pid_start_token,
        };
        let outcome = ctx
            .trusted_store
            .verify_trusted_termination(ctx.verifier, &target);
        let may_touch_worktree = !known_processes.contains(&rec.process_id);
        match outcome {
            VerifyTerminateOutcome::AlreadyExited => {
                ctx.trusted_store.remove_record(ctx.workspace_id, &key)?;
                if may_touch_worktree {
                    retain_process_worktrees(
                        board,
                        ctx,
                        &rec.process_id,
                        RetentionTarget::CrashRetained {
                            reason: "orphan_record_already_exited",
                        },
                        report,
                    )?;
                }
                report.orphan_removed += 1;
                report.push_detail(
                    &key,
                    Some(rec.os_pid),
                    ReconcileAction::OrphanRemoved,
                    Some("already_exited".into()),
                );
            }
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: false,
                detail,
            } => {
                ctx.trusted_store.remove_record(ctx.workspace_id, &key)?;
                if may_touch_worktree {
                    retain_process_worktrees(
                        board,
                        ctx,
                        &rec.process_id,
                        RetentionTarget::CrashRetained {
                            reason: "orphan_record_terminated",
                        },
                        report,
                    )?;
                }
                report.orphan_removed += 1;
                report.push_detail(
                    &key,
                    Some(rec.os_pid),
                    ReconcileAction::OrphanRemoved,
                    detail,
                );
            }
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: true,
                detail,
            } => {
                let reason = detail.unwrap_or_else(|| "orphan_partial_cleanup".into());
                if may_touch_worktree {
                    retain_process_worktrees(
                        board,
                        ctx,
                        &rec.process_id,
                        RetentionTarget::Unresolved { reason: &reason },
                        report,
                    )?;
                }
                ctx.trusted_store.remove_record(ctx.workspace_id, &key)?;
                report.orphan_unresolved += 1;
                report.push_detail(
                    &key,
                    Some(rec.os_pid),
                    ReconcileAction::OrphanUnresolved,
                    Some(reason),
                );
            }
            VerifyTerminateOutcome::RefusedUnresolved { reason } => {
                if may_touch_worktree {
                    retain_process_worktrees(
                        board,
                        ctx,
                        &rec.process_id,
                        RetentionTarget::Unresolved { reason: &reason },
                        report,
                    )?;
                }
                report.orphan_unresolved += 1;
                report.push_detail(
                    &key,
                    Some(rec.os_pid),
                    ReconcileAction::OrphanUnresolved,
                    Some(reason),
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::{
        artifacts::{ArtifactError, Result},
        kernel::runner::{
            OsIdentityToken, ProcessIdentityVerifier, ReconcileAction, ReconcileContext,
            ReconcileReport, TrustedExecRecord, TrustedExecStore, VerifyTerminateOutcome,
            os_identity::mock::{MockIdentityVerifier, mock_identity_token},
            reconcile_workspace_execs,
        },
    };
    use lockbay_store::{Blackboard, NewWorktreeRecord, WorktreeRecord, WorktreeRecordState};
    use std::collections::HashSet;

    const WS: &str = "ws-orphan";
    const OLD_DAEMON: &str = "daemon-old";
    const NEW_DAEMON: &str = "daemon-new";
    const NOW: &str = "2026-12-22T00:01:00.000Z";
    const LATER: &str = "2026-12-22T00:02:00.000Z";
    const TTL_MS: i64 = 3_600_000;

    struct Fixture {
        _dir: tempfile::TempDir,
        board: Blackboard,
        store: TrustedExecStore,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
            let board = Blackboard::new(&dir.path().join("board.db"))
                .unwrap_or_else(|e| panic!("board: {e}"));
            let store = TrustedExecStore::new(dir.path());
            Self {
                _dir: dir,
                board,
                store,
            }
        }

        fn record_orphan(&self, process_id: &str, token: &OsIdentityToken) {
            self.store
                .record_active(&TrustedExecRecord {
                    daemon_instance_id: OLD_DAEMON.into(),
                    workspace_id: WS.into(),
                    workspace_lease_gen: 1,
                    process_id: process_id.into(),
                    generation: 1,
                    exec_seq: 1,
                    os_pid: token.os_pid,
                    pid_start_token: token.pid_start_token.clone(),
                    platform_fingerprint: token.platform_fingerprint.clone(),
                    recorded_at: NOW.into(),
                })
                .unwrap_or_else(|e| panic!("record orphan: {e}"));
        }

        fn insert_worktree(&self, process_id: &str, state: WorktreeRecordState) {
            self.board
                .insert_worktree_record(&NewWorktreeRecord {
                    workspace_id: WS.into(),
                    worktree_id: process_id.into(),
                    process_id: Some(process_id.into()),
                    goal_id: None,
                    generation: Some(1),
                    branch: format!("lockbay/{process_id}"),
                    base_oid: None,
                    snapshot_oid: None,
                    state,
                    retained_at: None,
                    expires_at: None,
                    reason: None,
                    operation_id: None,
                    last_error: None,
                    created_at: NOW.into(),
                    updated_at: NOW.into(),
                })
                .unwrap_or_else(|e| panic!("insert worktree: {e}"));
        }

        fn seed_orphan(
            &self,
            process_id: &str,
            pid: u32,
            state: WorktreeRecordState,
        ) -> OsIdentityToken {
            let token = mock_identity_token(pid).unwrap_or_else(|| panic!("mock identity token"));
            self.record_orphan(process_id, &token);
            self.insert_worktree(process_id, state);
            token
        }

        fn worktree(&self, process_id: &str) -> WorktreeRecord {
            self.board
                .get_worktree_record(WS, process_id)
                .unwrap_or_else(|e| panic!("get worktree: {e}"))
                .unwrap_or_else(|| panic!("worktree missing: {process_id}"))
        }

        fn reconcile(
            &self,
            verifier: &dyn ProcessIdentityVerifier,
            now: &str,
        ) -> Result<ReconcileReport> {
            let live = HashSet::new();
            let ctx = ReconcileContext {
                workspace_id: WS,
                current_daemon_instance_id: NEW_DAEMON,
                now_rfc3339: now,
                worktree_ttl_ms: TTL_MS,
                trusted_store: &self.store,
                verifier,
                live_exec_keys: &live,
            };
            reconcile_workspace_execs(&self.board, &ctx)
        }

        fn stored_record_count(&self) -> usize {
            self.store
                .list_workspace_records(WS)
                .unwrap_or_else(|e| panic!("list trusted records: {e}"))
                .len()
        }
    }

    struct PartialCleanupVerifier;

    impl ProcessIdentityVerifier for PartialCleanupVerifier {
        fn capture(&self, _pid: u32) -> Result<OsIdentityToken> {
            Err(ArtifactError::Invalid("unused capture".into()))
        }

        fn verify_and_terminate(&self, _expected: &OsIdentityToken) -> VerifyTerminateOutcome {
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: true,
                detail: Some("pidfd_single_process_only_no_cgroup_v2".into()),
            }
        }
    }

    #[test]
    fn orphan_partial_cleanup_second_restart_keeps_unresolved_and_removes_record() {
        let fx = Fixture::new();
        fx.seed_orphan("proc-orphan1", 7101, WorktreeRecordState::Running);

        let first = fx
            .reconcile(&PartialCleanupVerifier, NOW)
            .unwrap_or_else(|e| panic!("restart 1: {e}"));
        assert_eq!(first.orphan_unresolved, 1);
        assert_eq!(first.orphan_removed, 0);
        assert_eq!(
            first.details.first().map(|d| d.action),
            Some(ReconcileAction::OrphanUnresolved)
        );
        let wt1 = fx.worktree("proc-orphan1");
        assert_eq!(wt1.state, WorktreeRecordState::Unresolved);
        assert!(wt1.retained_at.is_none() && wt1.expires_at.is_none());
        assert_eq!(
            wt1.reason.as_deref(),
            Some("pidfd_single_process_only_no_cgroup_v2")
        );
        assert_eq!(
            fx.stored_record_count(),
            0,
            "dead parent orphan record must be removed"
        );

        let verifier2 = MockIdentityVerifier::new();
        let second = fx
            .reconcile(&verifier2, LATER)
            .unwrap_or_else(|e| panic!("restart 2: {e}"));
        assert_eq!(second, ReconcileReport::default());
        assert_eq!(verifier2.verify_calls(), 0);
        let wt2 = fx.worktree("proc-orphan1");
        assert_eq!(wt2.state, WorktreeRecordState::Unresolved);
        assert_eq!(wt2.revision, wt1.revision);
        assert_eq!(wt2.reason, wt1.reason);
        assert!(wt2.retained_at.is_none() && wt2.expires_at.is_none());
    }

    #[test]
    fn unresolved_worktree_is_not_overwritten_by_crash_retained() {
        let fx = Fixture::new();
        let token = fx.seed_orphan("proc-orphan2", 7102, WorktreeRecordState::Unresolved);
        let verifier = MockIdentityVerifier::new();
        verifier.register(token.clone());
        verifier.mark_exited(token.os_pid);
        let before = fx.worktree("proc-orphan2");

        let report = fx
            .reconcile(&verifier, NOW)
            .unwrap_or_else(|e| panic!("reconcile: {e}"));
        assert_eq!(report.orphan_removed, 1);
        assert_eq!(report.retained_worktrees, 0);
        assert!(
            report
                .details
                .iter()
                .any(|d| d.action == ReconcileAction::SkippedWorktreeState)
        );
        let after = fx.worktree("proc-orphan2");
        assert_eq!(after.state, WorktreeRecordState::Unresolved);
        assert_eq!(after.revision, before.revision);
        assert!(after.retained_at.is_none() && after.expires_at.is_none());
        assert_eq!(fx.stored_record_count(), 0);
    }

    #[test]
    fn refused_orphan_keeps_record_and_unresolved_across_restarts() {
        let fx = Fixture::new();
        fx.seed_orphan("proc-orphan3", 7103, WorktreeRecordState::Running);
        let verifier = MockIdentityVerifier::new();

        let first = fx
            .reconcile(&verifier, NOW)
            .unwrap_or_else(|e| panic!("restart 1: {e}"));
        assert_eq!(first.orphan_unresolved, 1);
        assert_eq!(first.orphan_removed, 0);
        let wt1 = fx.worktree("proc-orphan3");
        assert_eq!(wt1.state, WorktreeRecordState::Unresolved);
        assert_eq!(fx.stored_record_count(), 1);

        let second = fx
            .reconcile(&verifier, LATER)
            .unwrap_or_else(|e| panic!("restart 2: {e}"));
        assert_eq!(second.orphan_unresolved, 1);
        assert_eq!(second.orphan_removed, 0);
        assert_eq!(second.unresolved_worktrees, 1);
        let wt2 = fx.worktree("proc-orphan3");
        assert_eq!(wt2.state, WorktreeRecordState::Unresolved);
        assert_eq!(wt2.revision, wt1.revision);
        assert!(wt2.retained_at.is_none() && wt2.expires_at.is_none());
        assert_eq!(fx.stored_record_count(), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_real_orphan_partial_cleanup_stays_unresolved_on_second_restart() {
        use crate::kernel::runner::OsProcessIdentityVerifier;
        use std::process::{Command, Stdio};

        let fx = Fixture::new();
        let mut child = Command::new("sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn sleep: {e}"));
        let verifier = OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture sleep: {e}"));
        fx.record_orphan("proc-sleep1", &token);
        fx.insert_worktree("proc-sleep1", WorktreeRecordState::Running);

        let first = fx
            .reconcile(&verifier, NOW)
            .unwrap_or_else(|e| panic!("restart 1: {e}"));
        let _ = child.wait().unwrap_or_else(|e| panic!("wait sleep: {e}"));
        assert_eq!(first.orphan_unresolved, 1);
        let wt1 = fx.worktree("proc-sleep1");
        assert_eq!(wt1.state, WorktreeRecordState::Unresolved);
        assert!(wt1.retained_at.is_none() && wt1.expires_at.is_none());
        assert_eq!(fx.stored_record_count(), 0);

        let second = fx
            .reconcile(&verifier, LATER)
            .unwrap_or_else(|e| panic!("restart 2: {e}"));
        assert_eq!(second.orphan_removed, 0);
        assert_eq!(second.orphan_unresolved, 0);
        assert_eq!(second.retained_worktrees, 0);
        let wt2 = fx.worktree("proc-sleep1");
        assert_eq!(wt2.state, WorktreeRecordState::Unresolved);
        assert_eq!(wt2.revision, wt1.revision);
        assert!(wt2.retained_at.is_none() && wt2.expires_at.is_none());
    }
}
