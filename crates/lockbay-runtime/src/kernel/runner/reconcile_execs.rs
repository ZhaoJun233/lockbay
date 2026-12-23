use super::{
    exec_records::{ExecIdentityKey, TrustedExecTarget},
    os_identity::VerifyTerminateOutcome,
    reconcile_orphans::reconcile_orphan_records,
    reconcile_types::{ReconcileAction, ReconcileContext, ReconcileReport},
    reconcile_worktree::{RetentionTarget, retain_process_worktrees},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_store::{Blackboard, ExecRecordKey, ProcessExecRecord, ProcessExecState};
use std::collections::HashSet;

/// 对单工作区的 `process_execs`、daemon 私有可信执行记录与关联 `worktree_records`
/// 执行严格分类对账：绝不单凭 DB 中的 PID 数字强杀，拒绝未决时保守保留 Worktree。
pub fn reconcile_workspace_execs(
    board: &Blackboard,
    ctx: &ReconcileContext<'_>,
) -> Result<ReconcileReport> {
    let mut report = ReconcileReport::default();
    let records = board
        .list_unreconciled_process_execs()
        .map_err(map_board_err)?;
    let known_keys: HashSet<ExecIdentityKey> = records.iter().map(identity_key).collect();
    let known_processes: HashSet<String> =
        records.iter().map(|rec| rec.process_id.clone()).collect();
    for rec in &records {
        let mut reconciler = ExecReconciler {
            board,
            ctx,
            report: &mut report,
        };
        reconciler.record(rec)?;
    }
    reconcile_orphan_records(board, ctx, &known_keys, &known_processes, &mut report)?;
    Ok(report)
}

fn identity_key(rec: &ProcessExecRecord) -> ExecIdentityKey {
    ExecIdentityKey::new(
        rec.process_id.clone(),
        u64::from(rec.generation),
        u64::from(rec.exec_seq),
    )
}

struct ExecReconciler<'a, 'ctx> {
    board: &'a Blackboard,
    ctx: &'a ReconcileContext<'ctx>,
    report: &'a mut ReconcileReport,
}

impl ExecReconciler<'_, '_> {
    fn record(&mut self, rec: &ProcessExecRecord) -> Result<()> {
        let id_key = identity_key(rec);
        let db_key = ExecRecordKey {
            process_id: rec.process_id.clone(),
            generation: rec.generation,
            exec_seq: rec.exec_seq,
        };
        if self.ctx.live_exec_keys.contains(&id_key) {
            self.report.skipped_live += 1;
            self.report
                .push_detail(&id_key, rec.os_pid, ReconcileAction::SkippedLive, None);
            return Ok(());
        }
        match rec.state {
            ProcessExecState::Launching => self.launching(rec, &db_key, &id_key),
            ProcessExecState::Active | ProcessExecState::Unresolved => {
                self.with_identity(rec, &db_key, &id_key)
            }
            other => Err(E::Conflict(format!(
                "unexpected process exec state {} in unreconciled set for {}/{}/{}",
                other.as_str(),
                rec.process_id,
                rec.generation,
                rec.exec_seq
            ))),
        }
    }

    fn launching(
        &mut self,
        rec: &ProcessExecRecord,
        db_key: &ExecRecordKey,
        id_key: &ExecIdentityKey,
    ) -> Result<()> {
        if rec.os_pid.is_none() && rec.pid_start_token.is_none() {
            self.ctx
                .trusted_store
                .remove_record(self.ctx.workspace_id, id_key)?;
            self.transition(db_key, ProcessExecState::Reconciled)?;
            self.retain(
                &rec.process_id,
                RetentionTarget::CrashRetained {
                    reason: "process_launching_interrupted",
                },
            )?;
            self.report.launching_cleaned += 1;
            self.report
                .push_detail(id_key, None, ReconcileAction::LaunchingCleaned, None);
            return Ok(());
        }
        let reason = "launching_state_has_identity";
        self.transition(db_key, ProcessExecState::Unresolved)?;
        self.retain(&rec.process_id, RetentionTarget::Unresolved { reason })?;
        self.report.unresolved += 1;
        self.report.push_detail(
            id_key,
            rec.os_pid,
            ReconcileAction::LaunchingCorrupt,
            Some(reason.into()),
        );
        Ok(())
    }

    fn with_identity(
        &mut self,
        rec: &ProcessExecRecord,
        db_key: &ExecRecordKey,
        id_key: &ExecIdentityKey,
    ) -> Result<()> {
        let (Some(pid), Some(token)) = (rec.os_pid, rec.pid_start_token.as_deref()) else {
            let reason = "missing_os_identity";
            if rec.state != ProcessExecState::Unresolved {
                self.transition(db_key, ProcessExecState::Unresolved)?;
            }
            self.retain(&rec.process_id, RetentionTarget::Unresolved { reason })?;
            self.report.unresolved += 1;
            self.report.push_detail(
                id_key,
                rec.os_pid,
                ReconcileAction::MissingIdentity,
                Some(reason.into()),
            );
            return Ok(());
        };
        let target = TrustedExecTarget {
            workspace_id: self.ctx.workspace_id,
            key: id_key,
            os_pid: pid,
            pid_start_token: token,
        };
        let outcome = self
            .ctx
            .trusted_store
            .verify_trusted_termination(self.ctx.verifier, &target);
        match outcome {
            VerifyTerminateOutcome::AlreadyExited => {
                self.transition(db_key, ProcessExecState::Reconciled)?;
                self.ctx
                    .trusted_store
                    .remove_record(self.ctx.workspace_id, id_key)?;
                self.retain(
                    &rec.process_id,
                    RetentionTarget::CrashRetained {
                        reason: "process_already_exited",
                    },
                )?;
                self.report.reconciled_exited += 1;
                self.report
                    .push_detail(id_key, Some(pid), ReconcileAction::AlreadyExited, None);
            }
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: false,
                detail,
            } => {
                self.transition(db_key, ProcessExecState::Reconciled)?;
                self.ctx
                    .trusted_store
                    .remove_record(self.ctx.workspace_id, id_key)?;
                self.retain(
                    &rec.process_id,
                    RetentionTarget::CrashRetained {
                        reason: "process_terminated",
                    },
                )?;
                self.report.reconciled_terminated += 1;
                self.report
                    .push_detail(id_key, Some(pid), ReconcileAction::Terminated, detail);
            }
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: true,
                detail,
            } => {
                if rec.state != ProcessExecState::Unresolved {
                    self.transition(db_key, ProcessExecState::Unresolved)?;
                }
                self.ctx
                    .trusted_store
                    .remove_record(self.ctx.workspace_id, id_key)?;
                let reason = detail.unwrap_or_else(|| "partial_cleanup_retained".into());
                self.retain(
                    &rec.process_id,
                    RetentionTarget::Unresolved { reason: &reason },
                )?;
                self.report.partial_cleanup += 1;
                self.report.push_detail(
                    id_key,
                    Some(pid),
                    ReconcileAction::PartialCleanup,
                    Some(reason),
                );
            }
            VerifyTerminateOutcome::RefusedUnresolved { reason } => {
                if rec.state != ProcessExecState::Unresolved {
                    self.transition(db_key, ProcessExecState::Unresolved)?;
                }
                self.retain(
                    &rec.process_id,
                    RetentionTarget::Unresolved { reason: &reason },
                )?;
                self.report.unresolved += 1;
                self.report.push_detail(
                    id_key,
                    Some(pid),
                    ReconcileAction::Unresolved,
                    Some(reason),
                );
            }
        }
        Ok(())
    }

    fn transition(&mut self, db_key: &ExecRecordKey, next: ProcessExecState) -> Result<()> {
        self.board
            .transition_process_exec_state(db_key, next, self.ctx.now_rfc3339)
            .map_err(map_board_err)?;
        Ok(())
    }

    fn retain(&mut self, process_id: &str, target: RetentionTarget<'_>) -> Result<()> {
        retain_process_worktrees(self.board, self.ctx, process_id, target, self.report)
    }
}
