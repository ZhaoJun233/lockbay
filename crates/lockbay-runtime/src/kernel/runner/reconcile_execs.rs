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
            key: identity_key(rec),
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
    key: ExecIdentityKey,
}

impl ExecReconciler<'_, '_> {
    fn record(&mut self, rec: &ProcessExecRecord) -> Result<()> {
        if self.ctx.live_exec_keys.contains(&self.key) {
            self.report.skipped_live += 1;
            self.report
                .push_detail(&self.key, rec.os_pid, ReconcileAction::SkippedLive, None);
            return Ok(());
        }
        match rec.state {
            ProcessExecState::Launching => self.launching(rec),
            ProcessExecState::Active | ProcessExecState::Unresolved => self.with_identity(rec),
            other => Err(E::Conflict(format!(
                "unexpected process exec state {} in unreconciled set for {}/{}/{}",
                other.as_str(),
                rec.process_id,
                rec.generation,
                rec.exec_seq
            ))),
        }
    }

    fn launching(&mut self, rec: &ProcessExecRecord) -> Result<()> {
        if rec.os_pid.is_some() || rec.pid_start_token.is_some() {
            return self.unresolved(
                rec,
                rec.os_pid,
                ReconcileAction::LaunchingCorrupt,
                "launching_state_has_identity".into(),
            );
        }
        // 私有记录先于 DB 身份落盘。二者之间中断时，只能按完整执行键找回指纹。
        let records = self
            .ctx
            .trusted_store
            .list_workspace_records(self.ctx.workspace_id)?;
        let private = records.iter().find(|r| {
            r.process_id == self.key.process_id
                && r.generation == self.key.generation
                && r.exec_seq == self.key.exec_seq
        });
        let pid = private.map(|r| r.os_pid);
        let mut detail = None;
        if let Some(record) = private {
            match self.verify(record.os_pid, &record.pid_start_token) {
                VerifyTerminateOutcome::AlreadyExited => {}
                VerifyTerminateOutcome::Terminated {
                    partial_cleanup: false,
                    detail: info,
                } => detail = info,
                VerifyTerminateOutcome::Terminated {
                    partial_cleanup: true,
                    detail,
                } => {
                    return self.unresolved(
                        rec,
                        pid,
                        ReconcileAction::PartialCleanup,
                        detail.unwrap_or_else(|| "partial_cleanup_retained".into()),
                    );
                }
                VerifyTerminateOutcome::RefusedUnresolved { reason } => {
                    return self.unresolved(rec, pid, ReconcileAction::Unresolved, reason);
                }
            }
        }
        self.confirmed(rec, pid, "process_launching_interrupted")?;
        self.report.launching_cleaned += 1;
        self.report
            .push_detail(&self.key, pid, ReconcileAction::LaunchingCleaned, detail);
        Ok(())
    }

    fn verify(&self, pid: u32, token: &str) -> VerifyTerminateOutcome {
        let target = TrustedExecTarget {
            workspace_id: self.ctx.workspace_id,
            key: &self.key,
            os_pid: pid,
            pid_start_token: token,
        };
        self.ctx
            .trusted_store
            .verify_trusted_termination(self.ctx.verifier, &target)
    }

    fn with_identity(&mut self, rec: &ProcessExecRecord) -> Result<()> {
        let (Some(pid), Some(token)) = (rec.os_pid, rec.pid_start_token.as_deref()) else {
            return self.unresolved(
                rec,
                rec.os_pid,
                ReconcileAction::MissingIdentity,
                "missing_os_identity".into(),
            );
        };
        match self.verify(pid, token) {
            VerifyTerminateOutcome::AlreadyExited => {
                self.confirmed(rec, Some(pid), "process_already_exited")?;
                self.report.reconciled_exited += 1;
                self.report
                    .push_detail(&self.key, Some(pid), ReconcileAction::AlreadyExited, None);
            }
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: false,
                detail,
            } => {
                self.confirmed(rec, Some(pid), "process_terminated")?;
                self.report.reconciled_terminated += 1;
                self.report
                    .push_detail(&self.key, Some(pid), ReconcileAction::Terminated, detail);
            }
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: true,
                detail,
            } => {
                self.unresolved(
                    rec,
                    Some(pid),
                    ReconcileAction::PartialCleanup,
                    detail.unwrap_or_else(|| "partial_cleanup_retained".into()),
                )?;
            }
            VerifyTerminateOutcome::RefusedUnresolved { reason } => {
                self.unresolved(rec, Some(pid), ReconcileAction::Unresolved, reason)?;
            }
        }
        Ok(())
    }

    fn confirmed(&mut self, rec: &ProcessExecRecord, pid: Option<u32>, reason: &str) -> Result<()> {
        self.transition(rec, ProcessExecState::Reconciled)?;
        if pid.is_some() {
            self.ctx
                .trusted_store
                .remove_record(self.ctx.workspace_id, &self.key)?;
        }
        self.retain(RetentionTarget::CrashRetained { reason })
    }

    fn unresolved(
        &mut self,
        rec: &ProcessExecRecord,
        pid: Option<u32>,
        action: ReconcileAction,
        reason: String,
    ) -> Result<()> {
        if rec.state != ProcessExecState::Unresolved {
            self.transition(rec, ProcessExecState::Unresolved)?;
        }
        self.retain(RetentionTarget::Unresolved { reason: &reason })?;
        // 只有已绑定的 DB 行能在部分清理后独立保留身份。
        if action == ReconcileAction::PartialCleanup && rec.os_pid.is_some() {
            self.ctx
                .trusted_store
                .remove_record(self.ctx.workspace_id, &self.key)?;
            self.report.partial_cleanup += 1;
        } else {
            self.report.unresolved += 1;
        }
        self.report
            .push_detail(&self.key, pid, action, Some(reason));
        Ok(())
    }

    fn transition(&self, rec: &ProcessExecRecord, next: ProcessExecState) -> Result<()> {
        let db_key = ExecRecordKey {
            process_id: rec.process_id.clone(),
            generation: rec.generation,
            exec_seq: rec.exec_seq,
        };
        self.board
            .transition_process_exec_state(&db_key, next, self.ctx.now_rfc3339)
            .map_err(map_board_err)?;
        Ok(())
    }

    fn retain(&mut self, target: RetentionTarget<'_>) -> Result<()> {
        retain_process_worktrees(
            self.board,
            self.ctx,
            &self.key.process_id,
            target,
            self.report,
        )
    }
}
