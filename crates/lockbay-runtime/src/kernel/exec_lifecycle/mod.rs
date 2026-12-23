mod guard;
mod ops;

pub(crate) use guard::ExecRecordGuard;
pub(crate) use ops::{fail_and_rollback, finish_exec, rollback_failed_launch};

use super::{
    runner::{ExecIdentityKey, ExecRecordLifecycle, OsIdentityToken, TrustedExecRecord},
    service::KernelInner,
    worktree_archive::now_utc_rfc3339,
};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::ProcessId;
use lockbay_store::{ExecRecordKey, NewProcessExec};
use std::path::PathBuf;

/// 单次执行的持久化定位信息：工作区 DB、私有可信记录库与执行键。
#[derive(Clone, Debug)]
pub(super) struct ExecTarget {
    pub workspace_id: String,
    pub db_path: PathBuf,
    pub process_id: ProcessId,
    pub generation: u32,
    pub exec_seq: u64,
}

impl ExecTarget {
    fn exec_key(&self) -> Result<ExecRecordKey> {
        let exec_seq = u32::try_from(self.exec_seq)
            .map_err(|_| E::Invalid("exec_seq out of range for process_execs".into()))?;
        Ok(ExecRecordKey {
            process_id: self.process_id.to_string(),
            generation: self.generation,
            exec_seq,
        })
    }

    fn identity_key(&self) -> ExecIdentityKey {
        ExecIdentityKey::new(
            self.process_id.as_str(),
            u64::from(self.generation),
            self.exec_seq,
        )
    }
}

/// 步骤 1：写入 `process_execs` 的 `launching` 意图并登记活句柄键。
pub(super) fn begin_exec(inner: &KernelInner, target: &ExecTarget) -> Result<()> {
    let now = now_utc_rfc3339()?;
    let key = target.exec_key()?;
    let req = NewProcessExec {
        process_id: target.process_id.to_string(),
        generation: target.generation,
        exec_seq: key.exec_seq,
        instance_id: format!("exec-{}", uuid::Uuid::new_v4().simple()),
        created_at: now.clone(),
        updated_at: now,
    };
    inner.with_board(&target.db_path, |board| {
        ExecRecordLifecycle::begin_exec_launch(board, &req).map(|_| ())
    })?;
    inner.add_live_exec_key(target.identity_key())?;
    Ok(())
}

/// 步骤 3：在 `activate()` 之前写入私有可信记录并把 DB 推进到 `active`。
pub(super) fn commit_exec(
    inner: &KernelInner,
    target: &ExecTarget,
    token: &OsIdentityToken,
) -> Result<()> {
    let now = now_utc_rfc3339()?;
    let lease = inner.lease_for(&target.workspace_id)?;
    let record = TrustedExecRecord {
        daemon_instance_id: inner.daemon_instance_id.clone(),
        workspace_id: target.workspace_id.clone(),
        workspace_lease_gen: lease,
        process_id: target.process_id.to_string(),
        generation: u64::from(target.generation),
        exec_seq: target.exec_seq,
        os_pid: token.os_pid,
        pid_start_token: token.pid_start_token.clone(),
        platform_fingerprint: token.platform_fingerprint.clone(),
        recorded_at: now.clone(),
    };
    inner.with_board(&target.db_path, |board| {
        ExecRecordLifecycle::commit_exec_identity(board, &inner.trusted_execs, &record, &now)
            .map(|_| ())
    })
}

#[cfg(test)]
mod tests {
    use super::super::runner::{OsIdentityToken, PlatformFingerprint};
    use super::super::service::AgentOsKernel;
    use super::*;
    use lockbay_store::{Blackboard, ProcessExecState};

    fn test_token(pid: u32) -> OsIdentityToken {
        let fingerprint = if cfg!(windows) {
            PlatformFingerprint::Windows {
                creation_time_ticks: format!("13300000000{pid:05}"),
            }
        } else {
            PlatformFingerprint::Linux {
                boot_id: "boot-test".into(),
                pid_ns: "pid:[4026531836]".into(),
                start_time_ticks: pid.to_string(),
            }
        };
        OsIdentityToken::new(pid, fingerprint)
    }

    fn target(
        workspace: &str,
        db: &std::path::Path,
        process_id: &str,
        exec_seq: u64,
    ) -> ExecTarget {
        ExecTarget {
            workspace_id: workspace.into(),
            db_path: db.to_path_buf(),
            process_id: process_id.parse().unwrap_or_else(|e| panic!("{e}")),
            generation: 1,
            exec_seq,
        }
    }

    #[test]
    fn late_exit_of_old_exec_never_touches_newer_exec_record() {
        let temp = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let db = temp.path().join("board.db");
        drop(Blackboard::new(&db).unwrap_or_else(|e| panic!("create board: {e}")));
        let kernel = AgentOsKernel::new(temp.path().join("data"), 0, None);
        kernel
            .inner
            .set_workspace_lease("ws-late-exec", 1)
            .unwrap_or_else(|e| panic!("{e}"));
        let first = target("ws-late-exec", &db, "proc-late1", 1);
        let second = target("ws-late-exec", &db, "proc-late1", 2);
        begin_exec(&kernel.inner, &first).unwrap_or_else(|e| panic!("{e}"));
        commit_exec(&kernel.inner, &first, &test_token(501)).unwrap_or_else(|e| panic!("{e}"));
        finish_exec(&kernel.inner, &first, ProcessExecState::Exited)
            .unwrap_or_else(|e| panic!("{e}"));
        begin_exec(&kernel.inner, &second).unwrap_or_else(|e| panic!("{e}"));
        commit_exec(&kernel.inner, &second, &test_token(502)).unwrap_or_else(|e| panic!("{e}"));
        // 旧执行迟到退出收尾必须幂等且不得影响新执行记录与私有可信记录。
        finish_exec(&kernel.inner, &first, ProcessExecState::Terminated)
            .unwrap_or_else(|e| panic!("{e}"));
        let board = Blackboard::read_snapshot(&db).unwrap_or_else(|e| panic!("read board: {e}"));
        let second_rec = board
            .get_process_exec(&second.exec_key().unwrap_or_else(|e| panic!("{e}")))
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("second exec record missing"));
        assert_eq!(second_rec.state, ProcessExecState::Active);
        let trusted = kernel
            .inner
            .trusted_execs
            .list_workspace_records("ws-late-exec")
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(trusted.len(), 1);
        assert_eq!(trusted[0].exec_seq, 2);
        let live = kernel
            .inner
            .live_exec_keys()
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(live.contains(&second.identity_key()));
        assert!(!live.contains(&first.identity_key()));
        finish_exec(&kernel.inner, &second, ProcessExecState::Terminated)
            .unwrap_or_else(|e| panic!("{e}"));
    }
}
