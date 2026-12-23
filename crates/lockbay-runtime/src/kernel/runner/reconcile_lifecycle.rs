use super::exec_records::{ExecIdentityKey, TrustedExecRecord, TrustedExecStore};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_store::{
    Blackboard, ExecIdentityBind, ExecRecordKey, NewProcessExec, ProcessExecRecord,
    ProcessExecState,
};

/// `finish_exec_record` 的收尾参数：需结束的工作区、执行键与目标终态。
pub struct FinishExecRecord<'a> {
    pub workspace_id: &'a str,
    pub key: &'a ExecRecordKey,
    pub final_state: ProcessExecState,
}

/// 标准启动/绑定/退出薄封装：供编排层按四步启动序列接线，失败显式回滚私有记录。
#[derive(Clone, Copy, Debug, Default)]
pub struct ExecRecordLifecycle;

impl ExecRecordLifecycle {
    /// 步骤 1：写入 `process_execs` 的 `launching` 意图（OS 身份同空）。
    pub fn begin_exec_launch(
        board: &Blackboard,
        req: &NewProcessExec,
    ) -> Result<ProcessExecRecord> {
        board
            .insert_process_exec_launching(req)
            .map_err(map_board_err)
    }

    /// 步骤 2：先写 daemon 私有可信记录，再绑定 DB 身份；任一步失败自动恢复/清回私有记录并报错。
    pub fn commit_exec_identity(
        board: &Blackboard,
        trusted_store: &TrustedExecStore,
        record: &TrustedExecRecord,
        now_rfc3339: &str,
    ) -> Result<ProcessExecRecord> {
        let generation = u32::try_from(record.generation)
            .map_err(|_| E::Invalid("exec generation out of range".into()))?;
        let exec_seq = u32::try_from(record.exec_seq)
            .map_err(|_| E::Invalid("exec_seq out of range".into()))?;
        let key = ExecIdentityKey::new(&record.process_id, record.generation, record.exec_seq);
        let previous = trusted_store
            .list_workspace_records(&record.workspace_id)?
            .into_iter()
            .find(|existing| {
                existing.process_id == record.process_id
                    && existing.generation == record.generation
                    && existing.exec_seq == record.exec_seq
            });
        trusted_store.record_active(record)?;
        let bind = ExecIdentityBind {
            process_id: record.process_id.clone(),
            generation,
            exec_seq,
            os_pid: record.os_pid,
            pid_start_token: record.pid_start_token.clone(),
            updated_at: now_rfc3339.to_owned(),
        };
        match board.bind_process_exec_identity(&bind) {
            Ok(updated) => Ok(updated),
            Err(bind_err) => {
                let mapped = map_board_err(bind_err);
                let rollback = match previous {
                    Some(prev) => trusted_store.record_active(&prev),
                    None => trusted_store.remove_record(&record.workspace_id, &key),
                };
                match rollback {
                    Ok(()) => Err(mapped),
                    Err(rollback_err) => Err(E::Conflict(format!(
                        "process exec bind failed ({mapped}); private record rollback failed ({rollback_err})"
                    ))),
                }
            }
        }
    }

    /// 步骤 3：推进 `process_execs` 为 `Exited`/`Terminated`/`Unresolved` 并移除私有记录。
    pub fn finish_exec_record(
        board: &Blackboard,
        trusted_store: &TrustedExecStore,
        req: &FinishExecRecord<'_>,
        now_rfc3339: &str,
    ) -> Result<ProcessExecRecord> {
        if !matches!(
            req.final_state,
            ProcessExecState::Exited | ProcessExecState::Terminated | ProcessExecState::Unresolved
        ) {
            return Err(E::Invalid(format!(
                "finish_exec_record rejects final state {}",
                req.final_state.as_str()
            )));
        }
        let updated = board
            .transition_process_exec_state(req.key, req.final_state, now_rfc3339)
            .map_err(map_board_err)?;
        let key = ExecIdentityKey::new(
            &req.key.process_id,
            u64::from(req.key.generation),
            u64::from(req.key.exec_seq),
        );
        trusted_store.remove_record(req.workspace_id, &key)?;
        Ok(updated)
    }
}
