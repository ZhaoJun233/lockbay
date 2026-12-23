use super::ExecTarget;
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::{
        runner::{ExecRecordLifecycle, FinishExecRecord, RunningExec},
        service::KernelInner,
        worktree_archive::now_utc_rfc3339,
    },
    tasks::map_board_err,
};
use lockbay_store::ProcessExecState;

pub(crate) fn mark_unresolved_keep_record(inner: &KernelInner, target: &ExecTarget) -> Result<()> {
    let key = target.exec_key()?;
    let now = now_utc_rfc3339()?;
    inner.with_board(&target.db_path, |board| {
        let Some(existing) = board.get_process_exec(&key).map_err(map_board_err)? else {
            return Ok(());
        };
        if matches!(
            existing.state,
            ProcessExecState::Launching | ProcessExecState::Active
        ) {
            board
                .transition_process_exec_state(&key, ProcessExecState::Unresolved, &now)
                .map_err(map_board_err)?;
        }
        Ok(())
    })
}

/// 启动阶段失败回滚：把 `launching`/`active` 推进到 `Terminated`/`Unresolved` 并清理私有记录。
pub(crate) fn rollback_failed_launch(
    inner: &KernelInner,
    target: &ExecTarget,
    final_state: ProcessExecState,
) -> Result<()> {
    if !matches!(
        final_state,
        ProcessExecState::Terminated | ProcessExecState::Unresolved
    ) {
        return Err(E::Invalid(
            "rollback_failed_launch requires Terminated or Unresolved".into(),
        ));
    }
    let key = target.exec_key()?;
    let now = now_utc_rfc3339()?;
    let mut first_error = None;
    let db_result = inner.with_board(&target.db_path, |board| {
        let Some(existing) = board.get_process_exec(&key).map_err(map_board_err)? else {
            return Ok(());
        };
        match existing.state {
            ProcessExecState::Launching => {
                board
                    .transition_process_exec_state(&key, final_state, &now)
                    .map_err(map_board_err)?;
            }
            ProcessExecState::Active => {
                ExecRecordLifecycle::finish_exec_record(
                    board,
                    &inner.trusted_execs,
                    &FinishExecRecord {
                        workspace_id: &target.workspace_id,
                        key: &key,
                        final_state,
                    },
                    &now,
                )?;
            }
            _ => {}
        }
        Ok(())
    });
    if let Err(error) = db_result {
        first_error = Some(error);
    }
    if final_state == ProcessExecState::Terminated
        && let Err(error) = inner
            .trusted_execs
            .remove_record(&target.workspace_id, &target.identity_key())
        && first_error.is_none()
    {
        first_error = Some(error);
    }
    if let Err(error) = inner.remove_live_exec_key(&target.identity_key())
        && first_error.is_none()
    {
        first_error = Some(error);
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// 启动失败：立即回收未激活句柄并回滚执行记录，返回合并后的显式错误。
pub(crate) fn fail_and_rollback(
    inner: &KernelInner,
    target: &ExecTarget,
    exec: &mut dyn RunningExec,
    original: E,
) -> E {
    match exec.terminate_and_wait() {
        Ok(_) => match rollback_failed_launch(inner, target, ProcessExecState::Terminated) {
            Ok(()) => original,
            Err(cleanup) => E::Conflict(format!(
                "{original}; exec record rollback failed: {cleanup}"
            )),
        },
        Err(term_error) => {
            let _ = inner.remove_live_exec_key(&target.identity_key());
            match mark_unresolved_keep_record(inner, target) {
                Ok(()) => E::Conflict(format!("{original}; terminate failed: {term_error}")),
                Err(mark_error) => E::Conflict(format!(
                    "{original}; terminate failed: {term_error}; unresolved mark failed: {mark_error}"
                )),
            }
        }
    }
}

/// 退出收尾：幂等推进 `process_execs` 至 `Exited`/`Terminated` 并移除私有记录；
/// 失败时尽力标 `Unresolved` 且保留私有记录。
pub(crate) fn finish_exec(
    inner: &KernelInner,
    target: &ExecTarget,
    final_state: ProcessExecState,
) -> Result<()> {
    if !matches!(
        final_state,
        ProcessExecState::Exited | ProcessExecState::Terminated
    ) {
        return Err(E::Invalid(
            "finish_exec requires Exited or Terminated".into(),
        ));
    }
    let key = target.exec_key()?;
    let now = now_utc_rfc3339()?;
    let result = inner.with_board(&target.db_path, |board| {
        let Some(existing) = board.get_process_exec(&key).map_err(map_board_err)? else {
            return Ok(());
        };
        match existing.state {
            ProcessExecState::Reconciled | ProcessExecState::Unresolved => Ok(()),
            ProcessExecState::Exited | ProcessExecState::Terminated => inner
                .trusted_execs
                .remove_record(&target.workspace_id, &target.identity_key()),
            ProcessExecState::Launching | ProcessExecState::Active => {
                let next = if existing.state == ProcessExecState::Launching
                    && final_state == ProcessExecState::Exited
                {
                    ProcessExecState::Terminated
                } else {
                    final_state
                };
                ExecRecordLifecycle::finish_exec_record(
                    board,
                    &inner.trusted_execs,
                    &FinishExecRecord {
                        workspace_id: &target.workspace_id,
                        key: &key,
                        final_state: next,
                    },
                    &now,
                )
                .map(|_| ())
            }
        }
    });
    let _ = inner.remove_live_exec_key(&target.identity_key());
    match result {
        Ok(()) => Ok(()),
        Err(error) => match mark_unresolved_keep_record(inner, target) {
            Ok(()) => Err(error),
            Err(mark_error) => Err(E::Conflict(format!(
                "finish exec failed ({error}); mark unresolved failed ({mark_error})"
            ))),
        },
    }
}
