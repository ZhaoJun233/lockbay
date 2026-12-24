use super::super::{
    budget_tracker::{aggregate_exhausted_with_pending, pending_tokens},
    exec_handle::is_current_exec,
    runner::ExecIdentityKey,
    service::KernelInner,
};
use super::error::PolicyError;
use crate::{artifacts::ArtifactError, tasks::logs::db_path};
use lockbay_core::ProcessKind;
use lockbay_store::{ExecRecordKey, GoalRecord, ProcessRecord};
use std::{path::Path, sync::atomic::Ordering};

/// 短事务核验结果：所有 DB 连接与内存锁均已在返回前释放。
pub(super) struct VerifiedExec {
    pub goal: GoalRecord,
    pub process: ProcessRecord,
    pub budget_allows: bool,
}

fn read_error(err: impl std::fmt::Display) -> PolicyError {
    PolicyError::Conflict(format!("Policy state read failed: {err}"))
}

fn state_error(err: ArtifactError) -> PolicyError {
    PolicyError::Conflict(err.to_string())
}

/// 身份与执行代次硬核验：Goal/Process/`process_execs` 活跃态、`(generation, exec_seq)`、
/// 内核运行态句柄、令牌登记与（可选）预算准入；任一步失败 fail-closed。
pub(super) fn verify_exec(
    inner: &KernelInner,
    claims: &super::super::token::ProcessClaims,
    repo_root: &Path,
    check_budget: bool,
) -> Result<VerifiedExec, PolicyError> {
    if claims.workspace_id.trim().is_empty()
        || claims.generation == 0
        || claims.exec_seq == 0
        || u32::try_from(claims.exec_seq).is_err()
    {
        return Err(PolicyError::Forbidden(
            "Invalid process execution claims".into(),
        ));
    }
    if !claims.cap_mask.valid_for_kind(claims.kind) {
        return Err(PolicyError::Forbidden(
            "Capability mask violates process kind boundary".into(),
        ));
    }
    let db = db_path(repo_root).map_err(|err| PolicyError::Internal(err.to_string()))?;
    let (goal, process, usage) = {
        let board = inner.boards.checkout(&db).map_err(read_error)?;
        let goal = board
            .get_goal(&claims.goal_id)
            .map_err(read_error)?
            .ok_or_else(|| PolicyError::Forbidden("Unknown or inactive goal".into()))?;
        if goal.workspace_id != claims.workspace_id {
            return Err(PolicyError::Forbidden(
                "Goal does not belong to claimed workspace".into(),
            ));
        }
        if goal.state.is_terminal() {
            return Err(PolicyError::Conflict("Goal is terminal".into()));
        }
        let process = board
            .get_process(&claims.process_id)
            .map_err(read_error)?
            .ok_or_else(|| PolicyError::Forbidden("Unknown or inactive process".into()))?;
        if process.goal_id != claims.goal_id {
            return Err(PolicyError::Forbidden(
                "Process does not belong to claimed goal".into(),
            ));
        }
        if process.kind != claims.kind {
            return Err(PolicyError::Forbidden(
                "Process kind does not match claimed token".into(),
            ));
        }
        if process.cap_mask != claims.cap_mask || !claims.cap_mask.valid_for_kind(process.kind) {
            return Err(PolicyError::Forbidden(
                "Process capability mask does not match stored identity".into(),
            ));
        }
        if !process.state.is_live() {
            return Err(PolicyError::Forbidden("Process is no longer live".into()));
        }
        if process.generation != claims.generation {
            return Err(PolicyError::Forbidden(
                "Process generation does not match claimed token".into(),
            ));
        }
        let exec_seq = u32::try_from(claims.exec_seq)
            .map_err(|_| PolicyError::Forbidden("exec_seq out of range".into()))?;
        let key = ExecRecordKey {
            process_id: claims.process_id.to_string(),
            generation: claims.generation,
            exec_seq,
        };
        if !board.is_current_process_exec(&key).map_err(read_error)? {
            return Err(PolicyError::Forbidden(
                "Process execution is inactive or superseded".into(),
            ));
        }
        let usage = if check_budget {
            Some(
                board
                    .goal_usage_report(&claims.goal_id)
                    .map_err(read_error)?,
            )
        } else {
            None
        };
        (goal, process, usage)
    };
    let budget_allows = match usage {
        Some(usage) => {
            let pending = pending_tokens(&db, &claims.process_id);
            !aggregate_exhausted_with_pending(&usage, pending)
        }
        None => true,
    };
    let identity = ExecIdentityKey::new(
        claims.process_id.as_str(),
        u64::from(claims.generation),
        claims.exec_seq,
    );
    let live_keys = inner.live_exec_keys().map_err(state_error)?;
    if !live_keys.contains(&identity) {
        return Err(PolicyError::Forbidden(
            "Process execution is not live in kernel runtime".into(),
        ));
    }
    match claims.kind {
        ProcessKind::Root => {
            let registered_root = inner
                .roots
                .lock()
                .map_err(|_| PolicyError::Internal("root registry poisoned".into()))?
                .contains_key(&claims.goal_id);
            let live = if registered_root {
                is_current_exec(
                    inner,
                    &claims.goal_id,
                    &claims.process_id,
                    claims.generation,
                    claims.exec_seq,
                )
            } else {
                // 首次激活到 `roots` 插入之间的极短启动窗口：必须有同代次登记且活句柄键仍在。
                inner
                    .coord
                    .is_registered(&claims.process_id, &claims.goal_id)
            };
            if !live {
                return Err(PolicyError::Forbidden(
                    "Root execution is not current or is draining".into(),
                ));
            }
        }
        ProcessKind::Worker | ProcessKind::Probe | ProcessKind::Reviewer => {
            let child = inner.children.get(&claims.process_id).ok_or_else(|| {
                PolicyError::Forbidden("Child execution is not live in kernel runtime".into())
            })?;
            let guard = child
                .lock()
                .map_err(|_| PolicyError::Internal("Child handle lock poisoned".into()))?;
            if guard.goal_id != claims.goal_id
                || guard.workspace_id != claims.workspace_id
                || guard.cancel.load(Ordering::Acquire)
            {
                return Err(PolicyError::Forbidden(
                    "Child execution is stale or cancelling".into(),
                ));
            }
        }
    }
    if !inner.tokens.is_active(claims) {
        return Err(PolicyError::Forbidden(
            "Process token was revoked or replaced".into(),
        ));
    }
    Ok(VerifiedExec {
        goal,
        process,
        budget_allows,
    })
}
