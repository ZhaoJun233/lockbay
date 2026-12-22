use super::service::KernelInner;
use lockbay_core::{GoalId, ProcessId};
#[cfg(test)]
use lockbay_store::usage::Usage;
use lockbay_store::usage::UsageAggregate;
use std::{collections::HashMap, path::Path, sync::Mutex};

mod metering_freeze;
mod metering_guard;
mod usage_decimal;
#[cfg(test)]
mod usage_flow;
mod usage_gate;
#[cfg(test)]
mod usage_key;
mod usage_meter;
#[cfg(test)]
mod usage_parse;
mod usage_raw_ledger;
#[cfg(test)]
mod usage_regression;
mod usage_session;
mod usage_state;
#[cfg(test)]
mod usage_tokens;
mod usage_v2;

pub(super) use metering_guard::{
    fail_child_metering, fail_root_metering, finish_child_pipeline, finish_pipeline_guarded,
    flush_child_guarded, flush_guarded,
};
pub(super) use usage_gate::is_crash_handoff_retry;
pub(super) use usage_session::{mark_usage_failure, pending_tokens};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UsageStatus {
    NoUsage,
    Duplicate,
    Applied,
    Stashed,
}

#[allow(unused_imports)]
pub(super) use usage_session::{clear_process_usage_state, flush_pending_usage};
#[allow(unused_imports)]
pub(super) use usage_v2::UsageSession;

/// 仅在待结算用量成功落库（或无 pending）后清理内存状态；失败时保留并向上传播。
pub(super) fn flush_usage_state(
    db: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> crate::artifacts::Result<()> {
    flush_pending_usage(db, goal_id, proc_id).map_err(crate::tasks::map_board_err)?;
    clear_process_usage_state(db, proc_id);
    Ok(())
}

#[derive(Default)]
pub(super) struct BudgetTracker {
    goal_exec_limit_ms: Mutex<HashMap<GoalId, u64>>,
    retired_exec_ms: Mutex<HashMap<GoalId, u64>>,
}

impl BudgetTracker {
    pub(super) fn set_goal_exec_limit(&self, goal_id: GoalId, limit_ms: Option<u64>) {
        if let Some(ms) = limit_ms {
            self.goal_exec_limit_ms
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(goal_id, ms);
        }
    }

    pub(super) fn goal_exec_limit(&self, goal_id: &GoalId) -> Option<u64> {
        self.goal_exec_limit_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(goal_id)
            .copied()
    }

    pub(super) fn add_retired_ms(&self, goal_id: &GoalId, ms: u64) {
        let mut guard = self
            .retired_exec_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = guard.entry(goal_id.clone()).or_insert(0);
        *entry = entry.saturating_add(ms);
    }

    pub(super) fn retired_ms(&self, goal_id: &GoalId) -> u64 {
        self.retired_exec_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(goal_id)
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn clear_goal(&self, goal_id: &GoalId) {
        self.goal_exec_limit_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(goal_id);
        self.retired_exec_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(goal_id);
    }
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> crate::artifacts::ArtifactError {
    crate::artifacts::ArtifactError::Conflict("budget lock poisoned".into())
}
pub(super) fn total_goal_exec_ms(
    inner: &KernelInner,
    gid: &GoalId,
) -> crate::artifacts::Result<u64> {
    let root = inner.roots.lock().map_err(poisoned)?.get(gid).cloned();
    let mut total = inner.budgets.retired_ms(gid);
    if let Some(root) = root {
        total = total.saturating_add(root.lock().map_err(poisoned)?.clock.elapsed_ms());
    }
    for arc in inner.children.all_handles() {
        let child = arc.lock().map_err(poisoned)?;
        if child.goal_id == *gid {
            total = total.saturating_add(child.clock.elapsed_ms());
        }
    }
    Ok(total)
}

/// 计入内存待结算 token 判断预算是否耗尽（已结算耗尽或 settled + pending 达到上限）。
#[cfg(test)]
pub(super) fn usage_exhausted_with_pending(usage: &Usage, pending: i64) -> bool {
    if usage.exhausted() {
        return true;
    }
    let pending = pending.max(0);
    pending > 0
        && usage.limits.tokens.is_some_and(|limit| {
            usage
                .tokens
                .unwrap_or(0)
                .saturating_add(i128::from(pending))
                >= i128::from(limit)
        })
}

/// 达到限额或已结算 + 暂存 token 达到上限（不含缺报待决）。
pub(super) fn aggregate_limit_reached(usage: &UsageAggregate, pending: i64) -> bool {
    if usage.exhausted() {
        return true;
    }
    let pending = pending.max(0);
    pending > 0
        && usage.limits.tokens.is_some_and(|limit| {
            usage
                .tokens
                .unwrap_or(0)
                .saturating_add(i128::from(pending))
                >= i128::from(limit)
        })
}

/// v2 双维度预算熔断：达到限额、缺报/未决阻断，或已结算 + 暂存 token 达到上限。
pub(super) fn aggregate_exhausted_with_pending(usage: &UsageAggregate, pending: i64) -> bool {
    usage.pending() || aggregate_limit_reached(usage, pending)
}

#[allow(dead_code)]
pub(super) fn goal_exhausted_with_pending(
    db: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> Result<bool, lockbay_store::BoardError> {
    let board = lockbay_store::Blackboard::read_snapshot(db)?;
    let usage = board.goal_usage_report(goal_id)?;
    Ok(aggregate_exhausted_with_pending(
        &usage,
        pending_tokens(db, proc_id),
    ))
}

/// 帧级熔断：只按限额或暂存 token 判定，不把缺报待决当作立即终止。
pub(super) fn goal_limit_reached(
    db: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> Result<bool, lockbay_store::BoardError> {
    let board = lockbay_store::Blackboard::read_snapshot(db)?;
    let usage = board.goal_usage_report(goal_id)?;
    Ok(aggregate_limit_reached(&usage, pending_tokens(db, proc_id)))
}

pub(super) fn goal_usage_exhausted(
    inner: &KernelInner,
    db: &Path,
    goal_id: &GoalId,
    usage: &UsageAggregate,
) -> crate::artifacts::Result<bool> {
    let root = inner.roots.lock().map_err(poisoned)?.get(goal_id).cloned();
    let mut pending = 0i64;
    if let Some(root) = root {
        pending = pending_tokens(db, &root.lock().map_err(poisoned)?.process_id);
    }
    for arc in inner.children.all_handles() {
        let child = arc.lock().map_err(poisoned)?;
        if child.goal_id == *goal_id && child.db_path == db {
            pending = pending.saturating_add(pending_tokens(db, &child.process_id));
        }
    }
    Ok(aggregate_limit_reached(usage, pending))
}
