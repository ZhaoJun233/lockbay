use lockbay_core::{GoalId, ProcessId};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// Per-goal serialization plus permission-epoch tracking for stale descendant refusal.
#[derive(Default)]
pub(super) struct GoalCoordinator {
    locks: Mutex<HashMap<GoalId, Arc<Mutex<()>>>>,
    cleanup_locks: Mutex<HashMap<GoalId, Arc<Mutex<()>>>>,
    epochs: Mutex<HashMap<GoalId, u64>>,
    process_epochs: Mutex<HashMap<ProcessId, (GoalId, u64)>>,
}

impl GoalCoordinator {
    pub(super) fn goal_lock(&self, goal_id: &GoalId) -> Arc<Mutex<()>> {
        self.locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(goal_id.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    pub(super) fn cleanup_lock(&self, goal_id: &GoalId) -> Arc<Mutex<()>> {
        self.cleanup_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(goal_id.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    pub(super) fn current_epoch(&self, goal_id: &GoalId) -> u64 {
        self.epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(goal_id)
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn bump_epoch(&self, goal_id: &GoalId) -> u64 {
        let mut guard = self.epochs.lock().unwrap_or_else(|e| e.into_inner());
        let next = guard.get(goal_id).copied().unwrap_or(0).wrapping_add(1);
        guard.insert(goal_id.clone(), next);
        next
    }

    pub(super) fn register_process(&self, proc_id: &ProcessId, goal_id: &GoalId) {
        let epoch = self.current_epoch(goal_id);
        self.process_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(proc_id.clone(), (goal_id.clone(), epoch));
    }

    pub(super) fn process_valid(&self, proc_id: &ProcessId, goal_id: &GoalId) -> bool {
        let current = self.current_epoch(goal_id);
        self.process_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(proc_id)
            .is_none_or(|(gid, epoch)| gid == goal_id && *epoch == current)
    }

    /// 严格登记检查：仅在当前 epoch 下存在该进程登记时返回 true。
    pub(super) fn is_registered(&self, proc_id: &ProcessId, goal_id: &GoalId) -> bool {
        let current = self.current_epoch(goal_id);
        self.process_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(proc_id)
            .is_some_and(|(gid, epoch)| gid == goal_id && *epoch == current)
    }

    pub(super) fn forget_process(&self, proc_id: &ProcessId) {
        self.process_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(proc_id);
    }
}
