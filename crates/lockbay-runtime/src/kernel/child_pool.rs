use super::{
    budget_tracker::flush_usage_state, child_proc::LiveChild, handoff::reap_in_db,
    service::KernelInner, token::ProcessTokenRegistry,
};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::{GoalId, ProcessId, ProcessState};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};

/// 统一管理活跃派生子进程（Worker / Probe / Reviewer）及 `await` 唤醒条件变量。
#[derive(Default)]
pub(super) struct ChildPool {
    live: Mutex<HashMap<ProcessId, Arc<Mutex<LiveChild>>>>,
    state_epoch: Mutex<u64>,
    state_cv: Condvar,
}

impl ChildPool {
    pub(super) fn checked_ids(&self) -> crate::artifacts::Result<Vec<ProcessId>> {
        Ok(self
            .live
            .lock()
            .map_err(|_| {
                crate::artifacts::ArtifactError::Conflict("child registry poisoned".into())
            })?
            .keys()
            .cloned()
            .collect())
    }

    pub(super) fn insert(&self, proc_id: ProcessId, child: Arc<Mutex<LiveChild>>) {
        let mut guard = self.live.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(proc_id, child);
    }

    pub(super) fn get(&self, proc_id: &ProcessId) -> Option<Arc<Mutex<LiveChild>>> {
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(proc_id)
            .cloned()
    }

    pub(super) fn remove(&self, proc_id: &ProcessId) -> Option<Arc<Mutex<LiveChild>>> {
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(proc_id)
    }

    pub(super) fn live_ids_for_goal(&self, goal_id: &GoalId) -> HashSet<ProcessId> {
        let guard = self.live.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .iter()
            .filter(|(_, arc)| arc.lock().is_ok_and(|c| c.goal_id == *goal_id))
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub(super) fn all_handles(&self) -> Vec<Arc<Mutex<LiveChild>>> {
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    pub(super) fn epoch(&self) -> u64 {
        *self.state_epoch.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn notify_changed(&self) {
        let mut epoch = self.state_epoch.lock().unwrap_or_else(|e| e.into_inner());
        *epoch = epoch.wrapping_add(1);
        self.state_cv.notify_all();
    }

    pub(super) fn wait_changed(&self, seen_epoch: u64, timeout: Duration) {
        let guard = self.state_epoch.lock().unwrap_or_else(|e| e.into_inner());
        if *guard == seen_epoch {
            let _ = self.state_cv.wait_timeout(guard, timeout);
        }
    }

    pub(super) fn cancel_goal_children(
        &self,
        inner: &Arc<KernelInner>,
        goal_id: &GoalId,
    ) -> Result<()> {
        self.cancel_goal_children_reason(
            inner,
            goal_id,
            ProcessState::Cancelled,
            "Cancelled with parent goal",
        )
    }

    pub(super) fn cancel_goal_children_reason(
        &self,
        inner: &Arc<KernelInner>,
        goal_id: &GoalId,
        terminal: ProcessState,
        reason: &str,
    ) -> Result<()> {
        let victims: Vec<Arc<Mutex<LiveChild>>> = {
            let mut guard = self
                .live
                .lock()
                .map_err(|_| E::Conflict("child pool poisoned".into()))?;
            let mut ids = Vec::new();
            for (id, arc) in guard.iter() {
                let child = arc
                    .lock()
                    .map_err(|_| E::Conflict("child lock poisoned".into()))?;
                if child.goal_id == *goal_id {
                    ids.push(id.clone());
                }
            }
            ids.into_iter().filter_map(|id| guard.remove(&id)).collect()
        };
        for arc in victims {
            let (pid, ws_id, db_path, elapsed_ms) = {
                let mut child = arc
                    .lock()
                    .map_err(|_| E::Conflict("child lock poisoned".into()))?;
                let ms = child.clock.elapsed_ms();
                child.kill_tree();
                (
                    child.process_id.clone(),
                    child.workspace_id.clone(),
                    child.db_path.clone(),
                    ms,
                )
            };
            inner.budgets.add_retired_ms(goal_id, elapsed_ms);
            inner.tokens.revoke_process(&pid);
            inner.coord.forget_process(&pid);
            flush_usage_state(&db_path, goal_id, &pid)?;
            let mut board = crate::kernel::board_pool::checkout(&db_path)
                .map_err(crate::tasks::map_board_err)?;
            board
                .cancel_open_asks(&pid)
                .map_err(crate::tasks::map_board_err)?;
            reap_in_db(
                inner,
                &mut board,
                &ws_id,
                &pid,
                (terminal, reason.to_owned()),
            )?;
        }
        self.notify_changed();
        Ok(())
    }

    pub(super) fn kill_workspace_children(
        &self,
        tokens: &ProcessTokenRegistry,
        workspace_id: &str,
    ) {
        let victims: Vec<Arc<Mutex<LiveChild>>> = {
            let mut guard = self.live.lock().unwrap_or_else(|e| e.into_inner());
            let ids: Vec<_> = guard
                .iter()
                .filter(|(_, arc)| arc.lock().is_ok_and(|c| c.workspace_id == workspace_id))
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter().filter_map(|id| guard.remove(&id)).collect()
        };
        for arc in victims {
            if let Ok(mut child) = arc.lock() {
                tokens.revoke_process(&child.process_id);
                child.kill_tree();
            }
        }
        self.notify_changed();
    }

    pub(super) fn kill_all(&self, tokens: &ProcessTokenRegistry) {
        let drained: Vec<_> = self
            .live
            .lock()
            .map(|mut guard| guard.drain().map(|(_, v)| v).collect())
            .unwrap_or_default();
        for arc in drained {
            if let Ok(mut child) = arc.lock() {
                tokens.revoke_process(&child.process_id);
                child.kill_tree();
            }
        }
        self.notify_changed();
    }
}
