use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::{GoalId, ProcessId};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

type SpawnMap = HashMap<ProcessId, (GoalId, bool)>;

/// 原子追踪在途派生进程 `(ProcessId -> (GoalId, is_child))`，同时杜绝并发超额与 GC 误删。
/// 停机封锁标志与预留共用同一互斥锁，确保“检查停机”与“占用预留”之间无竞态窗口。
pub(super) struct SpawningSet {
    map: Arc<Mutex<SpawnMap>>,
    blocked: Arc<AtomicBool>,
}

impl Default for SpawningSet {
    fn default() -> Self {
        Self {
            map: Arc::default(),
            blocked: Arc::new(AtomicBool::new(false)),
        }
    }
}

pub(super) struct SpawnReservation {
    set: Arc<Mutex<SpawnMap>>,
    proc_id: ProcessId,
}

impl Drop for SpawnReservation {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.proc_id);
    }
}

fn shutdown_error() -> E {
    E::Conflict("Daemon is shutting down".into())
}

impl SpawningSet {
    /// 在预留互斥锁内置位停机封锁；此后任何预留都原子拒绝。
    pub(super) fn block(&self) {
        let _guard = self.map.lock().unwrap_or_else(|e| e.into_inner());
        self.blocked.store(true, Ordering::Release);
    }

    pub(super) fn is_blocked(&self) -> bool {
        self.blocked.load(Ordering::Acquire)
    }

    pub(super) fn reserve_root(
        &self,
        proc_id: ProcessId,
        goal_id: GoalId,
    ) -> Result<SpawnReservation> {
        let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if self.blocked.load(Ordering::Acquire) {
            return Err(shutdown_error());
        }
        map.insert(proc_id.clone(), (goal_id, false));
        Ok(SpawnReservation {
            set: Arc::clone(&self.map),
            proc_id,
        })
    }

    pub(super) fn try_reserve_child(
        &self,
        proc_id: ProcessId,
        goal_id: GoalId,
        live_children: &HashSet<ProcessId>,
        max_children: usize,
    ) -> Result<SpawnReservation> {
        let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if self.blocked.load(Ordering::Acquire) {
            return Err(shutdown_error());
        }
        let in_flight = map
            .iter()
            .filter(|(pid, (gid, is_child))| {
                *gid == goal_id && *is_child && !live_children.contains(*pid)
            })
            .count();
        if live_children.len().saturating_add(in_flight) >= max_children {
            return Err(E::Conflict(format!(
                "Maximum concurrent child processes per goal ({max_children}) reached"
            )));
        }
        map.insert(proc_id.clone(), (goal_id, true));
        Ok(SpawnReservation {
            set: Arc::clone(&self.map),
            proc_id,
        })
    }

    pub(super) fn reservations(&self) -> Vec<(ProcessId, GoalId)> {
        self.map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(pid, (gid, _))| (pid.clone(), gid.clone()))
            .collect()
    }
    pub(super) fn snapshot(&self) -> crate::artifacts::Result<Vec<ProcessId>> {
        Ok(self
            .map
            .lock()
            .map_err(|_| {
                crate::artifacts::ArtifactError::Conflict("spawning registry poisoned".into())
            })?
            .keys()
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawning_set_enforces_concurrent_child_quota_atomically() {
        let set = SpawningSet::default();
        let gid: GoalId = "goal-quota1".parse().unwrap_or_else(|_| unreachable!());
        let other: GoalId = "goal-quota2".parse().unwrap_or_else(|_| unreachable!());
        let empty = HashSet::new();

        let r1 = set.try_reserve_child(
            "proc-c1".parse().unwrap_or_else(|_| unreachable!()),
            gid.clone(),
            &empty,
            2,
        );
        let r2 = set.try_reserve_child(
            "proc-c2".parse().unwrap_or_else(|_| unreachable!()),
            gid.clone(),
            &empty,
            2,
        );
        assert!(r1.is_ok());
        assert!(r2.is_ok());
        let r3 = set.try_reserve_child(
            "proc-c3".parse().unwrap_or_else(|_| unreachable!()),
            gid.clone(),
            &empty,
            2,
        );
        assert!(matches!(r3, Err(E::Conflict(_))));
        // 不同 Goal 独立计数。
        let r_other = set.try_reserve_child(
            "proc-o1".parse().unwrap_or_else(|_| unreachable!()),
            other,
            &empty,
            2,
        );
        assert!(r_other.is_ok());
        // 释放一个名额后可继续预留。
        drop(r1);
        let r4 = set.try_reserve_child(
            "proc-c4".parse().unwrap_or_else(|_| unreachable!()),
            gid,
            &empty,
            2,
        );
        assert!(r4.is_ok());
    }

    #[test]
    fn blocked_spawning_set_rejects_root_and_child_reservations() {
        let set = SpawningSet::default();
        let gid: GoalId = "goal-block1".parse().unwrap_or_else(|_| unreachable!());
        let pid: ProcessId = "proc-b1".parse().unwrap_or_else(|_| unreachable!());
        let child: ProcessId = "proc-b2".parse().unwrap_or_else(|_| unreachable!());
        set.block();
        let root = set.reserve_root(pid, gid.clone());
        assert!(matches!(root, Err(E::Conflict(_))));
        let kid = set.try_reserve_child(child, gid, &HashSet::new(), 4);
        assert!(matches!(kid, Err(E::Conflict(_))));
        assert!(set.reservations().is_empty());
    }
}
