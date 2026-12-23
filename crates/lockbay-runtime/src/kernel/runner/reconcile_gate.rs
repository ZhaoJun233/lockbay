use crate::artifacts::{ArtifactError as E, Result};
use std::{
    collections::HashMap,
    sync::{Condvar, Mutex, MutexGuard},
};

/// 对账调用结果：本次真实执行、等待他人完成，或同代次已完成而直接跳过。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconcileRunState {
    Executed,
    WaitedForCompletion,
    AlreadyReconciled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SlotState {
    InProgress,
    Done,
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ReconcileSlot {
    lease_gen: u64,
    state: SlotState,
}

/// 工作区租约单次对账闸口：同 `(workspace_id, lease_gen)` 只执行一次，
/// 对账期间 `wait_until_ready` 阻塞新 `spawn`/GC/Teardown。
#[derive(Debug)]
pub struct WorkspaceReconcileGate {
    slots: Mutex<HashMap<String, ReconcileSlot>>,
    ready: Condvar,
}

impl Default for WorkspaceReconcileGate {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkspaceReconcileGate {
    pub fn new() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
            ready: Condvar::new(),
        }
    }

    /// 同一租约代次仅执行一次对账；并发调用在闸口阻塞等待结果，失败后可显式重试。
    pub fn reconcile_once<F>(
        &self,
        workspace_id: &str,
        lease_gen: u64,
        run: F,
    ) -> Result<ReconcileRunState>
    where
        F: FnOnce() -> Result<()>,
    {
        let mut slots = self.lock()?;
        let mut waited = false;
        loop {
            let current = slots
                .get(workspace_id)
                .map(|slot| (slot.lease_gen, slot.state.clone()));
            match current {
                Some((slot_gen, SlotState::InProgress)) if slot_gen == lease_gen => {
                    waited = true;
                    slots = self.wait(slots)?;
                }
                Some((slot_gen, SlotState::Done)) if slot_gen == lease_gen => {
                    return Ok(if waited {
                        ReconcileRunState::WaitedForCompletion
                    } else {
                        ReconcileRunState::AlreadyReconciled
                    });
                }
                Some((slot_gen, SlotState::Failed(msg))) if slot_gen == lease_gen && waited => {
                    return Err(E::Conflict(format!(
                        "workspace reconcile failed for {workspace_id} lease {lease_gen}: {msg}"
                    )));
                }
                Some((slot_gen, SlotState::Failed(_))) if slot_gen == lease_gen => break,
                Some((slot_gen, SlotState::InProgress)) if slot_gen < lease_gen => {
                    slots = self.wait(slots)?;
                }
                Some((slot_gen, _)) if slot_gen > lease_gen => {
                    return Err(E::Conflict(format!(
                        "stale workspace reconcile lease generation {lease_gen} < {slot_gen}"
                    )));
                }
                Some(_) => break,
                None => break,
            }
        }
        slots.insert(
            workspace_id.to_owned(),
            ReconcileSlot {
                lease_gen,
                state: SlotState::InProgress,
            },
        );
        drop(slots);

        let mut guard = InFlightGuard {
            gate: self,
            workspace_id,
            lease_gen,
            armed: true,
        };
        let outcome = run();
        let mut slots = self.lock_recover();
        let next_state = match &outcome {
            Ok(()) => SlotState::Done,
            Err(err) => SlotState::Failed(err.to_string()),
        };
        if let Some(slot) = slots.get_mut(workspace_id)
            && slot.lease_gen == lease_gen
            && matches!(slot.state, SlotState::InProgress)
        {
            slot.state = next_state;
        }
        guard.armed = false;
        self.ready.notify_all();
        outcome?;
        Ok(ReconcileRunState::Executed)
    }

    /// 阻塞直至该租约代次对账完成；未对账、上次失败或跨代次均显式报错不放行。
    pub fn wait_until_ready(&self, workspace_id: &str, lease_gen: u64) -> Result<()> {
        let mut slots = self.lock()?;
        loop {
            let Some(slot) = slots.get(workspace_id) else {
                return Err(E::Conflict(format!(
                    "workspace {workspace_id} has not been reconciled for lease {lease_gen}"
                )));
            };
            let slot_gen = slot.lease_gen;
            let state = slot.state.clone();
            if slot_gen > lease_gen {
                return Err(E::Conflict(format!(
                    "stale workspace lease generation {lease_gen} < {slot_gen}"
                )));
            }
            if slot_gen < lease_gen {
                if matches!(state, SlotState::InProgress) {
                    slots = self.wait(slots)?;
                    continue;
                }
                return Err(E::Conflict(format!(
                    "workspace {workspace_id} reconciled lease {slot_gen} does not cover lease {lease_gen}"
                )));
            }
            match state {
                SlotState::Done => return Ok(()),
                SlotState::Failed(msg) => {
                    return Err(E::Conflict(format!(
                        "workspace {workspace_id} reconcile failed for lease {lease_gen}: {msg}"
                    )));
                }
                SlotState::InProgress => slots = self.wait(slots)?,
            }
        }
    }

    /// 工作区关闭或租约切代时清理旧状态并唤醒等待者。
    pub fn invalidate(&self, workspace_id: &str) {
        let mut slots = self.lock_recover();
        slots.remove(workspace_id);
        drop(slots);
        self.ready.notify_all();
    }

    /// 仅当该 `(workspace_id, lease_gen)` 已成功完成对账时返回 `true`。
    pub fn is_reconciled(&self, workspace_id: &str, lease_gen: u64) -> bool {
        let slots = self.lock_recover();
        matches!(
            slots.get(workspace_id),
            Some(ReconcileSlot {
                lease_gen: slot_gen,
                state: SlotState::Done
            }) if *slot_gen == lease_gen
        )
    }

    fn lock(&self) -> Result<MutexGuard<'_, HashMap<String, ReconcileSlot>>> {
        self.slots
            .lock()
            .map_err(|_| E::Conflict("reconcile gate lock poisoned".into()))
    }

    fn lock_recover(&self) -> MutexGuard<'_, HashMap<String, ReconcileSlot>> {
        self.slots
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn wait<'a>(
        &self,
        slots: MutexGuard<'a, HashMap<String, ReconcileSlot>>,
    ) -> Result<MutexGuard<'a, HashMap<String, ReconcileSlot>>> {
        self.ready
            .wait(slots)
            .map_err(|_| E::Conflict("reconcile gate condvar poisoned".into()))
    }
}

/// panic 兜底：闭包展开时把槽位标记为 `Failed` 并通知等待者，防止永久阻塞。
struct InFlightGuard<'a> {
    gate: &'a WorkspaceReconcileGate,
    workspace_id: &'a str,
    lease_gen: u64,
    armed: bool,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut slots = self.gate.lock_recover();
        if let Some(slot) = slots.get_mut(self.workspace_id)
            && slot.lease_gen == self.lease_gen
            && matches!(slot.state, SlotState::InProgress)
        {
            slot.state = SlotState::Failed("reconcile_panicked".into());
        }
        drop(slots);
        self.gate.ready.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{
            Arc, Barrier,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
        time::Duration,
    };

    #[test]
    fn concurrent_same_lease_runs_once() {
        let gate = Arc::new(WorkspaceReconcileGate::new());
        let runs = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(2));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let mut handles = Vec::new();
        for _ in 0..4 {
            let gate = Arc::clone(&gate);
            let runs = Arc::clone(&runs);
            let barrier = Arc::clone(&barrier);
            let entered_tx = entered_tx.clone();
            handles.push(thread::spawn(move || {
                gate.reconcile_once("ws-a", 3, || {
                    runs.fetch_add(1, Ordering::SeqCst);
                    let _ = entered_tx.send(());
                    barrier.wait();
                    Ok(())
                })
            }));
        }
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|e| panic!("reconcile did not start: {e}"));
        thread::sleep(Duration::from_millis(80));
        barrier.wait();
        let results: Vec<_> = handles
            .into_iter()
            .map(|h| h.join().unwrap_or_else(|_| panic!("thread panicked")))
            .collect();
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let executed = results
            .iter()
            .filter(|r| matches!(r, Ok(ReconcileRunState::Executed)))
            .count();
        assert_eq!(executed, 1);
        for result in results {
            let state = result.unwrap_or_else(|e| panic!("reconcile failed: {e}"));
            assert!(matches!(
                state,
                ReconcileRunState::Executed
                    | ReconcileRunState::WaitedForCompletion
                    | ReconcileRunState::AlreadyReconciled
            ));
        }
        assert!(gate.is_reconciled("ws-a", 3));
    }

    #[test]
    fn repeated_call_after_done_returns_already_reconciled() {
        let gate = WorkspaceReconcileGate::new();
        let runs = AtomicUsize::new(0);
        let first = gate.reconcile_once("ws-a", 1, || {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        assert_eq!(
            first.unwrap_or_else(|e| panic!("first: {e}")),
            ReconcileRunState::Executed
        );
        let second = gate.reconcile_once("ws-a", 1, || {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        assert_eq!(
            second.unwrap_or_else(|e| panic!("second: {e}")),
            ReconcileRunState::AlreadyReconciled
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert!(gate.wait_until_ready("ws-a", 1).is_ok());
    }

    #[test]
    fn wait_until_ready_blocks_until_in_flight_completes() {
        let gate = Arc::new(WorkspaceReconcileGate::new());
        let barrier = Arc::new(Barrier::new(2));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let runner = {
            let gate = Arc::clone(&gate);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                gate.reconcile_once("ws-a", 2, || {
                    let _ = started_tx.send(());
                    barrier.wait();
                    Ok(())
                })
            })
        };
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|e| panic!("reconcile did not start: {e}"));
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let waiter = {
            let gate = Arc::clone(&gate);
            thread::spawn(move || {
                let result = gate.wait_until_ready("ws-a", 2);
                let _ = done_tx.send(result);
            })
        };
        assert!(
            done_rx.recv_timeout(Duration::from_millis(150)).is_err(),
            "wait_until_ready must block while reconcile is in progress"
        );
        barrier.wait();
        let ready = done_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|e| panic!("waiter did not wake: {e}"));
        assert!(ready.is_ok());
        runner
            .join()
            .unwrap_or_else(|_| panic!("runner panicked"))
            .unwrap_or_else(|e| panic!("reconcile failed: {e}"));
        waiter.join().unwrap_or_else(|_| panic!("waiter panicked"));
    }

    #[test]
    fn failure_is_retriable_and_panic_does_not_deadlock() {
        let gate = Arc::new(WorkspaceReconcileGate::new());
        let failed = gate.reconcile_once("ws-fail", 1, || Err(E::Conflict("boom".into())));
        assert!(failed.is_err());
        assert!(!gate.is_reconciled("ws-fail", 1));
        assert!(gate.wait_until_ready("ws-fail", 1).is_err());
        let retried = gate.reconcile_once("ws-fail", 1, || Ok(()));
        assert_eq!(
            retried.unwrap_or_else(|e| panic!("retry: {e}")),
            ReconcileRunState::Executed
        );
        assert!(gate.is_reconciled("ws-fail", 1));

        let barrier = Arc::new(Barrier::new(2));
        let panicker = {
            let gate = Arc::clone(&gate);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                gate.reconcile_once("ws-panic", 1, || {
                    barrier.wait();
                    panic!("intentional panic");
                })
            })
        };
        let (waiter_tx, waiter_rx) = std::sync::mpsc::channel();
        let waiter = {
            let gate = Arc::clone(&gate);
            thread::spawn(move || {
                let _ = waiter_tx.send(gate.wait_until_ready("ws-panic", 1));
            })
        };
        thread::sleep(Duration::from_millis(80));
        barrier.wait();
        assert!(
            panicker.join().is_err(),
            "panicking reconcile must propagate unwind"
        );
        let waiter_result = waiter_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|e| panic!("panic must wake waiters: {e}"));
        assert!(waiter_result.is_err());
        waiter.join().unwrap_or_else(|_| panic!("waiter panicked"));
        assert!(!gate.is_reconciled("ws-panic", 1));
        let recovered = gate.reconcile_once("ws-panic", 1, || Ok(()));
        assert_eq!(
            recovered.unwrap_or_else(|e| panic!("retry after panic: {e}")),
            ReconcileRunState::Executed
        );
        assert!(gate.wait_until_ready("ws-panic", 1).is_ok());
    }

    #[test]
    fn new_lease_generation_reruns_and_invalidate_clears_state() {
        let gate = WorkspaceReconcileGate::new();
        let runs = AtomicUsize::new(0);
        let bump = || {
            runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        };
        assert_eq!(
            gate.reconcile_once("ws-gen", 1, bump)
                .unwrap_or_else(|e| panic!("{e}")),
            ReconcileRunState::Executed
        );
        assert_eq!(
            gate.reconcile_once("ws-gen", 2, bump)
                .unwrap_or_else(|e| panic!("{e}")),
            ReconcileRunState::Executed
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert!(gate.is_reconciled("ws-gen", 2));
        assert!(!gate.is_reconciled("ws-gen", 1));
        assert!(gate.wait_until_ready("ws-gen", 2).is_ok());
        assert!(gate.wait_until_ready("ws-gen", 1).is_err());
        assert!(
            gate.reconcile_once("ws-gen", 1, bump).is_err(),
            "stale lease generation must be rejected"
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        gate.invalidate("ws-gen");
        assert!(!gate.is_reconciled("ws-gen", 2));
        assert!(gate.wait_until_ready("ws-gen", 2).is_err());
        assert_eq!(
            gate.reconcile_once("ws-gen", 2, bump)
                .unwrap_or_else(|e| panic!("{e}")),
            ReconcileRunState::Executed
        );
        assert_eq!(runs.load(Ordering::SeqCst), 3);
    }
}
