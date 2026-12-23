use super::{
    child_monitor::StartedExec, child_proc::ExecClock, exec_lifecycle::ExecRecordGuard,
    input_queue::InputQueue, root_guard::RootConfig, runner::RunningExec,
    spawning::SpawnReservation,
};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::ProcessId;
use lockbay_store::ProcessExecState;
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[path = "exec_handle_deliver.rs"]
mod deliver;
#[path = "exec_handle_state.rs"]
mod state;

pub(super) use deliver::{
    DeliveryMode, StatusNote, deliver_line, deliver_then_status, delivery_mode, may_enter_idle,
};
pub(super) use state::{enter_idle_for_turn_checked, is_current_exec, update_running_state};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RootState {
    Running,
    IdleForTurn,
    Draining,
}

/// 单轮 OS 执行实例：每轮分配单调 exec_seq，隔离迟到监控回调。
pub(super) struct RootExec {
    pub exec_seq: u64,
    pub handle: Box<dyn RunningExec>,
    pub cancel: Arc<AtomicBool>,
    pub record: ExecRecordGuard,
}

impl RootExec {
    pub(super) fn kill_tree(&mut self) {
        self.cancel.store(true, Ordering::Release);
        let already_exited = self.handle.try_wait().ok().flatten().is_some();
        match self.handle.terminate_and_wait() {
            Ok(_) => self.record.finish(if already_exited {
                ProcessExecState::Exited
            } else {
                ProcessExecState::Terminated
            }),
            Err(error) => {
                tracing::error!(%error, "root terminate failed");
                self.record.mark_unresolved();
            }
        }
    }
}

impl Drop for RootExec {
    fn drop(&mut self) {
        self.kill_tree();
    }
}

pub(super) struct TurnRequest<'a> {
    pub cfg: &'a RootConfig,
    pub proc_id: &'a ProcessId,
    pub cwd: &'a Path,
    pub generation: u32,
    pub exec_seq: u64,
    pub input: &'a str,
}

pub(super) struct TurnStart {
    pub started: StartedExec,
    pub reservation: SpawnReservation,
}

pub(super) type TurnLauncher = dyn Fn(&TurnRequest<'_>) -> Result<TurnStart> + Send + Sync;
pub(super) type RunningHook = dyn Fn(&RootConfig, &ProcessId) + Send + Sync;

/// 逻辑 Root 会话：固定 process_id/cwd/turns/permission_mode，与每轮 OS 执行实例分离。
pub(super) struct LiveRoot {
    pub process_id: ProcessId,
    pub generation: u32,
    pub turns: u32,
    pub config: RootConfig,
    pub cancel: Arc<AtomicBool>,
    pub clock: ExecClock,
    pub stdin: Option<Arc<InputQueue>>,
    pub state: RootState,
    pub exec_seq: u64,
    pub cwd: PathBuf,
    pub single_turn: bool,
    pub launcher: Option<Arc<TurnLauncher>>,
    pub on_running: Option<Arc<RunningHook>>,
    pub exec: Option<RootExec>,
}

pub(super) fn provider_turn_scoped(preset_id: &str, custom_cmd: Option<&str>) -> bool {
    let has_custom = custom_cmd.is_some_and(|cmd| !cmd.trim().is_empty());
    !has_custom
        && super::drivers::driver_for(preset_id)
            .is_ok_and(|driver| driver.meta().turn_scoped_native)
}

impl LiveRoot {
    pub(super) fn turn_scoped(&self) -> bool {
        self.single_turn
            || provider_turn_scoped(&self.config.preset_id, self.config.custom_cmd.as_deref())
    }

    /// 验证输入与投递能力；不支持/忙态直接返回 Conflict。
    pub(super) fn preflight(&self, text: &str) -> Result<()> {
        super::input_queue::validate_input(text)?;
        match delivery_mode(self.state, self.turn_scoped(), self.stdin.is_some())? {
            DeliveryMode::Queue => {
                let Some(queue) = self.stdin.as_ref() else {
                    return Err(E::Conflict("Root process stdin closed".into()));
                };
                queue.check_open(text)
            }
            DeliveryMode::StartTurn => Ok(()),
        }
    }

    /// 消息投递预检：叠加 shell 策略门禁，任何成功事件落盘前必须调用。
    pub(super) fn preflight_message(&self, text: &str) -> Result<()> {
        super::input_queue::validate_input(text)?;
        if super::drivers::driver_for(&self.config.preset_id)
            .is_ok_and(|driver| driver.meta().command_policy)
            && !matches!(
                self.config
                    .policy_gate
                    .evaluate_command(text, &self.config.repo_root),
                super::policy_gate::GateDecision::Allow
            )
        {
            return Err(E::Forbidden(
                "shell command blocked by policy (approval required or read-only reference)".into(),
            ));
        }
        self.preflight(text)
    }

    /// 兼容 ipc/reviewer 在持锁状态下的同步投递；消息主路径统一走 `deliver_line`。
    pub(super) fn send_line(&mut self, text: &str) -> Result<()> {
        self.preflight(text)?;
        match delivery_mode(self.state, self.turn_scoped(), self.stdin.is_some())? {
            DeliveryMode::Queue => {
                let Some(queue) = self.stdin.as_ref() else {
                    return Err(E::Conflict("Root process stdin closed".into()));
                };
                queue.send_line(text)
            }
            DeliveryMode::StartTurn => {
                let launcher = self
                    .launcher
                    .clone()
                    .ok_or_else(|| E::Conflict("Root cannot start another turn".into()))?;
                let next_seq = self.exec_seq.wrapping_add(1);
                let TurnStart {
                    started,
                    reservation,
                } = launcher(&TurnRequest {
                    cfg: &self.config,
                    proc_id: &self.process_id,
                    cwd: &self.cwd,
                    generation: self.generation,
                    exec_seq: next_seq,
                    input: text,
                })?;
                let gate = started.gate.clone();
                self.exec_seq = next_seq;
                self.cancel = Arc::clone(&started.cancel);
                self.stdin = Some(Arc::new(started.stdin));
                self.state = RootState::Running;
                self.exec = Some(started.exec);
                self.clock.resume();
                drop(reservation);
                if let Some(hook) = &self.on_running {
                    hook(&self.config, &self.process_id);
                }
                gate.commit();
                Ok(())
            }
        }
    }

    pub(super) fn kill_tree(&mut self) {
        self.state = RootState::Draining;
        self.cancel
            .store(true, std::sync::atomic::Ordering::Release);
        self.clock.pause();
        self.stdin.take();
        if let Some(mut exec) = self.exec.take() {
            exec.kill_tree();
        }
    }
}

impl Drop for LiveRoot {
    fn drop(&mut self) {
        self.kill_tree();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, mpsc};
    use std::time::Duration;
    use tempfile::tempdir;

    #[test]
    fn delivery_mode_rejects_busy_draining_and_closed_roots() {
        assert!(matches!(
            delivery_mode(RootState::Running, false, true),
            Ok(DeliveryMode::Queue)
        ));
        assert!(matches!(
            delivery_mode(RootState::Running, true, true),
            Err(E::Conflict(_))
        ));
        assert!(matches!(
            delivery_mode(RootState::Running, false, false),
            Err(E::Conflict(_))
        ));
        assert!(matches!(
            delivery_mode(RootState::Draining, false, true),
            Err(E::Conflict(_))
        ));
        assert!(matches!(
            delivery_mode(RootState::IdleForTurn, true, false),
            Ok(DeliveryMode::StartTurn)
        ));
    }

    #[test]
    fn native_provider_is_turn_scoped_while_trusted_custom_script_stays_persistent() {
        assert!(provider_turn_scoped("claude", None));
        assert!(provider_turn_scoped("codex", Some("  ")));
        assert!(!provider_turn_scoped("claude", Some("python -u root.py")));
        assert!(!provider_turn_scoped("custom", Some("python -u root.py")));
        assert!(!provider_turn_scoped("shell", None));
    }

    #[test]
    fn failed_protocol_terminal_can_never_enter_idle_or_complete_turn() {
        use super::super::exit_merge::TerminalFrameOutcome;
        assert!(!may_enter_idle(TerminalFrameOutcome::Failed));
        assert!(!may_enter_idle(TerminalFrameOutcome::None));
        assert!(may_enter_idle(TerminalFrameOutcome::Success));
    }

    #[test]
    fn start_turn_launch_holds_neither_live_nor_slow_io_under_lock() {
        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let kernel = crate::kernel::service::AgentOsKernel::new(temp.path().join("data"), 0, None);
        let _ = std::fs::create_dir_all(temp.path().join("repo"));
        let goal_id: lockbay_core::GoalId =
            "goal-bee2lock".parse().unwrap_or_else(|_| unreachable!());
        let proc_id: ProcessId = "proc-bee2lock".parse().unwrap_or_else(|_| unreachable!());
        let arc = Arc::new(Mutex::new(LiveRoot {
            process_id: proc_id.clone(),
            generation: 1,
            turns: 1,
            config: test_config(&temp.path().join("repo"), &goal_id),
            cancel: Arc::new(AtomicBool::new(false)),
            clock: ExecClock::start_running(),
            stdin: None,
            state: RootState::IdleForTurn,
            exec_seq: 1,
            cwd: temp.path().join("repo"),
            single_turn: true,
            launcher: None,
            on_running: None,
            exec: None,
        }));
        // 模拟慢启动：launcher 阻塞但不持有 live 锁，另一线程必须在阻塞期间拿到 live 锁。
        let (entered_tx, entered_rx) = mpsc::channel();
        let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let release_launcher = Arc::clone(&release);
        let launcher: Arc<TurnLauncher> = Arc::new(move |_| {
            let _ = entered_tx.send(());
            let (lock, cv) = &*release_launcher;
            let open = lock.lock().unwrap_or_else(|e| e.into_inner());
            let _ = cv.wait_timeout(open, Duration::from_secs(2));
            Err(E::Conflict("simulated launch failure".into()))
        });
        arc.lock().unwrap_or_else(|e| e.into_inner()).launcher = Some(launcher);
        let kernel_for_thread = kernel.clone();
        let arc_for_thread = Arc::clone(&arc);
        let handle = std::thread::spawn(move || {
            deliver_line(&kernel_for_thread.inner, &arc_for_thread, "hello")
        });
        assert!(entered_rx.recv_timeout(Duration::from_secs(2)).is_ok());
        // 若 deliver_line 在 live 锁内等待 I/O，这里会超时失败（无法在阻塞期间拿到锁）。
        let probe = Arc::clone(&arc);
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let ok = probe.lock().is_ok();
            let _ = tx.send(ok);
        });
        let locked = rx.recv_timeout(Duration::from_secs(1)).unwrap_or(false);
        assert!(
            locked,
            "live lock must not be held during start_next_turn I/O"
        );
        {
            let (lock, cv) = &*release;
            *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
            cv.notify_all();
        }
        assert!(
            handle
                .join()
                .is_ok_and(|r| matches!(r, Err(E::Conflict(_))))
        );
        let state = arc.lock().unwrap_or_else(|e| e.into_inner()).state;
        assert_eq!(
            state,
            RootState::IdleForTurn,
            "failed launch must not mutate live state"
        );
    }

    fn test_config(repo_root: &Path, goal_id: &lockbay_core::GoalId) -> RootConfig {
        use super::super::paths::PathScope;
        use super::super::policy_gate::{PolicyContext, PolicyGate};
        use lockbay_core::{CapMask, IsolationMode, PermissionMode, ProcessKind};
        let gate = PolicyGate::new(PolicyContext {
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            scope: PathScope::new(repo_root, vec![]).unwrap_or_else(|_| unreachable!()),
        })
        .unwrap_or_else(|_| unreachable!());
        RootConfig {
            workspace_id: "ws-bee2".into(),
            repo_root: repo_root.to_path_buf(),
            db_path: repo_root.join(".harness/blackboard.db"),
            goal_id: goal_id.clone(),
            prompt: "p".into(),
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            custom_cmd: None,
            isolation_mode: IsolationMode::SharedReadWrite,
            permission_mode: PermissionMode::Auto,
            skills_index_path: repo_root.join("skills.json"),
            max_turns: 4,
            context_threshold_pct: 80,
            terminals: crate::manual::Terminals::default(),
            policy_gate: gate,
            max_exec_ms: None,
        }
    }
}
