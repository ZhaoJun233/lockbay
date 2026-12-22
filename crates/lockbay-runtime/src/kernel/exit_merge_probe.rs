use super::super::{exec_handle::RootState, root_guard::RootConfig, service::KernelInner};
use super::ExitProbe;
use lockbay_core::ProcessId;
use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

/// 等待真实 OS 退出码；超时或执行序号过期时明确返回未退出/过期，绝不以 EOF 代替 exit。
pub(crate) fn probe_root_exit(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    proc_id: &ProcessId,
    exec_seq: u64,
    timeout: Duration,
) -> ExitProbe {
    let deadline = Instant::now() + timeout;
    loop {
        let arc = inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&cfg.goal_id)
            .cloned();
        let Some(arc) = arc else {
            return ExitProbe::stale();
        };
        let (poll, turn_scoped) = {
            let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
            if live.process_id != *proc_id
                || live.exec_seq != exec_seq
                || live.state == RootState::Draining
            {
                return ExitProbe::stale();
            }
            let turn_scoped = live.turn_scoped();
            let Some(exec) = live.exec.as_mut() else {
                return ExitProbe::stale();
            };
            if exec.exec_seq != exec_seq {
                return ExitProbe::stale();
            }
            (exec.handle.try_wait(), turn_scoped)
        };
        match poll {
            Ok(Some(facts)) => {
                return ExitProbe {
                    stale: false,
                    exited: true,
                    exit_code: facts.exit_code,
                    exit_success: facts.success,
                    turn_scoped,
                };
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    return ExitProbe {
                        stale: false,
                        exited: false,
                        exit_code: None,
                        exit_success: false,
                        turn_scoped,
                    };
                }
                thread::sleep(Duration::from_millis(20));
            }
            Err(error) => {
                tracing::error!(%error, "root exit probe failed");
                return ExitProbe {
                    stale: false,
                    exited: false,
                    exit_code: None,
                    exit_success: false,
                    turn_scoped,
                };
            }
        }
    }
}
