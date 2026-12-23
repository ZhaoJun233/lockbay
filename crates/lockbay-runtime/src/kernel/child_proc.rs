pub(super) use super::child_pool::ChildPool;
use super::{
    exec_lifecycle::ExecRecordGuard,
    input_queue::{InputQueue, validate_input},
    runner::{ExitFacts, RunningExec},
};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::{GoalId, ProcessId};
use lockbay_store::ProcessExecState;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

/// 跟踪单进程有效执行时长，支持 `Paused` / `WaitingInput` 时暂停预算时钟。
#[derive(Debug)]
pub(super) struct ExecClock {
    elapsed: Duration,
    running_since: Option<Instant>,
}

impl ExecClock {
    pub(super) fn start_running() -> Self {
        Self {
            elapsed: Duration::ZERO,
            running_since: Some(Instant::now()),
        }
    }

    pub(super) fn pause(&mut self) {
        if let Some(started) = self.running_since.take() {
            self.elapsed = self.elapsed.saturating_add(started.elapsed());
        }
    }

    pub(super) fn resume(&mut self) {
        if self.running_since.is_none() {
            self.running_since = Some(Instant::now());
        }
    }

    pub(super) fn elapsed_ms(&self) -> u64 {
        let active = self
            .running_since
            .map(|started| started.elapsed())
            .unwrap_or(Duration::ZERO);
        let total = self.elapsed.saturating_add(active).as_millis();
        u64::try_from(total).unwrap_or(u64::MAX)
    }

    #[cfg(test)]
    pub(super) fn is_paused(&self) -> bool {
        self.running_since.is_none()
    }
}

pub(super) struct LiveChild {
    pub process_id: ProcessId,
    pub goal_id: GoalId,
    pub workspace_id: String,
    pub db_path: PathBuf,
    pub cancel: Arc<AtomicBool>,
    pub clock: ExecClock,
    pub max_exec_ms: Option<u64>,
    pub stdin: Option<InputQueue>,
    pub handle: Box<dyn RunningExec>,
    pub record: ExecRecordGuard,
}

impl LiveChild {
    pub(super) fn preflight(&self, text: &str) -> Result<()> {
        validate_input(text)?;
        let Some(queue) = self.stdin.as_ref() else {
            return Err(E::Conflict("Child process stdin closed".into()));
        };
        queue.check_open(text)
    }

    pub(super) fn send_line(&mut self, text: &str) -> Result<()> {
        let Some(queue) = self.stdin.as_ref() else {
            return Err(E::Conflict("Child process stdin closed".into()));
        };
        queue.send_line(text)
    }

    pub(super) fn terminate(&mut self) -> Result<ExitFacts> {
        self.cancel.store(true, Ordering::Release);
        self.clock.pause();
        self.stdin.take();
        self.handle.terminate_and_wait()
    }

    pub(super) fn kill_tree(&mut self) {
        let already_exited = self.handle.try_wait().ok().flatten().is_some();
        match self.terminate() {
            Ok(_) => self.record.finish(if already_exited {
                ProcessExecState::Exited
            } else {
                ProcessExecState::Terminated
            }),
            Err(error) => {
                tracing::error!(%error, "child terminate failed");
                self.record.mark_unresolved();
            }
        }
    }
}

impl Drop for LiveChild {
    fn drop(&mut self) {
        self.kill_tree();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exec_clock_pauses_and_resumes_cleanly() {
        let mut clock = ExecClock::start_running();
        assert!(!clock.is_paused());
        clock.pause();
        assert!(clock.is_paused());
        clock.resume();
        assert!(!clock.is_paused());
    }
}
