use super::{ExecIdentity, ExecStreams, ExecutionRunner, ExitFacts, RunningExec, SpawnSpec};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::drivers::{
        AgentDriver, DriverDecoder, DriverFrame, InputMode, LaunchInput, LaunchPlan, TurnMode,
    },
};
use lockbay_core::{
    DriverEvent, DriverNoticeLevel, EndReason, ExecKey, TranscriptKind, UsageReport,
    UsageSettlement,
};
use std::{
    io::{Cursor, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

/// 可复用内存 Driver 替身：Raw 帧故意混入展示事件以验证管线过滤，并计数 finish 调用。
#[derive(Default)]
pub(crate) struct MockDriver {
    pub(crate) finish_calls: Arc<AtomicUsize>,
    pub(crate) push_calls: Arc<AtomicUsize>,
}

impl MockDriver {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl AgentDriver for MockDriver {
    fn plan(&self, _input: &LaunchInput) -> Result<LaunchPlan> {
        Ok(LaunchPlan {
            program: "mock".into(),
            argv: Vec::new(),
            extra_env: Vec::new(),
            input_mode: InputMode::StdinPrompt,
            resume_args: Vec::new(),
            turn_mode: TurnMode::SingleTurn,
            raw_tail: None,
        })
    }

    fn decoder(&self, _key: ExecKey) -> Box<dyn DriverDecoder> {
        Box::new(MockDecoder {
            finish_calls: Arc::clone(&self.finish_calls),
            push_calls: Arc::clone(&self.push_calls),
            finished: false,
        })
    }
}

struct MockDecoder {
    finish_calls: Arc<AtomicUsize>,
    push_calls: Arc<AtomicUsize>,
    finished: bool,
}

impl DriverDecoder for MockDecoder {
    fn push(&mut self, frame: DriverFrame<'_>) -> Result<Vec<DriverEvent>> {
        self.push_calls.fetch_add(1, Ordering::SeqCst);
        if self.finished {
            return Ok(Vec::new());
        }
        let events = match frame {
            DriverFrame::RawStdout(line) => {
                let mut events = vec![DriverEvent::TextDelta {
                    kind: TranscriptKind::Text,
                    text: line.to_owned(),
                }];
                if line.contains("\"usage\"") {
                    events.push(DriverEvent::Usage(
                        UsageSettlement {
                            request_id: "mock-request".into(),
                            tokens: UsageReport::Exact(0),
                            cost: UsageReport::Missing,
                        }
                        .into(),
                    ));
                }
                events
            }
            DriverFrame::RawStderr(line) => {
                vec![DriverEvent::TextDelta {
                    kind: TranscriptKind::Text,
                    text: line.to_owned(),
                }]
            }
            DriverFrame::SafeStdout(line) => {
                vec![DriverEvent::SafeDisplay {
                    kind: TranscriptKind::Text,
                    text: line.to_owned(),
                }]
            }
            DriverFrame::SafeStderr(line) => vec![DriverEvent::Notice {
                level: DriverNoticeLevel::Warning,
                message: line.to_owned(),
            }],
        };
        Ok(events)
    }

    fn finish(&mut self, reason: EndReason) -> Result<Vec<DriverEvent>> {
        self.finish_calls.fetch_add(1, Ordering::SeqCst);
        if self.finished {
            return Ok(Vec::new());
        }
        self.finished = true;
        let event = match reason {
            EndReason::ProcessExited { exit_code: Some(0) } => {
                DriverEvent::Completed { summary: None }
            }
            EndReason::ProcessExited { exit_code } => DriverEvent::Failed {
                reason: format!("mock exit {exit_code:?}"),
            },
            EndReason::Cancelled => DriverEvent::Failed {
                reason: "cancelled".into(),
            },
            EndReason::Terminated => DriverEvent::Failed {
                reason: "terminated".into(),
            },
            EndReason::Eof => DriverEvent::Failed {
                reason: "eof".into(),
            },
        };
        Ok(vec![event])
    }
}

#[derive(Default)]
struct RunnerStats {
    spawned: usize,
    active: usize,
    terminated: usize,
}

/// 最小内存 Runner 替身：记录 spawn/activate/terminate 计数与回收状态。
pub(crate) struct InMemoryRunner {
    stats: Arc<Mutex<RunnerStats>>,
    next_pid: AtomicUsize,
}

impl InMemoryRunner {
    pub(crate) fn new() -> Self {
        Self {
            stats: Arc::new(Mutex::new(RunnerStats::default())),
            next_pid: AtomicUsize::new(1000),
        }
    }

    pub(crate) fn spawned_count(&self) -> usize {
        self.stats.lock().unwrap_or_else(|e| e.into_inner()).spawned
    }

    pub(crate) fn active_count(&self) -> usize {
        self.stats.lock().unwrap_or_else(|e| e.into_inner()).active
    }

    pub(crate) fn terminated_count(&self) -> usize {
        self.stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .terminated
    }
}

impl ExecutionRunner for InMemoryRunner {
    fn spawn(&self, spec: SpawnSpec) -> Result<Box<dyn RunningExec>> {
        if spec.program.as_os_str().is_empty() {
            return Err(E::Invalid("empty program".into()));
        }
        let pid = u32::try_from(self.next_pid.fetch_add(1, Ordering::SeqCst)).unwrap_or(u32::MAX);
        {
            let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
            stats.spawned += 1;
            stats.active += 1;
        }
        Ok(Box::new(InMemoryExec {
            identity: ExecIdentity { pid },
            stats: Arc::clone(&self.stats),
            activated: false,
            terminated: false,
            exit: ExitFacts {
                exit_code: None,
                success: false,
            },
        }))
    }
}

struct InMemoryExec {
    identity: ExecIdentity,
    stats: Arc<Mutex<RunnerStats>>,
    activated: bool,
    terminated: bool,
    exit: ExitFacts,
}

impl RunningExec for InMemoryExec {
    fn identity(&self) -> Result<ExecIdentity> {
        Ok(self.identity.clone())
    }

    fn activate(&mut self) -> Result<ExecStreams> {
        if self.terminated {
            return Err(E::Conflict("process already terminated".into()));
        }
        if self.activated {
            return Err(E::Conflict("process streams already activated".into()));
        }
        self.activated = true;
        Ok(ExecStreams {
            stdin: Some(Box::new(MemoryWriter) as Box<dyn Write + Send>),
            stdout: Box::new(Cursor::new(Vec::new())),
            stderr: Box::new(Cursor::new(Vec::new())),
        })
    }

    fn try_wait(&mut self) -> Result<Option<ExitFacts>> {
        if self.terminated {
            return Ok(Some(self.exit.clone()));
        }
        Ok(None)
    }

    fn terminate_and_wait(&mut self) -> Result<ExitFacts> {
        if self.terminated {
            return Ok(self.exit.clone());
        }
        self.terminated = true;
        let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.active = stats.active.saturating_sub(1);
        stats.terminated += 1;
        Ok(self.exit.clone())
    }
}

struct MemoryWriter;

impl Write for MemoryWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
