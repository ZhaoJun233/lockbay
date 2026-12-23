use super::super::drivers::{
    AgentDriver, DriverDecoder, DriverFrame, InputMode, LaunchInput, LaunchPlan, TurnMode,
};
use crate::artifacts::Result;
use lockbay_core::{
    DriverEvent, DriverNoticeLevel, EndReason, ExecKey, TranscriptKind, UsageReport,
    UsageSettlement,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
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
            DriverFrame::SafeStderr(line) => {
                vec![DriverEvent::Notice {
                    level: DriverNoticeLevel::Warning,
                    message: line.to_owned(),
                }]
            }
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
