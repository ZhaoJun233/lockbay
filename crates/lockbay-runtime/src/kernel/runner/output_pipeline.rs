use super::line_buffer::LineSplitter;
use crate::{
    artifacts::{ArtifactError, Result},
    kernel::{
        drivers::{DriverDecoder, DriverFrame},
        redaction::StreamRedactor,
    },
};
use lockbay_core::{DriverEvent, EndReason};
pub const MAX_OUTPUT_LINE_BYTES: usize = 2 * 1024 * 1024;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputStreamKind {
    Stdout,
    Stderr,
}
type MirrorLine = Box<dyn FnMut(OutputStreamKind, &str, bool) + Send>;
type MirrorFinish = Box<dyn FnMut(OutputStreamKind) + Send>;
pub struct LogMirror {
    line: MirrorLine,
    finish: MirrorFinish,
}
impl LogMirror {
    pub fn new(
        line: impl FnMut(OutputStreamKind, &str, bool) + Send + 'static,
        finish: impl FnMut(OutputStreamKind) + Send + 'static,
    ) -> Self {
        Self {
            line: Box::new(line),
            finish: Box::new(finish),
        }
    }
    pub fn lines(line: impl FnMut(OutputStreamKind, &str, bool) + Send + 'static) -> Self {
        Self::new(line, |_| {})
    }
}
pub struct OutputPipeline {
    decoder: Box<dyn DriverDecoder>,
    stdout: LineSplitter,
    stderr: LineSplitter,
    stdout_redactor: StreamRedactor,
    stderr_redactor: StreamRedactor,
    mirror: Option<LogMirror>,
    finished: bool,
}
impl OutputPipeline {
    pub fn new(decoder: Box<dyn DriverDecoder>) -> Self {
        Self::with_max_line_bytes(decoder, MAX_OUTPUT_LINE_BYTES)
    }
    pub(crate) fn with_max_line_bytes(
        decoder: Box<dyn DriverDecoder>,
        max_line_bytes: usize,
    ) -> Self {
        Self {
            decoder,
            stdout: LineSplitter::new(max_line_bytes),
            stderr: LineSplitter::new(max_line_bytes),
            stdout_redactor: StreamRedactor::new(),
            stderr_redactor: StreamRedactor::new(),
            mirror: None,
            finished: false,
        }
    }
    pub fn with_log_mirror(mut self, mirror: LogMirror) -> Self {
        self.mirror = Some(mirror);
        self
    }
    pub fn push_stdout(&mut self, chunk: &str) -> Result<Vec<DriverEvent>> {
        self.push_chunk(chunk, false)
    }
    pub fn push_stderr(&mut self, chunk: &str) -> Result<Vec<DriverEvent>> {
        self.push_chunk(chunk, true)
    }
    pub fn finish(&mut self, reason: EndReason) -> Result<Vec<DriverEvent>> {
        let (tail, terminal) = finish_split(self, reason)?;
        let mut events = tail;
        events.extend(terminal);
        Ok(events)
    }
    fn push_chunk(&mut self, chunk: &str, stderr: bool) -> Result<Vec<DriverEvent>> {
        if self.finished || chunk.is_empty() {
            return Ok(Vec::new());
        }
        let lines = if stderr {
            self.stderr.push(chunk)
        } else {
            self.stdout.push(chunk)
        };
        let mut events = Vec::new();
        for line in lines {
            events.extend(self.dispatch_line(&line.text, line.truncated, stderr)?);
        }
        Ok(events)
    }
    fn dispatch_line(
        &mut self,
        raw: &str,
        truncated: bool,
        stderr: bool,
    ) -> Result<Vec<DriverEvent>> {
        let mut safe = {
            let redactor = if stderr {
                &mut self.stderr_redactor
            } else {
                &mut self.stdout_redactor
            };
            let mut with_newline = String::with_capacity(raw.len() + 1);
            with_newline.push_str(raw);
            with_newline.push('\n');
            let produced = redactor.push(&with_newline);
            produced.strip_suffix('\n').unwrap_or(&produced).to_owned()
        };
        if truncated {
            safe.push_str("[TRUNCATED]");
        }
        self.emit_pair(raw, &safe, stderr, false)
    }
    fn finish_tail(&mut self, tail: Option<String>, stderr: bool) -> Result<Vec<DriverEvent>> {
        let frames = {
            let redactor = if stderr {
                &mut self.stderr_redactor
            } else {
                &mut self.stdout_redactor
            };
            let mut frames = match &tail {
                Some(raw) => redactor.push_final(raw),
                None => Vec::new(),
            };
            let rest = redactor.finish();
            if !rest.is_empty() {
                match frames.last_mut() {
                    Some(last) => last.push_str(&rest),
                    None => frames.push(rest),
                }
            }
            frames
        };
        let tail = tail.filter(|text| !text.is_empty());
        if frames.is_empty() {
            return match tail {
                Some(raw) => self.emit_pair(&raw, "", stderr, true),
                None => Ok(Vec::new()),
            };
        }
        let mut events = Vec::new();
        let last = frames.len() - 1;
        for (index, safe) in frames.iter().enumerate() {
            let raw = if index == last {
                tail.as_deref().unwrap_or("")
            } else {
                ""
            };
            if raw.is_empty() && safe.is_empty() {
                continue;
            }
            events.extend(self.emit_pair(raw, safe, stderr, true)?);
        }
        Ok(events)
    }
    fn emit_pair(
        &mut self,
        raw: &str,
        safe: &str,
        stderr: bool,
        is_final: bool,
    ) -> Result<Vec<DriverEvent>> {
        if let Some(mirror) = self.mirror.as_mut()
            && !safe.is_empty()
        {
            let kind = if stderr {
                OutputStreamKind::Stderr
            } else {
                OutputStreamKind::Stdout
            };
            (mirror.line)(kind, safe, is_final);
        }
        let mut events = Vec::new();
        if !raw.is_empty() {
            let raw_frame = if stderr {
                DriverFrame::RawStderr(raw)
            } else {
                DriverFrame::RawStdout(raw)
            };
            events.extend(self.push_frame(raw_frame, true)?);
        }
        if !safe.is_empty() {
            let safe_frame = if stderr {
                DriverFrame::SafeStderr(safe)
            } else {
                DriverFrame::SafeStdout(safe)
            };
            events.extend(self.push_frame(safe_frame, false)?);
        }
        Ok(events)
    }
    fn push_frame(&mut self, frame: DriverFrame<'_>, raw: bool) -> Result<Vec<DriverEvent>> {
        let events = self.decoder.push(frame)?;
        Ok(events
            .into_iter()
            .filter(|event| {
                if raw {
                    event.is_private()
                } else {
                    event.is_display_safe()
                }
            })
            .collect())
    }
}
pub(crate) fn finish_split(
    pipeline: &mut OutputPipeline,
    reason: EndReason,
) -> Result<(Vec<DriverEvent>, Vec<DriverEvent>)> {
    if pipeline.finished {
        return Ok((Vec::new(), Vec::new()));
    }
    pipeline.finished = true;
    let mut tail = Vec::new();
    let mut first_error: Option<ArtifactError> = None;
    for stderr in [false, true] {
        let pending = if stderr {
            pipeline.stderr.finish()
        } else {
            pipeline.stdout.finish()
        };
        match pipeline.finish_tail(pending, stderr) {
            Ok(events) => tail.extend(events),
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        if let Some(mirror) = pipeline.mirror.as_mut() {
            let kind = if stderr {
                OutputStreamKind::Stderr
            } else {
                OutputStreamKind::Stdout
            };
            (mirror.finish)(kind);
        }
    }
    let terminal = pipeline.decoder.finish(reason);
    match (first_error, terminal) {
        (Some(error), _) => Err(error),
        (None, Ok(events)) => Ok((tail, events)),
        (None, Err(error)) => Err(error),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        drivers::{AgentDriver, driver_for},
        runner::in_memory::MockDriver,
    };
    use lockbay_core::{ExecKey, GoalId, ProcessId, TranscriptKind};
    use std::sync::{Arc, Mutex, atomic::Ordering};

    fn key() -> ExecKey {
        let goal_id: GoalId = "goal-1"
            .parse()
            .unwrap_or_else(|e| panic!("bad goal id: {e}"));
        let process_id: ProcessId = "proc-1"
            .parse()
            .unwrap_or_else(|e| panic!("bad process id: {e}"));
        ExecKey::new(goal_id, process_id, 1, 1)
    }

    fn push_out(pipeline: &mut OutputPipeline, chunk: &str) -> Vec<DriverEvent> {
        pipeline
            .push_stdout(chunk)
            .unwrap_or_else(|e| panic!("push stdout failed: {e}"))
    }

    fn push_err(pipeline: &mut OutputPipeline, chunk: &str) -> Vec<DriverEvent> {
        pipeline
            .push_stderr(chunk)
            .unwrap_or_else(|e| panic!("push stderr failed: {e}"))
    }

    fn finish_out(pipeline: &mut OutputPipeline, reason: EndReason) -> Vec<DriverEvent> {
        pipeline
            .finish(reason)
            .unwrap_or_else(|e| panic!("finish failed: {e}"))
    }

    fn displays(events: &[DriverEvent]) -> Vec<&str> {
        events
            .iter()
            .filter_map(|event| match event {
                DriverEvent::SafeDisplay { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn late_frames_and_repeated_finish_are_intercepted() {
        let driver = MockDriver::new();
        let finish_calls = Arc::clone(&driver.finish_calls);
        let push_calls = Arc::clone(&driver.push_calls);
        let mut pipeline = OutputPipeline::new(driver.decoder(key()));
        let first = push_out(&mut pipeline, "hello\n");
        assert_eq!(
            first,
            vec![DriverEvent::SafeDisplay {
                kind: TranscriptKind::Text,
                text: "hello".into(),
            }]
        );
        let finished = finish_out(
            &mut pipeline,
            EndReason::ProcessExited { exit_code: Some(0) },
        );
        assert_eq!(finished, vec![DriverEvent::Completed { summary: None }]);
        assert_eq!(finish_calls.load(Ordering::SeqCst), 1);
        let pushes_after_finish = push_calls.load(Ordering::SeqCst);
        assert!(push_out(&mut pipeline, "late line\n").is_empty());
        assert!(push_err(&mut pipeline, "late stderr\n").is_empty());
        assert!(
            finish_out(
                &mut pipeline,
                EndReason::ProcessExited { exit_code: Some(0) }
            )
            .is_empty()
        );
        assert_eq!(finish_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            push_calls.load(Ordering::SeqCst),
            pushes_after_finish,
            "late frames must not reach the decoder"
        );
    }

    #[test]
    fn cross_chunk_redaction_and_cross_delta_redaction_mask_secrets() {
        let driver = MockDriver::new();
        let mut pipeline = OutputPipeline::new(driver.decoder(key()));
        assert!(push_out(&mut pipeline, "prefix Bearer ").is_empty());
        let events = push_out(&mut pipeline, "SUPERSECRET tail\n");
        assert_eq!(displays(&events), vec!["prefix Bearer [REDACTED] tail"]);
        assert!(!format!("{events:?}").contains("SUPERSECRET"));

        let mixed = push_out(
            &mut pipeline,
            "{\"type\":\"usage\",\"note\":\"Bearer RAWLEAK\"}\n",
        );
        assert_eq!(
            mixed
                .iter()
                .filter(|event| matches!(event, DriverEvent::Usage(_)))
                .count(),
            1,
            "raw frame may only contribute private usage: {mixed:?}"
        );
        assert!(mixed.iter().all(|event| match event {
            DriverEvent::Usage(_) => event.is_private(),
            DriverEvent::SafeDisplay { .. } => event.is_display_safe(),
            other => panic!("unexpected leaked event: {other:?}"),
        }));
        assert!(!format!("{mixed:?}").contains("RAWLEAK"));

        let stderr = push_err(&mut pipeline, "warn line\n");
        assert!(matches!(
            stderr.as_slice(),
            [DriverEvent::Notice {
                level: lockbay_core::DriverNoticeLevel::Warning,
                message,
            }] if message == "warn line"
        ));

        let claude = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::new(claude.decoder(key()));
        let first_delta = push_out(
            &mut pipeline,
            "{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"Bearer \"}}}\n",
        );
        assert!(matches!(
            first_delta.as_slice(),
            [DriverEvent::TextDelta { text, .. }] if text == "Bearer "
        ));
        let delta = push_out(
            &mut pipeline,
            "{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"TOKENLEAK rest\"}}}\n",
        );
        assert!(!format!("{delta:?}").contains("TOKENLEAK"), "{delta:?}");
        assert!(format!("{delta:?}").contains("[REDACTED]"), "{delta:?}");
    }

    #[test]
    fn finish_flushes_tail_once_and_mirrors_redacted_safe_lines() {
        let driver = MockDriver::new();
        let finish_calls = Arc::clone(&driver.finish_calls);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        let mut pipeline = OutputPipeline::new(driver.decoder(key())).with_log_mirror(
            LogMirror::lines(move |_, line, _| {
                sink.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(line.to_owned());
            }),
        );
        let buffered = push_out(&mut pipeline, "tail Bearer SECRETTAIL no newline");
        assert!(buffered.is_empty());
        let events = finish_out(
            &mut pipeline,
            EndReason::ProcessExited { exit_code: Some(0) },
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, DriverEvent::Completed { .. }))
        );
        let shown = displays(&events);
        assert_eq!(shown.len(), 1);
        assert!(!shown[0].contains("SECRETTAIL"));
        assert!(shown[0].contains("[REDACTED]"));
        let mirrored = seen.lock().unwrap_or_else(|e| e.into_inner()).clone();
        assert_eq!(mirrored.len(), 1);
        assert!(!mirrored[0].contains("SECRETTAIL"));
        assert_eq!(finish_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn single_finish_guarantee_covers_exit_cancel_protocol_terminal_and_eof() {
        for (reason, expect_completed, needle) in [
            (EndReason::ProcessExited { exit_code: Some(0) }, true, ""),
            (EndReason::ProcessExited { exit_code: Some(2) }, false, "2"),
            (EndReason::Cancelled, false, "cancelled"),
            (EndReason::Terminated, false, "terminated"),
            (EndReason::Eof, false, "EOF"),
        ] {
            let driver = driver_for("custom").unwrap_or_else(|e| panic!("{e}"));
            let mut pipeline = OutputPipeline::new(driver.decoder(key()));
            let events = finish_out(&mut pipeline, reason);
            let terminals: Vec<_> = events
                .iter()
                .filter(|event| {
                    matches!(
                        event,
                        DriverEvent::Completed { .. } | DriverEvent::Failed { .. }
                    )
                })
                .collect();
            assert_eq!(terminals.len(), 1, "{reason:?}: {events:?}");
            match terminals[0] {
                DriverEvent::Completed { .. } => assert!(expect_completed, "{reason:?}"),
                DriverEvent::Failed { reason: text } => {
                    assert!(!expect_completed, "{reason:?}");
                    assert!(text.contains(needle), "{text} missing {needle}");
                }
                _ => panic!("unexpected event"),
            }
            assert!(finish_out(&mut pipeline, reason).is_empty());
            assert!(push_out(&mut pipeline, "late\n").is_empty());
        }

        let driver = driver_for("custom").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::new(driver.decoder(key()));
        let streamed = push_out(
            &mut pipeline,
            "{\"type\":\"result\",\"subtype\":\"success\"}\n",
        );
        let completed = streamed
            .iter()
            .filter(|event| matches!(event, DriverEvent::Completed { .. }))
            .count();
        assert_eq!(completed, 1);
        assert!(
            finish_out(
                &mut pipeline,
                EndReason::ProcessExited { exit_code: Some(0) }
            )
            .is_empty()
        );
        assert!(
            push_out(
                &mut pipeline,
                "{\"type\":\"result\",\"subtype\":\"success\"}\n"
            )
            .is_empty()
        );
    }

    #[test]
    fn oversized_lines_are_truncated_and_next_line_survives() {
        let driver = MockDriver::new();
        let mut pipeline = OutputPipeline::with_max_line_bytes(driver.decoder(key()), 16);
        let events = push_out(&mut pipeline, "0123456789abcdefXYZ\nnext\n");
        let shown = displays(&events);
        assert_eq!(shown.len(), 2, "{events:?}");
        assert!(shown[0].ends_with("[TRUNCATED]"), "{}", shown[0]);
        assert!(!shown[0].contains("XYZ"), "{}", shown[0]);
        assert_eq!(shown[1], "next");
    }

    struct TailFailDecoder {
        finish_calls: Arc<std::sync::atomic::AtomicUsize>,
        push_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl DriverDecoder for TailFailDecoder {
        fn push(&mut self, _frame: DriverFrame<'_>) -> Result<Vec<DriverEvent>> {
            self.push_calls.fetch_add(1, Ordering::SeqCst);
            Err(crate::artifacts::ArtifactError::Invalid(
                "tail-error".into(),
            ))
        }

        fn finish(&mut self, _reason: EndReason) -> Result<Vec<DriverEvent>> {
            self.finish_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }
    }

    #[test]
    fn finish_calls_decoder_finish_once_after_tail_error_and_returns_first() {
        let finish_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let push_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut pipeline = OutputPipeline::new(Box::new(TailFailDecoder {
            finish_calls: Arc::clone(&finish_calls),
            push_calls: Arc::clone(&push_calls),
        }));
        pipeline
            .push_stdout("unterminated")
            .unwrap_or_else(|e| panic!("{e}"));
        pipeline
            .push_stderr("stderr-tail")
            .unwrap_or_else(|e| panic!("{e}"));
        let error = pipeline
            .finish(EndReason::Eof)
            .err()
            .unwrap_or_else(|| panic!("expected tail error"));
        assert!(error.to_string().contains("tail-error"), "{error}");
        assert_eq!(finish_calls.load(Ordering::SeqCst), 1);
        assert_eq!(push_calls.load(Ordering::SeqCst), 2);
        assert!(
            pipeline
                .finish(EndReason::Terminated)
                .is_ok_and(|e| e.is_empty())
        );
        assert_eq!(finish_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn log_mirror_distinguishes_streams_and_finishes_once_per_stream() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let finished = Arc::new(Mutex::new(Vec::new()));
        let lines = Arc::clone(&seen);
        let done = Arc::clone(&finished);
        let driver = MockDriver::new();
        let mut pipeline =
            OutputPipeline::new(driver.decoder(key())).with_log_mirror(LogMirror::new(
                move |stream, line, _| {
                    lines
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push((stream, line.to_owned()));
                },
                move |stream| {
                    done.lock().unwrap_or_else(|e| e.into_inner()).push(stream);
                },
            ));
        push_out(&mut pipeline, "out-line\n");
        push_err(&mut pipeline, "err-line\n");
        finish_out(&mut pipeline, EndReason::Eof);
        let seen = seen.lock().unwrap_or_else(|e| e.into_inner()).clone();
        assert!(seen.contains(&(OutputStreamKind::Stdout, "out-line".into())));
        assert!(seen.contains(&(OutputStreamKind::Stderr, "err-line".into())));
        let finished = finished.lock().unwrap_or_else(|e| e.into_inner()).clone();
        assert_eq!(finished.len(), 2);
        assert!(finished.contains(&OutputStreamKind::Stdout));
        assert!(finished.contains(&OutputStreamKind::Stderr));
    }
}
