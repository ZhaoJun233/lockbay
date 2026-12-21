pub(super) use super::transcript::monitor_emit::{
    emit_items, finish_delta, flush_delta, tick_delta,
};
use super::{
    budget_tracker::{
        UsageStatus, flush_pending_usage, goal_exhausted_with_pending, ingest_stdout_usage,
    },
    budget_tree::cascade_kill_goal,
    input_queue::StartupGate,
    process_log::{ProcessLogBinding, ProcessLogStore},
    redaction::{self, DeltaRedactor, StreamRedactor},
    service::KernelInner,
    transcript::{DeltaBuffer, DeltaConfig, FlushReason, TranscriptFormat},
};
use crate::manual::Terminals;
use lockbay_core::{GoalId, ProcessId};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) enum LineControl {
    Continue,
    Stop,
    Handoff,
}

pub(super) struct OutputContext {
    pub db_path: PathBuf,
    pub goal_id: GoalId,
    pub proc_id: ProcessId,
    pub repo_root: PathBuf,
    pub terminals: Terminals,
    pub context_threshold_pct: u8,
    pub workspace_id: String,
    pub process_log: Option<ProcessLogStore>,
    pub root_exec: Option<(u64, StartupGate)>,
}

impl OutputContext {
    pub(super) fn is_current_root(&self, inner: &KernelInner) -> bool {
        let Some((seq, gate)) = &self.root_exec else {
            return false;
        };
        gate.wait()
            && super::exec_handle::is_current_exec(inner, &self.goal_id, &self.proc_id, *seq)
    }

    pub(super) fn push_terminal(&self, safe_line: &str) {
        let trimmed = safe_line.trim_end();
        if trimmed.is_empty() {
            return;
        }
        self.append_process_log(trimmed);
        self.terminals
            .push_process_output(self.proc_id.as_safe_id(), format!("{trimmed}\r\n"));
    }

    fn append_process_log(&self, trimmed: &str) {
        let Some(store) = &self.process_log else {
            return;
        };
        let binding = ProcessLogBinding::parse(
            &self.workspace_id,
            self.goal_id.as_str(),
            self.proc_id.as_str(),
        );
        match binding {
            Ok(binding) => {
                if let Err(err) = store.append(&binding, &self.db_path, &format!("{trimmed}\r\n")) {
                    tracing::debug!(error = %err, "process log append skipped");
                }
            }
            Err(err) => tracing::debug!(error = %err, "process log binding rejected"),
        }
    }
}

pub(super) fn flush_process_usage(inner: &Arc<KernelInner>, ctx: &OutputContext) {
    if let Err(error) = flush_pending_usage(&ctx.db_path, &ctx.goal_id, &ctx.proc_id) {
        tracing::error!(%error, "usage flush failed");
        return;
    }
    if ctx.is_current_root(inner)
        && let Err(error) = super::session_meta::refresh_confirmed_seq(&ctx.db_path, &ctx.goal_id)
    {
        tracing::error!(%error, "confirmed_seq refresh failed");
    }
}

pub(super) struct OutputPipeline {
    format: TranscriptFormat,
    redactor: StreamRedactor,
    pub(super) delta: DeltaRedactor,
    terminal_delta: DeltaRedactor,
    pub(super) transcript_delta: DeltaBuffer,
    exec_id: String,
    started: Instant,
}

impl OutputPipeline {
    pub(super) fn new(preset_id: &str) -> Self {
        let exec_id = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
        Self {
            format: TranscriptFormat::from_preset(preset_id),
            redactor: StreamRedactor::new(),
            delta: DeltaRedactor::new(),
            terminal_delta: DeltaRedactor::new(),
            transcript_delta: DeltaBuffer::new(DeltaConfig::default()),
            exec_id,
            started: Instant::now(),
        }
    }

    pub(super) fn now_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub(super) fn exec_id(&self) -> &str {
        &self.exec_id
    }

    pub(super) fn wait_timeout(&self) -> Duration {
        let now = self.now_ms();
        let window = self.transcript_delta.window_ms().max(1);
        match self.transcript_delta.pending_deadline_ms() {
            Some(deadline) => Duration::from_millis(deadline.saturating_sub(now).max(1)),
            None => Duration::from_millis(window),
        }
    }

    pub(super) fn push_line(&mut self, raw_line: &str) -> String {
        redaction::project_stdout_lines(&self.redactor.push(raw_line))
    }

    pub(super) fn terminal_safe(&mut self, safe_line: &str) -> String {
        let mut out = String::with_capacity(safe_line.len());
        for segment in safe_line.split_inclusive('\n') {
            let (line, newline) = match segment.strip_suffix('\n') {
                Some(line) => (line, "\n"),
                None => (segment, ""),
            };
            let trimmed = line.trim();
            if trimmed.starts_with('{')
                && let Ok(mut value) = serde_json::from_str::<serde_json::Value>(trimmed)
                && value.is_object()
            {
                // Only text-like leaves participate in cross-delta credential state.
                self.terminal_delta.sanitize_json_text_keys(&mut value);
                out.push_str(&value.to_string());
                out.push_str(newline);
                continue;
            }
            out.push_str(&redaction::redact_text(line));
            out.push_str(newline);
        }
        out
    }

    pub(super) fn finish_with_raw(&mut self) -> (String, String) {
        let raw = self.redactor.finish_raw();
        let safe = redaction::project_stdout_lines(&redaction::redact_text(&raw));
        (safe, raw)
    }
}

/// Consume one already-redacted stdout chunk: usage, transcript parsing and threshold detection.
pub(super) fn consume_safe_line(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    raw_line: &str,
    safe_line: &str,
) -> LineControl {
    if ctx.is_current_root(inner) {
        super::session_meta::capture_provider_session(&ctx.db_path, &ctx.goal_id, raw_line);
    }
    let ingested = match ingest_usage_lines(ctx, pipeline.exec_id(), raw_line) {
        Ok(status) => status,
        Err(error) => {
            tracing::error!(%error, "usage ingest failed; stopping process");
            return LineControl::Stop;
        }
    };
    if ingested == UsageStatus::Applied {
        let exhausted = match goal_exhausted_with_pending(&ctx.db_path, &ctx.goal_id, &ctx.proc_id)
        {
            Ok(exhausted) => exhausted,
            Err(error) => {
                tracing::error!(%error,"usage read failed; stopping process");
                return LineControl::Stop;
            }
        };
        if exhausted {
            let _ = flush_delta(inner, ctx, pipeline, FlushReason::AbnormalExit);
            if let Err(error) = cascade_kill_goal(
                inner,
                &ctx.repo_root,
                &ctx.goal_id,
                "Goal usage budget exhausted",
            ) {
                tracing::error!(%error, "budget cascade failed");
            }
            return LineControl::Stop;
        }
    }
    if safe_line.is_empty() {
        return LineControl::Continue;
    }
    let mut hit_threshold = false;
    let format = pipeline.format;
    let now = pipeline.now_ms();
    let items = pipeline.transcript_delta.push_line(format, safe_line, now);
    emit_items(inner, ctx, pipeline, items, &mut hit_threshold);
    if hit_threshold {
        LineControl::Handoff
    } else {
        LineControl::Continue
    }
}

fn ingest_usage_lines(
    ctx: &OutputContext,
    exec_id: &str,
    raw_line: &str,
) -> Result<UsageStatus, lockbay_store::BoardError> {
    let mut status = UsageStatus::NoUsage;
    for line in raw_line.lines() {
        match ingest_stdout_usage(&ctx.db_path, &ctx.goal_id, &ctx.proc_id, exec_id, line)? {
            UsageStatus::Applied => status = UsageStatus::Applied,
            UsageStatus::Duplicate if status == UsageStatus::NoUsage => {
                status = UsageStatus::Duplicate;
            }
            _ => {}
        }
    }
    Ok(status)
}
