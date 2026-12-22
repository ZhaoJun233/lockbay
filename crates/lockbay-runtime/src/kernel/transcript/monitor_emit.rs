use super::{FlushReason, ParsedItem};
use crate::kernel::{
    exec_output::OutputPipeline,
    monitor_io::{LineControl, OutputContext},
    redaction::{self, StderrCapture, StderrSummary},
    service::KernelInner,
};
use lockbay_core::{GoalId, ProcessId};
use lockbay_store::NewTranscriptEvent;
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

pub(in crate::kernel) fn emit_items(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    items: Vec<ParsedItem>,
    hit_threshold: &mut bool,
) {
    for mut item in items {
        if item
            .context_pct
            .is_some_and(|pct| pct >= ctx.context_threshold_pct)
        {
            *hit_threshold = true;
        }
        item.payload_json = pipeline
            .delta
            .sanitize_payload(item.kind, &item.payload_json);
        let _ = inner.append_and_publish_transcript(
            &ctx.db_path,
            &NewTranscriptEvent {
                goal_id: ctx.goal_id.clone(),
                process_id: ctx.proc_id.clone(),
                kind: item.kind,
                payload_json: item.payload_json,
            },
        );
    }
}

pub(in crate::kernel) fn flush_delta(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    reason: FlushReason,
) -> LineControl {
    let mut items = pipeline.take_pending_deltas();
    items.extend(pipeline.transcript_delta.flush(reason));
    let mut hit_threshold = false;
    emit_items(inner, ctx, pipeline, items, &mut hit_threshold);
    if hit_threshold {
        LineControl::Handoff
    } else {
        LineControl::Continue
    }
}

pub(in crate::kernel) fn finish_delta(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
) -> LineControl {
    let mut items = pipeline.take_pending_deltas();
    items.extend(pipeline.transcript_delta.finish());
    let mut hit_threshold = false;
    emit_items(inner, ctx, pipeline, items, &mut hit_threshold);
    if hit_threshold {
        LineControl::Handoff
    } else {
        LineControl::Continue
    }
}

pub(in crate::kernel) fn tick_delta(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
) -> LineControl {
    let now = pipeline.now_ms();
    let mut items = pipeline.take_expired_deltas(now);
    items.extend(pipeline.transcript_delta.tick(now));
    let mut hit_threshold = false;
    emit_items(inner, ctx, pipeline, items, &mut hit_threshold);
    if hit_threshold {
        LineControl::Handoff
    } else {
        LineControl::Continue
    }
}

pub(in crate::kernel) fn emit_stderr_summary(
    inner: &Arc<KernelInner>,
    db_path: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    capture: &Arc<Mutex<StderrCapture>>,
) -> bool {
    let summary: Option<StderrSummary> =
        capture.lock().unwrap_or_else(|e| e.into_inner()).summary();
    let Some(summary) = summary else {
        return false;
    };
    let _ = inner.append_and_publish_transcript(
        db_path,
        &NewTranscriptEvent {
            goal_id: goal_id.clone(),
            process_id: proc_id.clone(),
            kind: lockbay_core::TranscriptKind::Status,
            payload_json: redaction::stderr_payload(&summary).to_string(),
        },
    );
    true
}
