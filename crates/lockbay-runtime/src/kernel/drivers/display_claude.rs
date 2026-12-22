use super::{
    display::{
        DisplayOutcome, boundary_event, empty, failure_outcome, outcome, push_display,
        result_outcome,
    },
    display_state::DisplayState,
    display_status,
};
use crate::kernel::redaction::{DeltaRedactor, sanitize_complete_text};
use lockbay_core::{DriverEvent, TranscriptKind};
use serde_json::{Value, json};

pub(super) fn claude_events(
    delta: &mut DeltaRedactor,
    state: &mut DisplayState,
    val: &Value,
) -> DisplayOutcome {
    match val.get("type").and_then(Value::as_str).unwrap_or("") {
        "stream_event" => match val.get("event") {
            Some(event)
                if event.get("type").and_then(Value::as_str) == Some("content_block_delta") =>
            {
                let Some(body) = event.get("delta") else {
                    return empty();
                };
                let index = event.get("index").and_then(Value::as_u64);
                delta_events(delta, state, index, body)
            }
            Some(event)
                if event.get("type").and_then(Value::as_str) == Some("content_block_stop") =>
            {
                state.claude_block_stop(event.get("index").and_then(Value::as_u64));
                outcome(vec![boundary_event()], false)
            }
            Some(event) if event.get("type").and_then(Value::as_str) == Some("message_start") => {
                state.claude_clear_stream();
                outcome(vec![boundary_event()], false)
            }
            _ => empty(),
        },
        "content_block_stop" => {
            state.claude_block_stop(val.get("index").and_then(Value::as_u64));
            outcome(vec![boundary_event()], false)
        }
        "content_block_delta" => {
            let index = val.get("index").and_then(Value::as_u64);
            val.get("delta")
                .map_or_else(empty, |body| delta_events(delta, state, index, body))
        }
        "assistant" => assistant_events(delta, state, val),
        "user" => {
            let mut events = Vec::new();
            let blocks = val.pointer("/message/content").and_then(Value::as_array);
            for block in blocks
                .into_iter()
                .flatten()
                .filter(|block| block.get("type").and_then(Value::as_str) == Some("tool_result"))
            {
                let payload = json!({
                    "tool_use_id": block.get("tool_use_id"),
                    "is_error": block.get("is_error").and_then(Value::as_bool).unwrap_or(false),
                    "content": block.get("content"),
                })
                .to_string();
                push_display(delta, &mut events, TranscriptKind::ToolResult, &payload);
            }
            outcome(events, false)
        }
        "diff" | "file_diff" => {
            let mut events = Vec::new();
            push_display(delta, &mut events, TranscriptKind::Diff, &val.to_string());
            outcome(events, false)
        }
        "system" | "status" => display_status::status_value(delta, val),
        "result" => {
            state.claude_reset();
            let flushed = delta.finish();
            let terminal = result_outcome(delta, val);
            prepend_flushed(delta, flushed, val, terminal)
        }
        "error" => {
            state.claude_reset();
            let flushed = delta.finish();
            let terminal = failure_outcome(delta, val, "claude error");
            prepend_flushed(delta, flushed, val, terminal)
        }
        _ => empty(),
    }
}

fn assistant_events(
    delta: &mut DeltaRedactor,
    state: &mut DisplayState,
    val: &Value,
) -> DisplayOutcome {
    let mut events = Vec::new();
    let message_id = val.pointer("/message/id").and_then(Value::as_str);
    let blocks = val
        .pointer("/message/content")
        .or_else(|| val.get("content"))
        .and_then(Value::as_array);
    for (index, block) in blocks.into_iter().flatten().enumerate() {
        match block.get("type").and_then(Value::as_str) {
            Some("text") => {
                let raw = block.get("text").and_then(Value::as_str).unwrap_or("");
                let ctx = BlockCtx {
                    message_id,
                    index,
                    kind: TranscriptKind::Text,
                    raw,
                };
                push_block(state, &mut events, ctx);
            }
            Some("thinking") => {
                let raw = block
                    .get("thinking")
                    .or_else(|| block.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let ctx = BlockCtx {
                    message_id,
                    index,
                    kind: TranscriptKind::Thinking,
                    raw,
                };
                push_block(state, &mut events, ctx);
            }
            Some("tool_use") => {
                let payload = json!({
                    "id": block.get("id"),
                    "name": block.get("name"),
                    "input": block.get("input"),
                })
                .to_string();
                push_display(delta, &mut events, TranscriptKind::ToolCall, &payload);
            }
            _ => {}
        }
    }
    let had_stream = state.claude_take_streamed_any();
    state.claude_clear_stream();
    delta.reset_stream();
    if had_stream && events.is_empty() {
        events.push(boundary_event());
    }
    outcome(events, false)
}

fn prepend_flushed(
    delta: &mut DeltaRedactor,
    flushed: String,
    val: &Value,
    terminal: DisplayOutcome,
) -> DisplayOutcome {
    let mut full = display_status::with_status(delta, val, terminal);
    if !flushed.is_empty() {
        full.events.insert(
            0,
            DriverEvent::SafeDisplay {
                kind: TranscriptKind::Text,
                text: flushed,
            },
        );
    }
    full
}

struct BlockCtx<'a> {
    message_id: Option<&'a str>,
    index: usize,
    kind: TranscriptKind,
    raw: &'a str,
}

fn push_block(state: &mut DisplayState, events: &mut Vec<DriverEvent>, ctx: BlockCtx<'_>) {
    if ctx.raw.is_empty() {
        return;
    }
    let text = sanitize_complete_text(ctx.raw);
    if text.is_empty() {
        return;
    }
    let repeated = state.claude_assistant_seen(ctx.message_id, ctx.index, ctx.kind, &text);
    let streamed = state.claude_block_streamed(ctx.index, ctx.kind, &text);
    if repeated || streamed {
        return;
    }
    events.push(DriverEvent::SafeDisplay {
        kind: ctx.kind,
        text,
    });
}

fn delta_events(
    delta: &mut DeltaRedactor,
    state: &mut DisplayState,
    index: Option<u64>,
    body: &Value,
) -> DisplayOutcome {
    let (kind, raw) = match body.get("type").and_then(Value::as_str) {
        Some("text_delta") => (
            TranscriptKind::Text,
            body.get("text").and_then(Value::as_str).unwrap_or(""),
        ),
        Some("thinking_delta") => (
            TranscriptKind::Thinking,
            body.get("thinking").and_then(Value::as_str).unwrap_or(""),
        ),
        _ => return empty(),
    };
    if raw.is_empty() {
        return empty();
    }
    let text = delta.sanitize_text(raw);
    if text.is_empty() {
        return empty();
    }
    state.claude_record_delta(index, kind, &text);
    outcome(vec![DriverEvent::TextDelta { kind, text }], false)
}
