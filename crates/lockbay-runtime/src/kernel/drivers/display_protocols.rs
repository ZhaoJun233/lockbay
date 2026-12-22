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

pub(super) fn codex_events(
    delta: &mut DeltaRedactor,
    state: &mut DisplayState,
    val: &Value,
) -> DisplayOutcome {
    match val.get("type").and_then(Value::as_str).unwrap_or("") {
        "thread.started" | "turn.started" | "status" => display_status::status_value(delta, val),
        "item.started" | "item.updated" | "item.completed" => codex_item(delta, state, val),
        "turn.completed" => {
            state.codex_clear();
            let terminal = result_outcome(delta, val);
            display_status::with_status(delta, val, terminal)
        }
        "turn.failed" => {
            state.codex_clear();
            let terminal = failure_outcome(delta, val, "codex turn failed");
            display_status::with_status(delta, val, terminal)
        }
        "error" => {
            state.codex_clear();
            let terminal = failure_outcome(delta, val, "codex error");
            display_status::with_status(delta, val, terminal)
        }
        _ => empty(),
    }
}

fn codex_item(delta: &mut DeltaRedactor, state: &mut DisplayState, val: &Value) -> DisplayOutcome {
    let Some(item) = val.get("item") else {
        return empty();
    };
    let event_type = val.get("type").and_then(Value::as_str).unwrap_or("");
    let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
    let kind = match item_type {
        "reasoning" => TranscriptKind::Thinking,
        "agent_message" | "message" => TranscriptKind::Text,
        "command_execution" | "mcp_tool_call" | "function_call" => {
            if event_type == "item.completed" {
                TranscriptKind::ToolResult
            } else {
                TranscriptKind::ToolCall
            }
        }
        "file_change" => TranscriptKind::Diff,
        _ => return empty(),
    };
    if matches!(kind, TranscriptKind::Text | TranscriptKind::Thinking) {
        if event_type != "item.completed" {
            return empty();
        }
        let raw = item.get("text").and_then(Value::as_str).unwrap_or("");
        if raw.is_empty() {
            return empty();
        }
        let text = sanitize_complete_text(raw);
        if text.is_empty() {
            return empty();
        }
        let id = item.get("id").and_then(Value::as_str);
        if state.codex_seen(id, kind, &text) {
            return empty();
        }
        return outcome(vec![DriverEvent::SafeDisplay { kind, text }], false);
    }
    let raw = item
        .get("text")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| json!({ "id": item.get("id"), "type": item_type }).to_string());
    let mut events = Vec::new();
    push_display(delta, &mut events, kind, &raw);
    outcome(events, false)
}

pub(super) fn gemini_events(
    delta: &mut DeltaRedactor,
    state: &mut DisplayState,
    val: &Value,
) -> DisplayOutcome {
    match val.get("type").and_then(Value::as_str).unwrap_or("") {
        "init" | "status" => display_status::status_value(delta, val),
        "thought" | "thinking" => gemini_text(delta, state, val, TranscriptKind::Thinking),
        "message" => match val.get("role").and_then(Value::as_str) {
            Some("assistant" | "model") | None => {
                gemini_text(delta, state, val, TranscriptKind::Text)
            }
            _ => empty(),
        },
        "tool_use" | "function_call" => gemini_payload(delta, val, TranscriptKind::ToolCall),
        "tool_result" | "function_response" => {
            gemini_payload(delta, val, TranscriptKind::ToolResult)
        }
        "diff" | "file_diff" => gemini_payload(delta, val, TranscriptKind::Diff),
        "result" => {
            state.gemini_clear();
            let terminal = result_outcome(delta, val);
            display_status::with_status(delta, val, terminal)
        }
        "error" => {
            state.gemini_clear();
            let terminal = failure_outcome(delta, val, "gemini error");
            display_status::with_status(delta, val, terminal)
        }
        _ => empty(),
    }
}

fn gemini_text(
    delta: &mut DeltaRedactor,
    state: &mut DisplayState,
    val: &Value,
    kind: TranscriptKind,
) -> DisplayOutcome {
    let raw = val
        .get("content")
        .or_else(|| val.get("text"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if raw.is_empty() {
        return empty();
    }
    if val.get("delta").and_then(Value::as_bool) == Some(true) {
        let text = delta.sanitize_text(raw);
        if text.is_empty() {
            return empty();
        }
        state.gemini_record_delta(kind, &text);
        return outcome(vec![DriverEvent::TextDelta { kind, text }], false);
    }
    let text = sanitize_complete_text(raw);
    delta.reset_stream();
    if text.is_empty() {
        return empty();
    }
    match state.gemini_complete(kind, &text) {
        None => outcome(vec![boundary_event()], false),
        Some(remainder) if !remainder.is_empty() => outcome(
            vec![DriverEvent::SafeDisplay {
                kind,
                text: remainder,
            }],
            false,
        ),
        _ => empty(),
    }
}

fn gemini_payload(delta: &mut DeltaRedactor, val: &Value, kind: TranscriptKind) -> DisplayOutcome {
    let mut events = Vec::new();
    let payload = val.to_string();
    push_display(delta, &mut events, kind, &payload);
    outcome(events, false)
}

pub(super) fn custom_events(
    delta: &mut DeltaRedactor,
    _state: &mut DisplayState,
    val: &Value,
) -> DisplayOutcome {
    match val.get("type").and_then(Value::as_str) {
        Some("result") => {
            let terminal = result_outcome(delta, val);
            display_status::with_status(delta, val, terminal)
        }
        Some("error") => {
            let terminal = failure_outcome(delta, val, "custom error");
            display_status::with_status(delta, val, terminal)
        }
        _ => {
            let mut events = Vec::new();
            let payload = val.to_string();
            push_display(delta, &mut events, TranscriptKind::Text, &payload);
            outcome(events, false)
        }
    }
}
