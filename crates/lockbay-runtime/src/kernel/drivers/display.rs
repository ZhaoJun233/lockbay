use super::{decode::Protocol, display_claude, display_protocols, display_state::DisplayState};
use crate::kernel::redaction::DeltaRedactor;
use lockbay_core::{DriverEvent, DriverNoticeLevel, TranscriptKind};
use serde_json::Value;

pub(crate) struct DisplayOutcome {
    pub events: Vec<DriverEvent>,
    pub terminal: bool,
}

pub(super) fn outcome(events: Vec<DriverEvent>, terminal: bool) -> DisplayOutcome {
    DisplayOutcome { events, terminal }
}

pub(super) fn empty() -> DisplayOutcome {
    outcome(Vec::new(), false)
}

/// 内部刷新边界：空 Notice 仅触发编排层 flush 暂存文本，绝不进入 transcript。
pub(super) fn boundary_event() -> DriverEvent {
    DriverEvent::Notice {
        level: DriverNoticeLevel::Info,
        message: String::new(),
    }
}

/// 安全展示帧解码：仅产出 TextDelta / SafeDisplay / Completed / Failed / Notice。
pub(crate) fn decode_safe(
    protocol: Protocol,
    delta: &mut DeltaRedactor,
    state: &mut DisplayState,
    safe_line: &str,
) -> DisplayOutcome {
    let trimmed = safe_line.trim();
    if trimmed.is_empty() {
        return empty();
    }
    let parsed = if trimmed.starts_with('{') {
        serde_json::from_str::<Value>(trimmed)
            .ok()
            .filter(Value::is_object)
    } else {
        None
    };
    let Some(value) = parsed else {
        return plain_line(delta, safe_line);
    };
    match protocol {
        Protocol::Claude => display_claude::claude_events(delta, state, &value),
        Protocol::Codex => display_protocols::codex_events(delta, state, &value),
        Protocol::Gemini => display_protocols::gemini_events(delta, state, &value),
        Protocol::Custom => display_protocols::custom_events(delta, state, &value),
    }
}

fn plain_line(delta: &mut DeltaRedactor, line: &str) -> DisplayOutcome {
    let text = delta.sanitize_text(line);
    if text.is_empty() {
        return empty();
    }
    outcome(
        vec![DriverEvent::SafeDisplay {
            kind: TranscriptKind::Text,
            text,
        }],
        false,
    )
}

pub(super) fn push_display(
    delta: &mut DeltaRedactor,
    events: &mut Vec<DriverEvent>,
    kind: TranscriptKind,
    raw: &str,
) {
    if raw.is_empty() {
        return;
    }
    let text = delta.sanitize_text(raw);
    if !text.is_empty() {
        events.push(DriverEvent::SafeDisplay { kind, text });
    }
}

pub(super) fn result_outcome(delta: &mut DeltaRedactor, val: &Value) -> DisplayOutcome {
    let detail = summary_text(val).map(|raw| delta.sanitize_text(&raw));
    let detail = detail.filter(|text| !text.is_empty());
    let event = if frame_reports_error(val) {
        DriverEvent::Failed {
            reason: detail.unwrap_or_else(|| "provider reported failure".to_owned()),
        }
    } else {
        DriverEvent::Completed {
            summary: detail.map(|text| text.chars().take(240).collect()),
        }
    };
    outcome(vec![event], true)
}

pub(super) fn failure_outcome(
    delta: &mut DeltaRedactor,
    val: &Value,
    fallback: &str,
) -> DisplayOutcome {
    let reason = summary_text(val)
        .map(|raw| delta.sanitize_text(&raw))
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| fallback.to_owned());
    outcome(vec![DriverEvent::Failed { reason }], true)
}

fn frame_reports_error(val: &Value) -> bool {
    if val.get("is_error").and_then(Value::as_bool) == Some(true) {
        return true;
    }
    if val
        .get("subtype")
        .and_then(Value::as_str)
        .is_some_and(|subtype| subtype != "success" && subtype.starts_with("error"))
    {
        return true;
    }
    val.get("status")
        .and_then(Value::as_str)
        .is_some_and(|status| !matches!(status, "success" | "ok" | "completed"))
}

fn summary_text(val: &Value) -> Option<String> {
    ["/summary", "/result", "/error/message", "/message"]
        .into_iter()
        .find_map(|pointer| {
            let text = val.pointer(pointer)?.as_str()?.trim();
            (!text.is_empty()).then(|| text.to_owned())
        })
}
