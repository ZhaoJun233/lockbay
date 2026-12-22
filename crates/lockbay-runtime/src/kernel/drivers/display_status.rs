use super::display::{DisplayOutcome, outcome};
use crate::kernel::redaction::{DeltaRedactor, project_payload_json};
use lockbay_core::{DriverEvent, TranscriptKind};
use serde_json::Value;

/// 安全状态事件：投影并脱敏整行 JSON，保留旧 transcript 的元数据字段语义。
pub(super) fn status_event(delta: &mut DeltaRedactor, val: &Value) -> DriverEvent {
    let mut copy = val.clone();
    let mut complete = DeltaRedactor::new();
    complete.sanitize_json_text_keys_complete(&mut copy);
    let _ = delta;
    DriverEvent::SafeDisplay {
        kind: TranscriptKind::Status,
        text: project_payload_json(TranscriptKind::Status, &copy.to_string()),
    }
}

pub(super) fn status_value(delta: &mut DeltaRedactor, val: &Value) -> DisplayOutcome {
    outcome(vec![status_event(delta, val)], false)
}

pub(super) fn with_status(
    delta: &mut DeltaRedactor,
    val: &Value,
    terminal: DisplayOutcome,
) -> DisplayOutcome {
    let mut events = vec![status_event(delta, val)];
    events.extend(terminal.events);
    outcome(events, terminal.terminal)
}
