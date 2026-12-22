use super::{
    schema::{is_secretish_key, safe_key},
    text::redact_text,
};
use serde_json::{Map, Value};

const MAX_NOTICE_CHARS: usize = 240;

/// Structured projection outcome for SafeStderr lines.
pub(crate) enum StderrNoticeProjection {
    Suppress,
    Message(String),
}

pub(super) fn private_notice_key(key: &str) -> bool {
    if !safe_key(key) {
        return true;
    }
    let lower = key.to_ascii_lowercase().replace('-', "_");
    if lower == "tokens"
        || lower.ends_with("_tokens")
        || matches!(
            lower.as_str(),
            "usage"
                | "stats"
                | "cost"
                | "cost_minor"
                | "cost_usd"
                | "total_cost_usd"
                | "currency"
                | "estimated"
                | "usage_estimated"
                | "request_id"
                | "uuid"
                | "turn_id"
                | "user_id"
                | "message_id"
                | "conversation_id"
                | "transcript_path"
        )
    {
        return true;
    }
    is_secretish_key(key)
}

fn strip_private(value: Value, depth: u8) -> Value {
    if depth > 8 {
        return Value::Null;
    }
    match value {
        Value::String(text) => {
            let trimmed = text.trim();
            if (trimmed.starts_with('{') || trimmed.starts_with('['))
                && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
                && (parsed.is_object() || parsed.is_array())
            {
                let cleaned = strip_private(parsed, depth + 1);
                return Value::String(cleaned.to_string());
            }
            Value::String(redact_text(&text))
        }
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| strip_private(item, depth))
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, item) in map {
                if private_notice_key(&key) {
                    continue;
                }
                out.insert(key, strip_private(item, depth));
            }
            Value::Object(out)
        }
        other => other,
    }
}

fn meta_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "type" | "event" | "level" | "subtype" | "kind" | "category"
    )
}

fn has_diagnostic_content(value: &Value, top: bool) -> bool {
    match value {
        Value::String(text) => !text.trim().is_empty(),
        Value::Number(_) | Value::Bool(_) => true,
        Value::Array(items) => items.iter().any(|item| has_diagnostic_content(item, false)),
        Value::Object(map) => map.iter().any(|(key, item)| {
            if top && meta_key(key) {
                return false;
            }
            has_diagnostic_content(item, false)
        }),
        Value::Null => false,
    }
}

fn truncate_notice(raw: &str) -> Option<String> {
    let redacted = redact_text(raw);
    let trimmed = redacted.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.chars().take(MAX_NOTICE_CHARS).collect())
}

/// Project SafeStderr text: strip private/session/metering fields recursively before redaction.
pub(crate) fn project_stderr_notice(raw: &str) -> StderrNoticeProjection {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return StderrNoticeProjection::Suppress;
    }
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        match serde_json::from_str::<Value>(trimmed) {
            Ok(value) if value.is_object() || value.is_array() => {
                let cleaned = strip_private(value, 0);
                if !has_diagnostic_content(&cleaned, true) {
                    return StderrNoticeProjection::Suppress;
                }
                return match truncate_notice(&cleaned.to_string()) {
                    Some(message) => StderrNoticeProjection::Message(message),
                    None => StderrNoticeProjection::Suppress,
                };
            }
            Ok(_) => {}
            Err(_) => {}
        }
    }
    match truncate_notice(trimmed) {
        Some(message) => StderrNoticeProjection::Message(message),
        None => StderrNoticeProjection::Suppress,
    }
}
