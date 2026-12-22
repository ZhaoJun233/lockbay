use super::{delta_scan::Scanner, notice::private_notice_key, text::redact_text};
use lockbay_core::TranscriptKind;
use serde_json::Value;

/// Stateful filter for credentials split across adjacent streaming text deltas.
#[derive(Default)]
pub(crate) struct DeltaRedactor {
    scanner: Scanner,
}

fn is_stream_delta(value: &Value) -> bool {
    matches!(
        value.get("type").and_then(Value::as_str),
        Some("content_block_delta" | "stream_event")
    ) || value.get("delta").and_then(Value::as_bool) == Some(true)
}

fn sanitize_json_value(delta: &mut DeltaRedactor, streaming: bool, value: &mut Value) {
    match value {
        Value::Array(items) => {
            for item in items {
                sanitize_json_value(delta, streaming, item);
            }
        }
        Value::Object(map) => {
            map.retain(|key, _| !private_notice_key(key));
            for (key, item) in map.iter_mut() {
                if matches!(key.as_str(), "text" | "thinking")
                    && let Value::String(text) = item
                {
                    *text = if streaming {
                        delta.sanitize_text(text)
                    } else {
                        sanitize_complete_text(text)
                    };
                } else {
                    sanitize_json_value(delta, streaming, item);
                }
            }
        }
        Value::String(text) => *text = redact_text(text),
        _ => {}
    }
}

/// Parse a valid JSON protocol line and redact its text leaves without touching outer escapes.
pub(super) fn sanitize_json_line(delta: &mut DeltaRedactor, line: &str) -> Option<String> {
    let had_newline = line.ends_with('\n');
    let body = line.trim_end_matches(['\n', '\r']);
    let trimmed = body.trim();
    if !trimmed.starts_with('{') && !trimmed.starts_with('[') {
        return None;
    }
    let mut value = serde_json::from_str::<Value>(trimmed).ok()?;
    if !value.is_object() && !value.is_array() {
        return None;
    }
    let streaming = is_stream_delta(&value);
    sanitize_json_value(delta, streaming, &mut value);
    let mut out = value.to_string();
    if had_newline {
        out.push('\n');
    }
    Some(out)
}

pub(crate) fn sanitize_complete_text(raw: &str) -> String {
    let mut redactor = DeltaRedactor::new();
    let mut out = redactor.push(raw);
    out.push_str(&redactor.finish());
    out
}

impl DeltaRedactor {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn push(&mut self, chunk: &str) -> String {
        self.scanner.push(chunk)
    }

    pub(crate) fn finish(&mut self) -> String {
        self.scanner.finish()
    }

    pub(crate) fn reset_stream(&mut self) {
        self.scanner.reset();
    }

    pub(crate) fn flush_pending_literal(&mut self) -> String {
        self.scanner.flush_pending()
    }

    pub(crate) fn sanitize_text(&mut self, raw: &str) -> String {
        self.push(raw)
    }

    /// Sanitize text-like leaves of a projected JSON value with cross-delta credential state.
    pub(crate) fn sanitize_json_text_keys(&mut self, value: &mut Value) {
        match value {
            Value::Array(items) => {
                for item in items {
                    self.sanitize_json_text_keys(item);
                }
            }
            Value::Object(map) => {
                for (key, item) in map.iter_mut() {
                    if matches!(key.as_str(), "text" | "thinking")
                        && let Value::String(text) = item
                    {
                        *text = self.sanitize_text(text);
                    } else {
                        self.sanitize_json_text_keys(item);
                    }
                }
            }
            _ => {}
        }
    }

    /// Sanitize a complete JSON value; each text leaf is flushed independently.
    pub(crate) fn sanitize_json_text_keys_complete(&mut self, value: &mut Value) {
        match value {
            Value::Array(items) => {
                for item in items {
                    self.sanitize_json_text_keys_complete(item);
                }
            }
            Value::Object(map) => {
                for (key, item) in map.iter_mut() {
                    if matches!(key.as_str(), "text" | "thinking")
                        && let Value::String(text) = item
                    {
                        *text = sanitize_complete_text(text);
                    } else {
                        self.sanitize_json_text_keys_complete(item);
                    }
                }
            }
            _ => {}
        }
    }

    fn sanitize_payload_leaf(&mut self, raw: &str) -> String {
        let mut safe = self.push(raw);
        safe.push_str(&self.scanner.flush_pending());
        safe
    }

    /// Sanitize a projected transcript payload with cross-delta credential state.
    pub(crate) fn sanitize_payload(&mut self, kind: TranscriptKind, payload_json: &str) -> String {
        if !matches!(kind, TranscriptKind::Text | TranscriptKind::Thinking) {
            return payload_json.to_owned();
        }
        let Ok(mut value) = serde_json::from_str::<Value>(payload_json) else {
            return payload_json.to_owned();
        };
        let Some(map) = value.as_object_mut() else {
            return payload_json.to_owned();
        };
        let key = if kind == TranscriptKind::Thinking && map.contains_key("thinking") {
            "thinking"
        } else {
            "text"
        };
        if let Some(raw) = map.get(key).and_then(Value::as_str).map(str::to_owned) {
            let safe = self.sanitize_payload_leaf(&raw);
            map.insert(key.to_owned(), Value::String(safe));
        }
        if let Some(raw) = map.get("text").and_then(Value::as_str).map(str::to_owned)
            && key != "text"
        {
            let safe = self.sanitize_payload_leaf(&raw);
            map.insert("text".to_owned(), Value::String(safe));
        }
        value.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_bearer_value_split_across_deltas() {
        let mut delta = DeltaRedactor::new();
        let first = delta.sanitize_text("Bearer ");
        let second = delta.sanitize_text("DELTA_A rest");
        assert!(!first.contains("DELTA_A"));
        assert!(!second.contains("DELTA_A"), "{second}");
        assert!(second.contains("[REDACTED]"), "{second}");
        let third = delta.sanitize_text(" /home/user/.ssh/KEY_A");
        assert!(!third.contains("KEY_A"), "{third}");
    }

    #[test]
    fn holds_split_introducer_prefix_and_redacts_value_mid_split() {
        assert_eq!(DeltaRedactor::new().push("Bea"), "");
        let mut split = DeltaRedactor::new();
        assert_eq!(split.push("Bea"), "");
        let rest = split.push("rer R1DELTAEND done");
        assert_eq!(rest, "Bearer [REDACTED] done");
        assert!(!rest.contains("R1DELTAEND"));
        assert_eq!(split.finish(), "");

        let mut mid = DeltaRedactor::new();
        assert_eq!(mid.push("Bearer AB1234"), "Bearer [REDACTED]");
        let tail = mid.push("R1DELTAEND done");
        assert_eq!(tail, " done");
        assert!(!tail.contains("R1DELTAEND"));
        assert_eq!(mid.finish(), "");
    }

    #[test]
    fn every_introducer_cut_point_redacts_secret_suffix() {
        for introducer in [
            "Bearer ",
            "Authorization: ",
            "sk-",
            "ghp_",
            "api_key=",
            "token=",
            "password=",
            "lbp_",
        ] {
            for (index, _) in introducer.char_indices().chain([(introducer.len(), ' ')]) {
                let mut redactor = DeltaRedactor::new();
                let mut out = redactor.push(&introducer[..index]);
                out.push_str(&redactor.push(&format!("{}SECRET_TAIL done", &introducer[index..])));
                out.push_str(&redactor.finish());
                assert!(
                    !out.contains("SECRET_TAIL"),
                    "cut at {index} of {introducer:?} leaked: {out:?}"
                );
                assert!(out.contains("[REDACTED]"), "cut at {index}: {out:?}");
            }
        }
    }

    #[test]
    fn ordinary_text_is_not_held_and_finish_flushes_trailing_prefix() {
        let mut redactor = DeltaRedactor::new();
        assert_eq!(redactor.push("Hel"), "Hel");
        assert_eq!(redactor.push("lo"), "lo");
        assert_eq!(redactor.finish(), "");
        let mut trailing = DeltaRedactor::new();
        assert_eq!(trailing.push("Hello Bea"), "Hello ");
        assert_eq!(trailing.finish(), "Bea");
    }

    #[test]
    fn json_quoted_value_and_marker_are_stable_across_passes() {
        let mut redactor = DeltaRedactor::new();
        let first = redactor.push(r#"{"token":""#);
        let second = redactor.push("secret\"}");
        assert_eq!(first, r#"{"token":""#);
        assert_eq!(second, "[REDACTED]\"}");
        let combined = format!("{first}{second}");
        assert!(!combined.contains("secret"));
        assert_eq!(combined, r#"{"token":"[REDACTED]"}"#);
        let once = sanitize_complete_text("Bearer secret tail");
        assert_eq!(once, "Bearer [REDACTED] tail");
        assert_eq!(sanitize_complete_text(&once), once);
        assert_eq!(sanitize_complete_text("token=secret"), "token=[REDACTED]");
        assert_eq!(
            sanitize_complete_text("token=[REDACTED]"),
            "token=[REDACTED]"
        );
    }

    #[test]
    fn authorization_scheme_splits_and_redacts_following_credential() {
        let mut split = DeltaRedactor::new();
        let first = split.push("Authorization: Bea");
        let second = split.push("rer R1DELTAEND done");
        let combined = format!("{first}{second}{}", split.finish());
        assert_eq!(combined, "Authorization: Bearer [REDACTED] done");
        assert!(!combined.contains("R1DELTAEND"));

        let mut cut = DeltaRedactor::new();
        let mut out = cut.push("Authoriz");
        out.push_str(&cut.push("ation: Bearer R1DELTAEND done"));
        out.push_str(&cut.finish());
        assert!(!out.contains("R1DELTAEND"), "{out}");
        assert!(out.contains("[REDACTED]"), "{out}");

        let mut lower = DeltaRedactor::new();
        let mut out = lower.push("authorization: basic SEK");
        out.push_str(&lower.push("RET_TAIL done"));
        out.push_str(&lower.finish());
        assert!(!out.contains("RET_TAIL"), "{out}");
        assert!(out.contains("[REDACTED]"), "{out}");
    }

    #[test]
    fn escaped_json_quoted_values_track_backslashes_across_splits() {
        let mut escaped = DeltaRedactor::new();
        let first = escaped.push(r#"{"tok"#);
        let second = escaped.push(r#"en":"abc\"R1DELTAEND"} done"#);
        let combined = format!("{first}{second}{}", escaped.finish());
        assert_eq!(combined, r#"{"token":"[REDACTED]"} done"#);
        assert!(!combined.contains("R1DELTAEND"));

        let mut trailing = DeltaRedactor::new();
        let first = trailing.push(r#"{"password":"abc"#);
        let second = trailing.push(r#"\"R2_SUFFIX"} done"#);
        let combined = format!("{first}{second}{}", trailing.finish());
        assert_eq!(combined, r#"{"password":"[REDACTED]"} done"#);
        assert!(!combined.contains("R2_SUFFIX"));

        let mut slash_end = DeltaRedactor::new();
        let first = slash_end.push(r#"{"password":"abc\"#);
        let second = slash_end.push(r#""R3_SUFFIX"} done"#);
        let combined = format!("{first}{second}{}", slash_end.finish());
        assert_eq!(combined, r#"{"password":"[REDACTED]"} done"#);
        assert!(!combined.contains("R3_SUFFIX"));

        let mut single = DeltaRedactor::new();
        let first = single.push("password='abc\\");
        let second = single.push("'SINGLE_TAIL' rest");
        let combined = format!("{first}{second}{}", single.finish());
        assert!(!combined.contains("SINGLE_TAIL"), "{combined}");
    }

    #[test]
    fn json_value_split_redacts_password_suffix_without_leaking() {
        let mut redactor = DeltaRedactor::new();
        let first = redactor.push(r#"{"password":"abc"#);
        let second = redactor.push(r#"\"R2_SUFFIX"}"#);
        let combined = format!("{first}{second}{}", redactor.finish());
        assert_eq!(combined, r#"{"password":"[REDACTED]"}"#);
        assert!(!combined.contains("R2_SUFFIX"));
    }

    #[test]
    fn text_control_prefix_is_preserved_once_across_deltas() {
        let mut redactor = DeltaRedactor::new();
        let mut out = redactor.push("hello ");
        out.push_str(&redactor.push("Bea"));
        out.push_str(&redactor.push("ch 中文!"));
        out.push_str(&redactor.finish());
        assert_eq!(out, "hello Beach 中文!");
        assert_eq!(out.matches("hello Beach 中文!").count(), 1);
    }

    #[test]
    fn structured_json_line_sanitizer_preserves_escapes_and_strips_private_fields() {
        let mut delta = DeltaRedactor::new();
        let line = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "session_id": "PRIVATE_S",
            "delta": {"type": "text_delta", "text": "{\"tok"}
        })
        .to_string()
            + "\n";
        let first = sanitize_json_line(&mut delta, &line).unwrap_or_else(|| panic!("json line"));
        assert!(!first.contains("PRIVATE_S"), "{first}");
        let line2 = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "en\":\"abc\\\"R1DELTAEND\"} done"}
        })
        .to_string()
            + "\n";
        let second = sanitize_json_line(&mut delta, &line2).unwrap_or_else(|| panic!("json line"));
        let parsed: Value = serde_json::from_str(second.trim()).unwrap_or_else(|e| panic!("{e}"));
        let text = parsed
            .pointer("/delta/text")
            .and_then(Value::as_str)
            .unwrap_or("");
        let combined = format!("{}{}", first.trim(), text);
        assert!(!combined.contains("R1DELTAEND"), "{combined}");
        assert!(combined.contains("[REDACTED]"), "{combined}");
    }
}
