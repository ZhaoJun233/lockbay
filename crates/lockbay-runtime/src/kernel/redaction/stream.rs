use super::{
    delta::{DeltaRedactor, sanitize_json_line},
    text::redact_text,
};

pub(crate) use super::stderr::{StderrCapture, StderrSummary};

const MAX_PENDING_CHARS: usize = 65_536;
pub(super) const MAX_STDERR_CAPTURE: usize = 4096;
pub(super) const MAX_STDERR_SUMMARY: usize = 240;

/// Bounded streaming redactor: holds partial lines so secrets split across chunks are caught.
/// Over-limit fragments whose boundary cannot be proven safe are dropped and marked truncated.
#[derive(Default)]
pub(crate) struct StreamRedactor {
    pending: String,
    truncated: bool,
    discarding: bool,
    json_delta: DeltaRedactor,
}

impl StreamRedactor {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn take_truncated(&mut self) -> bool {
        std::mem::take(&mut self.truncated)
    }

    pub(crate) fn push(&mut self, chunk: &str) -> String {
        if chunk.is_empty() {
            return String::new();
        }
        let mut out = String::new();
        let mut input = chunk;
        if self.discarding {
            let Some(pos) = input.find('\n') else {
                return out;
            };
            self.discarding = false;
            input = &input[pos + 1..];
            if input.is_empty() {
                return out;
            }
        }
        self.pending.push_str(input);
        while let Some(pos) = self.pending.find('\n') {
            let line: String = self.pending.drain(..=pos).collect();
            out.push_str(&self.sanitize_line(&line));
        }
        if self.pending.len() > MAX_PENDING_CHARS {
            let target = floor_char_boundary(&self.pending, MAX_PENDING_CHARS / 2);
            let head = &self.pending[..target];
            let cut = head
                .char_indices()
                .rev()
                .find(|(_, c)| c.is_whitespace())
                .map_or(target, |(idx, ch)| idx + ch.len_utf8());
            let flushed: String = self.pending.drain(..cut).collect();
            out.push_str(&redact_text(&flushed));
            out.push_str("[TRUNCATED]");
            self.pending.clear();
            self.truncated = true;
            self.discarding = true;
        }
        out
    }

    /// Consume a final line without trailing newline; JSON frames keep held literal tails inside the frame,
    /// while text-less JSON frames flush the held tail as an independent safe frame first.
    pub(crate) fn push_final(&mut self, chunk: &str) -> Vec<String> {
        if chunk.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut input = chunk;
        if self.discarding {
            let Some(pos) = input.find('\n') else {
                return out;
            };
            self.discarding = false;
            input = &input[pos + 1..];
            if input.is_empty() {
                return out;
            }
        }
        self.pending.push_str(input);
        while let Some(pos) = self.pending.find('\n') {
            let line: String = self.pending.drain(..=pos).collect();
            out.push(self.sanitize_line(&line));
        }
        if !self.pending.is_empty() {
            let line = std::mem::take(&mut self.pending);
            out.extend(self.sanitize_line_final(&line));
        }
        out
    }

    pub(crate) fn finish_raw(&mut self) -> String {
        std::mem::take(&mut self.pending)
    }

    pub(crate) fn finish(&mut self) -> String {
        let rest = self.finish_raw();
        let mut out = if rest.is_empty() {
            String::new()
        } else {
            self.sanitize_line(&rest)
        };
        out.push_str(&self.json_delta.finish());
        out
    }

    fn sanitize_line(&mut self, line: &str) -> String {
        sanitize_json_line(&mut self.json_delta, line).unwrap_or_else(|| redact_text(line))
    }

    fn sanitize_line_final(&mut self, line: &str) -> Vec<String> {
        let Some(out) = sanitize_json_line(&mut self.json_delta, line) else {
            return vec![redact_text(line)];
        };
        let had_newline = out.ends_with('\n');
        let Ok(mut value) = serde_json::from_str::<serde_json::Value>(out.trim_end()) else {
            return vec![out];
        };
        let leaf_count = text_leaf_count(&value);
        let pending = self.json_delta.finish();
        if leaf_count == 0 {
            let mut frames = Vec::new();
            if !pending.is_empty() {
                frames.push(pending);
            }
            frames.push(out);
            return frames;
        }
        if pending.is_empty() {
            return vec![out];
        }
        let mut remaining = leaf_count;
        append_nth_text_leaf(&mut value, &mut remaining, &pending);
        let mut out = value.to_string();
        if had_newline {
            out.push('\n');
        }
        vec![out]
    }
}

fn text_leaf_count(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Array(items) => items.iter().map(text_leaf_count).sum(),
        serde_json::Value::Object(map) => map
            .iter()
            .map(|(key, item)| {
                if matches!(key.as_str(), "text" | "thinking") && item.is_string() {
                    1
                } else {
                    text_leaf_count(item)
                }
            })
            .sum(),
        _ => 0,
    }
}

fn append_nth_text_leaf(value: &mut serde_json::Value, remaining: &mut usize, pending: &str) {
    match value {
        serde_json::Value::Array(items) => {
            for item in items {
                append_nth_text_leaf(item, remaining, pending);
            }
        }
        serde_json::Value::Object(map) => {
            for (key, item) in map.iter_mut() {
                if matches!(key.as_str(), "text" | "thinking")
                    && let serde_json::Value::String(text) = item
                {
                    *remaining -= 1;
                    if *remaining == 0 {
                        text.push_str(pending);
                    }
                } else {
                    append_nth_text_leaf(item, remaining, pending);
                }
            }
        }
        _ => {}
    }
}

pub(super) fn floor_char_boundary(raw: &str, mut index: usize) -> usize {
    if index > raw.len() {
        index = raw.len();
    }
    while index > 0 && !raw.is_char_boundary(index) {
        index -= 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_redactor_handles_secret_split_across_chunks() {
        let mut r = StreamRedactor::new();
        let mut out = String::new();
        out.push_str(&r.push("first Bearer top"));
        assert!(!out.contains("Bearer top"), "{out}");
        out.push_str(&r.push("secret-tail lbp_abc"));
        out.push_str(&r.push("def tail\nplain lbp_xyz ok\n"));
        out.push_str(&r.finish());
        assert!(!out.contains("topsecret-tail"));
        assert!(!out.contains("lbp_abcdef"));
        assert!(!out.contains("lbp_xyz"));
        assert!(out.contains("Bearer [REDACTED]"));
        assert!(out.contains("plain [REDACTED] ok"));
    }

    #[test]
    fn oversized_chunks_never_panic_or_leak_secret_tail() {
        let mut r = StreamRedactor::new();
        let input = format!("{}lbp_{}", "a".repeat(34_000), "B".repeat(34_000));
        let out = r.push(&input) + &r.finish();
        assert!(r.truncated || out.contains("[TRUNCATED]"));
        assert!(!out.contains(&"B".repeat(1024)));
        assert!(!out.contains("lbp_"));

        let mut r2 = StreamRedactor::new();
        let mixed = format!("{}{}", "中".repeat(22_000), "\u{3000}tail");
        let out2 = r2.push(&mixed) + &r2.finish();
        assert!(!out2.contains('\u{3000}'));
        assert!(!out2.contains("tail"));
    }

    #[test]
    fn p1r3_tail_no_newline() {
        let mut redactor = StreamRedactor::new();
        let frame = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "hello token"}
        });
        let mut out = redactor.push_final(&frame.to_string()).join("");
        out.push_str(&redactor.finish());
        let parsed: serde_json::Value =
            serde_json::from_str(out.trim()).unwrap_or_else(|e| panic!("{e}: {out}"));
        assert_eq!(parsed["delta"]["text"], "hello token");
        assert_eq!(out.trim().matches("token").count(), 1);
    }

    #[test]
    fn p1r4_tail_after_delta() {
        let mut redactor = StreamRedactor::new();
        let delta = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "hello token"}
        });
        let first = redactor.push(&format!("{delta}\n"));
        let first: serde_json::Value =
            serde_json::from_str(first.trim()).unwrap_or_else(|e| panic!("{e}: {first}"));
        let frames =
            redactor.push_final(r#"{"type":"result","usage":{"total_tokens":1},"cost_usd":0.01}"#);
        assert_eq!(frames.len(), 2, "{frames:?}");
        assert_eq!(frames[0], "token");
        let result: serde_json::Value =
            serde_json::from_str(&frames[1]).unwrap_or_else(|e| panic!("{e}: {}", frames[1]));
        assert_eq!(result["type"], "result");
        assert!(redactor.finish().is_empty());
        let text = format!(
            "{}{}",
            first["delta"]["text"].as_str().unwrap_or(""),
            frames[0]
        );
        assert_eq!(text, "hello token");
    }

    #[test]
    fn p1r4_newline_control() {
        let mut redactor = StreamRedactor::new();
        let delta = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "hello token"}
        });
        let first = redactor.push(&format!("{delta}\n"));
        let first: serde_json::Value =
            serde_json::from_str(first.trim()).unwrap_or_else(|e| panic!("{e}: {first}"));
        let second = redactor
            .push("{\"type\":\"result\",\"usage\":{\"total_tokens\":1},\"cost_usd\":0.01}\n");
        let second: serde_json::Value =
            serde_json::from_str(second.trim()).unwrap_or_else(|e| panic!("{e}: {second}"));
        assert_eq!(second["type"], "result");
        let text = format!(
            "{}{}{}",
            first["delta"]["text"].as_str().unwrap_or(""),
            second["delta"]["text"].as_str().unwrap_or(""),
            redactor.finish()
        );
        assert_eq!(text, "hello token");
    }

    #[test]
    fn p1r3_literal_end() {
        let mut redactor = StreamRedactor::new();
        let mut text = String::new();
        for piece in ["hello ", "tok", "en"] {
            let frame = serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": piece}
            });
            let safe = redactor.push(&format!("{}\n", frame));
            let parsed: serde_json::Value =
                serde_json::from_str(safe.trim()).unwrap_or_else(|e| panic!("{e}: {safe}"));
            text.push_str(parsed["delta"]["text"].as_str().unwrap_or(""));
        }
        let tail = redactor.finish();
        text.push_str(&tail);
        assert_eq!(text, "hello token");
    }

    #[test]
    fn stderr_capture_classifies_bounds_and_hides_raw_diagnostics() {
        let mut cap = StderrCapture::new();
        cap.push("Error: unauthorized API key Bearer leaked\nsecond line lbp_secret\n");
        let Some(summary) = cap.summary() else {
            panic!("missing summary");
        };
        assert_eq!(summary.category, "auth");
        assert!(!summary.truncated);
        assert!(!summary.summary.contains("leaked"));
        assert!(summary.summary.contains("[REDACTED]"));

        let mut big = StderrCapture::new();
        big.push(&format!("boom {}\n", "x".repeat(MAX_STDERR_CAPTURE + 50)));
        let Some(summary) = big.summary() else {
            panic!("missing summary");
        };
        assert!(summary.truncated);
        assert!(summary.summary.chars().count() <= MAX_STDERR_SUMMARY);
    }
}
