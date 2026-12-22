use super::{ParsedItem, TranscriptFormat, parse_frames_line};
use lockbay_core::TranscriptKind;
use std::collections::HashMap;

mod claude;
mod core;
mod scope;

const DEFAULT_MAX_BYTES: usize = 4096;
const DEFAULT_WINDOW_MS: u64 = 250;
const MAX_EMITTED_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeltaConfig {
    pub max_bytes: usize,
    pub window_ms: u64,
}

impl Default for DeltaConfig {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_BYTES,
            window_ms: DEFAULT_WINDOW_MS,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushReason {
    ByteLimit,
    TimeWindow,
    BlockEnd,
    AbnormalExit,
}

#[derive(Clone)]
struct Segment {
    kind: TranscriptKind,
    scope: String,
    text: String,
}

struct ScopeState {
    kind: TranscriptKind,
    emitted: String,
    overflowed: bool,
    last_complete: Option<String>,
    consumed: bool,
    streamed: bool,
}

impl ScopeState {
    fn new(kind: TranscriptKind, streamed: bool) -> Self {
        Self {
            kind,
            emitted: String::new(),
            overflowed: false,
            last_complete: None,
            consumed: false,
            streamed,
        }
    }
}

/// Per-execution bounded streaming delta buffer with identity-scoped deduplication.
///
/// Input lines are expected to be already projected/redacted; every emitted item keeps the
/// existing `DeltaRedactor` boundary downstream. Streamed text is tracked per message/block/item
/// identity (bounded), so a terminal complete frame deduplicates only against its own scope
/// while distinct blocks/items with identical text never cancel each other.
pub struct DeltaBuffer {
    config: DeltaConfig,
    pending: Vec<Segment>,
    pending_bytes: usize,
    pending_since_ms: Option<u64>,
    scopes: HashMap<String, ScopeState>,
    scope_order: Vec<String>,
    claude: claude::ClaudeState,
}

impl DeltaBuffer {
    pub fn new(config: DeltaConfig) -> Self {
        Self {
            config,
            pending: Vec::new(),
            pending_bytes: 0,
            pending_since_ms: None,
            scopes: HashMap::new(),
            scope_order: Vec::new(),
            claude: claude::ClaudeState::new(),
        }
    }

    /// Feed one projected line; returns items ready to persist in chronological order.
    pub fn push_line(
        &mut self,
        format: TranscriptFormat,
        safe_line: &str,
        now_ms: u64,
    ) -> Vec<ParsedItem> {
        let mut out = core::tick(self, now_ms);
        for frame in parse_frames_line(format, safe_line) {
            if format == TranscriptFormat::Claude {
                claude::apply(self, frame, now_ms, &mut out);
            } else {
                core::apply(self, frame, now_ms, &mut out);
            }
        }
        out
    }

    /// Flush pending deltas once the configured time window has elapsed.
    pub fn tick(&mut self, now_ms: u64) -> Vec<ParsedItem> {
        core::tick(self, now_ms)
    }

    /// Explicit flush used for block end or abnormal exit handling by callers.
    pub fn flush(&mut self, reason: FlushReason) -> Vec<ParsedItem> {
        core::flush(self, reason)
    }

    /// Flush remaining deltas and drop per-stream dedup state (EOF / abnormal exit).
    pub fn finish(&mut self) -> Vec<ParsedItem> {
        core::finish(self)
    }

    pub(in crate::kernel) fn window_ms(&self) -> u64 {
        self.config.window_ms
    }
}

impl DeltaBuffer {
    fn start_pending(&mut self, now_ms: u64) {
        if self.pending_since_ms.is_none() {
            self.pending_since_ms = Some(now_ms);
        }
    }

    fn scope(&mut self, key: &str, kind: TranscriptKind, streamed: bool) -> &mut ScopeState {
        if !self.scopes.contains_key(key) {
            self.scope_order.push(key.to_owned());
            self.scopes
                .insert(key.to_owned(), ScopeState::new(kind, streamed));
        }
        let state = self.scopes.get_mut(key).unwrap_or_else(|| unreachable!());
        if streamed {
            state.streamed = true;
        }
        state
    }

    fn recompute_bytes(&mut self) {
        self.pending_bytes = self.pending.iter().map(|s| s.text.len()).sum();
        if self.pending.is_empty() {
            self.pending_since_ms = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::redaction::DeltaRedactor;
    use serde_json::{Value, json};

    fn texts(items: &[ParsedItem]) -> Vec<(TranscriptKind, String)> {
        items
            .iter()
            .map(|item| {
                let value: Value = serde_json::from_str(&item.payload_json).unwrap_or(Value::Null);
                (
                    item.kind,
                    value
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                )
            })
            .collect()
    }

    fn claude_delta(text: &str) -> String {
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}})
            .to_string()
    }

    fn claude_text_message(text: &str) -> String {
        json!({"type":"assistant","message":{"id":"m","content":[{"type":"text","text":text}]}})
            .to_string()
    }

    #[test]
    fn flushes_on_byte_limit_window_block_end_and_abnormal_exit() {
        // Byte limit: pending is flushed before exceeding max_bytes.
        let mut buf = DeltaBuffer::new(DeltaConfig {
            max_bytes: 4,
            window_ms: 1000,
        });
        let first = buf.push_line(TranscriptFormat::Claude, &claude_delta("Hi "), 10);
        assert!(first.is_empty());
        let second = buf.push_line(TranscriptFormat::Claude, &claude_delta("there"), 11);
        assert_eq!(
            texts(&second),
            vec![
                (TranscriptKind::Text, "Hi ".to_owned()),
                (TranscriptKind::Text, "there".to_owned())
            ]
        );

        // Time window: no output before expiry, flush at boundary, then complete dedups.
        let mut timed = DeltaBuffer::new(DeltaConfig {
            max_bytes: 1024,
            window_ms: 100,
        });
        assert!(
            timed
                .push_line(TranscriptFormat::Claude, &claude_delta("Hel"), 1000)
                .is_empty()
        );
        assert!(timed.tick(1099).is_empty());
        let flushed = timed.tick(1100);
        assert_eq!(
            texts(&flushed),
            vec![(TranscriptKind::Text, "Hel".to_owned())]
        );
        let complete = timed.push_line(
            TranscriptFormat::Claude,
            &claude_text_message("Hello"),
            1101,
        );
        assert_eq!(
            texts(&complete),
            vec![(TranscriptKind::Text, "lo".to_owned())]
        );

        // Block end via content_block_stop.
        let mut blocked = DeltaBuffer::new(DeltaConfig::default());
        assert!(
            blocked
                .push_line(TranscriptFormat::Claude, &claude_delta("block"), 1)
                .is_empty()
        );
        let ended = blocked.push_line(
            TranscriptFormat::Claude,
            r#"{"type":"content_block_stop","index":0}"#,
            2,
        );
        assert_eq!(
            texts(&ended),
            vec![(TranscriptKind::Text, "block".to_owned())]
        );

        // Abnormal exit flushes pending exactly once.
        let mut exited = DeltaBuffer::new(DeltaConfig::default());
        assert!(
            exited
                .push_line(TranscriptFormat::Claude, &claude_delta("partial"), 5)
                .is_empty()
        );
        let done = exited.finish();
        assert_eq!(
            texts(&done),
            vec![(TranscriptKind::Text, "partial".to_owned())]
        );
        assert!(exited.finish().is_empty());
    }

    #[test]
    fn terminal_complete_deduplicates_buffered_and_flushed_prefix_exactly_once() {
        let mut buf = DeltaBuffer::new(DeltaConfig {
            max_bytes: 4096,
            window_ms: 4096,
        });
        let mut out = Vec::new();
        out.extend(buf.push_line(TranscriptFormat::Claude, &claude_delta("Hel"), 1));
        out.extend(buf.push_line(TranscriptFormat::Claude, &claude_delta("lo "), 2));
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            &claude_text_message("Hello world"),
            3,
        ));
        // Replaying the same complete message must not emit a duplicate.
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            &claude_text_message("Hello world"),
            4,
        ));
        let all: String = texts(&out).into_iter().map(|(_, t)| t).collect();
        assert_eq!(all, "Hello world");
    }

    #[test]
    fn boundary_resets_dedup_between_turns_and_items_flush_in_order() {
        let mut buf = DeltaBuffer::new(DeltaConfig::default());
        let mut out = Vec::new();
        out.extend(buf.push_line(TranscriptFormat::Claude, &claude_delta("same"), 10));
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            r#"{"type":"assistant","message":{"id":"m1","content":[{"type":"text","text":"same"}]}}"#,
            11,
        ));
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            r#"{"type":"result","subtype":"success"}"#,
            12,
        ));
        out.extend(buf.push_line(TranscriptFormat::Claude, &claude_delta("same"), 13));
        out.extend(buf.push_line(TranscriptFormat::Claude, &claude_text_message("same"), 14));
        let kinds: Vec<_> = out.iter().map(|item| item.kind).collect();
        assert_eq!(
            kinds,
            vec![
                TranscriptKind::Text,
                TranscriptKind::Status,
                TranscriptKind::Text
            ]
        );
        let chunks: Vec<String> = texts(&out).into_iter().map(|(_, t)| t).collect();
        assert_eq!(chunks, vec!["same", "", "same"]);
    }

    #[test]
    fn buffered_deltas_stay_compatible_with_cross_delta_redaction() {
        let mut buf = DeltaBuffer::new(DeltaConfig {
            max_bytes: 4096,
            window_ms: 4096,
        });
        let mut redactor = DeltaRedactor::new();
        let mut raw_out = Vec::new();
        raw_out.extend(buf.push_line(TranscriptFormat::Claude, &claude_delta("Bearer "), 1));
        raw_out.extend(buf.push_line(TranscriptFormat::Claude, &claude_delta("SECRET_A tail"), 2));
        raw_out.extend(buf.push_line(
            TranscriptFormat::Claude,
            &claude_text_message("Bearer SECRET_A tail"),
            3,
        ));
        raw_out.extend(buf.finish());
        let safe: Vec<String> = raw_out
            .iter()
            .map(|item| redactor.sanitize_payload(item.kind, &item.payload_json))
            .collect();
        let joined = safe.join("\n");
        assert!(!joined.contains("SECRET_A"), "{joined}");
        assert!(joined.contains("[REDACTED]"), "{joined}");
        assert_eq!(
            texts(&raw_out)
                .iter()
                .map(|(_, t)| t.as_str())
                .collect::<String>(),
            "Bearer SECRET_A tail"
        );
    }

    #[test]
    fn complete_without_deltas_and_mismatch_emit_terminal_text_once() {
        let mut buf = DeltaBuffer::new(DeltaConfig::default());
        let out = buf.push_line(
            TranscriptFormat::Claude,
            &claude_text_message("whole message"),
            1,
        );
        assert_eq!(
            texts(&out),
            vec![(TranscriptKind::Text, "whole message".to_owned())]
        );
        let mut buf = DeltaBuffer::new(DeltaConfig::default());
        buf.push_line(TranscriptFormat::Claude, &claude_delta("other"), 1);
        let out = buf.push_line(
            TranscriptFormat::Claude,
            &claude_text_message("unexpected terminal"),
            2,
        );
        assert_eq!(
            texts(&out),
            vec![(TranscriptKind::Text, "unexpected terminal".to_owned())]
        );
    }

    #[test]
    fn claude_distinct_text_blocks_do_not_cross_dedup_across_window() {
        let mut buf = DeltaBuffer::new(DeltaConfig {
            max_bytes: 4096,
            window_ms: 100,
        });
        let alpha = json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Alpha"}}}).to_string();
        let beta = json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Beta"}}).to_string();
        let block0_stop =
            r#"{"type":"stream_event","event":{"type":"content_block_stop","index":0}}"#;
        let block1_stop = r#"{"type":"content_block_stop","index":1}"#;
        let mut out = Vec::new();
        out.extend(buf.push_line(TranscriptFormat::Claude, &alpha, 0));
        out.extend(buf.tick(100));
        out.extend(buf.push_line(TranscriptFormat::Claude, block0_stop, 101));
        out.extend(buf.push_line(TranscriptFormat::Claude, &beta, 102));
        out.extend(buf.push_line(TranscriptFormat::Claude, block1_stop, 103));
        let complete = r#"{"type":"assistant","message":{"id":"m-2","content":[{"type":"text","text":"Alpha"},{"type":"text","text":"Beta"}]}}"#;
        out.extend(buf.push_line(TranscriptFormat::Claude, complete, 104));
        out.extend(buf.finish());
        let joined: String = texts(&out).into_iter().map(|(_, t)| t).collect();
        assert_eq!(joined, "AlphaBeta");
    }

    #[test]
    fn codex_distinct_item_ids_with_same_text_both_emit_once() {
        let mut buf = DeltaBuffer::new(DeltaConfig::default());
        let item1 =
            r#"{"type":"item.completed","item":{"id":"i-1","type":"agent_message","text":"Yes"}}"#;
        let item2 =
            r#"{"type":"item.completed","item":{"id":"i-2","type":"agent_message","text":"Yes"}}"#;
        let mut out = Vec::new();
        out.extend(buf.push_line(TranscriptFormat::Codex, item1, 1));
        out.extend(buf.push_line(TranscriptFormat::Codex, item1, 2));
        out.extend(buf.push_line(TranscriptFormat::Codex, item2, 3));
        out.extend(buf.finish());
        let lines: Vec<String> = texts(&out).into_iter().map(|(_, t)| t).collect();
        assert_eq!(lines, vec!["Yes", "Yes"]);
    }

    fn claude_stream(event: serde_json::Value) -> String {
        json!({ "type": "stream_event", "event": event }).to_string()
    }

    fn claude_message(id: &str, text: &str) -> String {
        json!({
            "type": "assistant",
            "message": { "id": id, "content": [{ "type": "text", "text": text }] }
        })
        .to_string()
    }

    #[test]
    fn claude_two_messages_reusing_block_index_dedup_per_message() {
        let mut buf = DeltaBuffer::new(DeltaConfig {
            max_bytes: 4096,
            window_ms: 100,
        });
        let mut out = Vec::new();
        for (idx, (id, text)) in [("msg1", "Alpha"), ("msg2", "Beta")].iter().enumerate() {
            let base = 1000 + idx as u64 * 500;
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"message_start","message":{"id":id}})),
                base,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}})),
                base + 1,
            ));
            out.extend(buf.tick(base + 350));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"content_block_stop","index":0})),
                base + 351,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_message(id, text),
                base + 352,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"message_stop"})),
                base + 353,
            ));
        }
        out.extend(buf.finish());
        let chunks: Vec<String> = texts(&out).into_iter().map(|(_, t)| t).collect();
        assert_eq!(chunks, vec!["Alpha", "Beta"]);
    }

    #[test]
    fn claude_message_stop_before_complete_dedups_reused_block_index() {
        let mut buf = DeltaBuffer::new(DeltaConfig {
            max_bytes: 4096,
            window_ms: 100,
        });
        let mut out = Vec::new();
        for (idx, (id, text)) in [("msg-A", "Alpha"), ("msg-B", "Beta")].iter().enumerate() {
            let base = 1000 + idx as u64 * 500;
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"message_start","message":{"id":id}})),
                base,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}})),
                base + 1,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}})),
                base + 2,
            ));
            out.extend(buf.tick(base + 350));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"content_block_stop","index":0})),
                base + 351,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"message_stop"})),
                base + 352,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_message(id, text),
                base + 353,
            ));
        }
        out.extend(buf.finish());
        let chunks: Vec<String> = texts(&out).into_iter().map(|(_, t)| t).collect();
        assert_eq!(chunks, vec!["Alpha", "Beta"]);
    }

    #[test]
    fn claude_unindexed_two_blocks_dedup_against_complete_message() {
        let mut buf = DeltaBuffer::new(DeltaConfig {
            max_bytes: 4096,
            window_ms: 100,
        });
        let delta = |text: &str| {
            json!({"type":"content_block_delta","delta":{"type":"text_delta","text":text}})
                .to_string()
        };
        let stop = r#"{"type":"content_block_stop"}"#;
        let complete = r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Alpha"},{"type":"text","text":"Beta"}]}}"#;
        let mut out = Vec::new();
        out.extend(buf.push_line(TranscriptFormat::Claude, &delta("Alpha"), 10));
        out.extend(buf.tick(120));
        out.extend(buf.push_line(TranscriptFormat::Claude, stop, 121));
        out.extend(buf.push_line(TranscriptFormat::Claude, &delta("Beta"), 122));
        out.extend(buf.push_line(TranscriptFormat::Claude, stop, 123));
        out.extend(buf.push_line(TranscriptFormat::Claude, complete, 124));
        out.extend(buf.finish());
        let chunks: Vec<String> = texts(&out).into_iter().map(|(_, t)| t).collect();
        assert_eq!(chunks, vec!["Alpha", "Beta"]);
    }

    #[test]
    fn claude_distinct_messages_same_text_emit_twice_and_same_message_replay_once() {
        let process = |id: &str| claude_stream(json!({"type":"message_start","message":{"id":id}}));
        let mut buf = DeltaBuffer::new(DeltaConfig {
            max_bytes: 4096,
            window_ms: 100,
        });
        let mut out = Vec::new();
        for (idx, id) in ["msgA", "msgB"].iter().enumerate() {
            let base = 1000 + idx as u64 * 100;
            out.extend(buf.push_line(TranscriptFormat::Claude, &process(id), base));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Same"}})),
                base + 1,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"content_block_stop","index":0})),
                base + 2,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_message(id, "Same"),
                base + 3,
            ));
            out.extend(buf.push_line(
                TranscriptFormat::Claude,
                &claude_stream(json!({"type":"message_stop"})),
                base + 4,
            ));
        }
        // Replay the full same message stream and complete assistant frame.
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            &claude_stream(json!({"type":"message_start","message":{"id":"msgB"}})),
            1300,
        ));
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            &claude_stream(json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Same"}})),
            1301,
        ));
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            &claude_stream(json!({"type":"content_block_stop","index":0})),
            1302,
        ));
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            &claude_message("msgB", "Same"),
            1303,
        ));
        out.extend(buf.push_line(
            TranscriptFormat::Claude,
            &claude_stream(json!({"type":"message_stop"})),
            1304,
        ));
        out.extend(buf.finish());
        let chunks: Vec<String> = texts(&out).into_iter().map(|(_, t)| t).collect();
        assert_eq!(chunks, vec!["Same", "Same"]);
    }
}
