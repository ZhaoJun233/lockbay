mod claude;
mod codex;
mod delta_buffer;
mod gemini;
pub(crate) mod line_reader;
pub(super) mod monitor_emit;

pub use claude::PROTOCOL_VERSION as CLAUDE_PROTOCOL_VERSION;
pub use codex::PROTOCOL_VERSION as CODEX_PROTOCOL_VERSION;
pub use delta_buffer::{DeltaBuffer, DeltaConfig, FlushReason};
pub use gemini::PROTOCOL_VERSION as GEMINI_PROTOCOL_VERSION;
pub(crate) use line_reader::read_bounded_line;

use lockbay_core::{TranscriptKind, strip_ansi};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TranscriptFormat {
    Claude,
    Codex,
    Gemini,
    Raw,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedItem {
    pub kind: TranscriptKind,
    pub payload_json: String,
    pub context_pct: Option<u8>,
}

impl ParsedItem {
    pub(super) fn new(kind: TranscriptKind, value: Value, context_pct: Option<u8>) -> Self {
        Self {
            kind,
            payload_json: value.to_string(),
            context_pct,
        }
    }
}

/// Provider-normalized frame used by both the stateless line parser and the delta buffer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Frame {
    Item(ParsedItem),
    Delta {
        kind: TranscriptKind,
        text: String,
        scope: Option<String>,
    },
    Snapshot {
        kind: TranscriptKind,
        text: String,
        context_pct: Option<u8>,
        scope: Option<String>,
    },
    Complete {
        kind: TranscriptKind,
        text: String,
        context_pct: Option<u8>,
        scope: Option<String>,
    },
    MessageStart {
        id: Option<String>,
    },
    MessageStop,
    MessageEnd,
    BlockEnd {
        block: Option<u64>,
    },
    Boundary,
    Noop,
}

pub(super) fn extract_context_pct(value: &Value) -> Option<u8> {
    let pct = value
        .get("context_pct")
        .or_else(|| value.get("context_usage_pct"))
        .or_else(|| value.pointer("/usage/context_pct"))
        .and_then(Value::as_u64)?;
    u8::try_from(pct.min(100)).ok()
}

/// Parse a single line into provider frames; non-JSON lines degrade to a raw Text item.
pub(super) fn parse_frames_line(format: TranscriptFormat, raw_line: &str) -> Vec<Frame> {
    let trimmed = raw_line.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let clean = strip_ansi(trimmed);
    let clean_trimmed = clean.trim();
    if clean_trimmed.is_empty() {
        return Vec::new();
    }
    if format != TranscriptFormat::Raw
        && clean_trimmed.starts_with('{')
        && let Ok(val) = serde_json::from_str::<Value>(clean_trimmed)
    {
        let parsed = match format {
            TranscriptFormat::Claude => claude::parse_frames(&val),
            TranscriptFormat::Codex => codex::parse_frames(&val),
            TranscriptFormat::Gemini => gemini::parse_frames(&val),
            TranscriptFormat::Raw => Vec::new(),
        };
        if !parsed.is_empty() {
            return parsed;
        }
    }
    vec![Frame::Item(ParsedItem::new(
        TranscriptKind::Text,
        json!({ "text": clean_trimmed, "raw": true }),
        None,
    ))]
}

pub(super) fn frame_item(frame: Frame) -> Option<ParsedItem> {
    match frame {
        Frame::Item(item) => Some(item),
        Frame::Delta { kind, text, .. } => {
            Some(ParsedItem::new(kind, json!({ "text": text }), None))
        }
        Frame::Snapshot {
            kind,
            text,
            context_pct,
            ..
        }
        | Frame::Complete {
            kind,
            text,
            context_pct,
            ..
        } => Some(ParsedItem::new(kind, json!({ "text": text }), context_pct)),
        Frame::BlockEnd { .. }
        | Frame::Boundary
        | Frame::Noop
        | Frame::MessageStart { .. }
        | Frame::MessageStop
        | Frame::MessageEnd => None,
    }
}

/// 将 CLI 单行 stdout 解析为结构化 Transcript 事件；非 JSON 原始行容错降级为 `Text`，绝不中断流。
pub fn parse_line(format: TranscriptFormat, raw_line: &str) -> Vec<ParsedItem> {
    parse_frames_line(format, raw_line)
        .into_iter()
        .filter_map(frame_item)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_claude_codex_gemini_and_raw_fallback() {
        let claude = parse_line(
            TranscriptFormat::Claude,
            r#"{"type":"assistant","context_pct":84,"message":{"content":[{"type":"thinking","thinking":"hmm"},{"type":"text","text":"ok"},{"type":"tool_use","id":"t1","name":"ls","input":{}}]}}"#,
        );
        assert_eq!(claude.len(), 3);
        assert_eq!(claude[0].kind, TranscriptKind::Thinking);
        assert_eq!(claude[1].kind, TranscriptKind::Text);
        assert_eq!(claude[2].kind, TranscriptKind::ToolCall);
        assert_eq!(claude[0].context_pct, Some(84));

        let codex_call = parse_line(
            TranscriptFormat::Codex,
            r#"{"type":"item.started","item":{"type":"command_execution","cmd":"git status"}}"#,
        );
        assert_eq!(codex_call.len(), 1);
        assert_eq!(codex_call[0].kind, TranscriptKind::ToolCall);
        let codex_done = parse_line(
            TranscriptFormat::Codex,
            r#"{"type":"item.completed","item":{"type":"command_execution","exit_code":0}}"#,
        );
        assert_eq!(codex_done[0].kind, TranscriptKind::ToolResult);
        let codex_diff = parse_line(
            TranscriptFormat::Codex,
            r#"{"type":"item.completed","item":{"type":"file_change","path":"a.rs"}}"#,
        );
        assert_eq!(codex_diff[0].kind, TranscriptKind::Diff);

        let gemini_thought = parse_line(
            TranscriptFormat::Gemini,
            r#"{"type":"thought","content":"step 1","usage":{"context_pct":72}}"#,
        );
        assert_eq!(gemini_thought[0].kind, TranscriptKind::Thinking);
        assert_eq!(gemini_thought[0].context_pct, Some(72));
        let gemini_msg = parse_line(
            TranscriptFormat::Gemini,
            r#"{"type":"message","role":"model","content":"done"}"#,
        );
        assert_eq!(gemini_msg[0].kind, TranscriptKind::Text);
        let gemini_tool = parse_line(
            TranscriptFormat::Gemini,
            r#"{"type":"tool_use","name":"read","args":{}}"#,
        );
        assert_eq!(gemini_tool[0].kind, TranscriptKind::ToolCall);

        // Non-JSON / ANSI fallback must degrade to Text without breaking stream
        let raw = parse_line(TranscriptFormat::Claude, "\x1b[32mplain output\x1b[0m\n");
        assert_eq!(raw.len(), 1);
        assert_eq!(raw[0].kind, TranscriptKind::Text);
        assert!(raw[0].payload_json.contains("plain output"));
        assert!(!raw[0].payload_json.contains("\x1b"));
    }

    #[test]
    fn usage_frames_never_fabricate_context_pct() {
        let lines = [
            (
                TranscriptFormat::Claude,
                r#"{"type":"result","total_cost_usd":0.0123,"usage":{"input_tokens":10,"output_tokens":2}}"#,
            ),
            (
                TranscriptFormat::Codex,
                r#"{"type":"turn.completed","usage":{"input_tokens":10,"cached_input_tokens":4,"output_tokens":2}}"#,
            ),
            (
                TranscriptFormat::Gemini,
                r#"{"type":"result","stats":{"total_tokens":12}}"#,
            ),
        ];
        for (format, line) in lines {
            let items = parse_line(format, line);
            assert!(!items.is_empty(), "{format:?} should yield a status item");
            assert!(
                items.iter().all(|item| item.context_pct.is_none()),
                "usage frame must not invent context_pct: {items:?}"
            );
        }
    }
}
