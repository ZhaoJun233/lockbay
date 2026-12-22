use super::{DriverDecoder, DriverFrame, display, display_state::DisplayState, usage};
use crate::{
    artifacts::Result,
    kernel::redaction::{DeltaRedactor, StderrNoticeProjection, project_stderr_notice},
};
use lockbay_core::{DriverEvent, DriverNoticeLevel, EndReason, ExecKey, TranscriptKind};

/// 支持的 CLI 协议族：均按行解码，Custom 兼容受信脚本与交互 shell。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Protocol {
    Claude,
    Codex,
    Gemini,
    Custom,
}

/// 逐执行行解码器：Raw 帧仅产私有事件，Safe 帧仅产展示安全事件，finish 严格单次。
pub(crate) struct LineDecoder {
    protocol: Protocol,
    key: ExecKey,
    last_session: Option<String>,
    terminal_seen: bool,
    finished: bool,
    delta: DeltaRedactor,
    state: DisplayState,
}

impl LineDecoder {
    pub(crate) fn new(protocol: Protocol, key: ExecKey) -> Self {
        Self {
            protocol,
            key,
            last_session: None,
            terminal_seen: false,
            finished: false,
            delta: DeltaRedactor::new(),
            state: DisplayState::default(),
        }
    }

    fn decode_raw(&mut self, line: &str) -> Result<Vec<DriverEvent>> {
        let mut events = Vec::new();
        if let Some(session) = usage::parse_session(line)
            && self.last_session.as_deref() != Some(session.as_str())
        {
            self.last_session = Some(session.clone());
            events.push(DriverEvent::SessionCaptured {
                session_id: session,
            });
        }
        if let Some(settlement) = usage::parse_usage(self.protocol, &self.key, line)? {
            events.push(DriverEvent::Usage(settlement));
        }
        Ok(events)
    }

    fn decode_safe(&mut self, line: &str) -> Vec<DriverEvent> {
        let outcome = display::decode_safe(self.protocol, &mut self.delta, &mut self.state, line);
        if outcome.terminal {
            self.terminal_seen = true;
        }
        let mut events = outcome.events;
        if events.is_empty() {
            return events;
        }
        let streaming = events
            .iter()
            .any(|event| matches!(event, DriverEvent::TextDelta { .. }))
            || events.iter().all(
                |event| matches!(event, DriverEvent::Notice { message, .. } if message.is_empty()),
            );
        if streaming {
            return events;
        }
        let tail = self.delta.flush_pending_literal();
        if !tail.is_empty() {
            match events.last_mut() {
                Some(DriverEvent::SafeDisplay {
                    kind: TranscriptKind::Text,
                    text,
                }) => text.push_str(&tail),
                Some(DriverEvent::Completed { summary }) => {
                    let mut merged = summary.take().unwrap_or_default();
                    merged.push_str(&tail);
                    *summary = Some(merged.chars().take(240).collect());
                }
                Some(DriverEvent::Failed { reason }) => reason.push_str(&tail),
                _ => events.push(DriverEvent::SafeDisplay {
                    kind: TranscriptKind::Text,
                    text: tail,
                }),
            }
        }
        self.delta.reset_stream();
        events
    }
}

fn notice_event(line: &str) -> Vec<DriverEvent> {
    let message = match project_stderr_notice(line) {
        StderrNoticeProjection::Message(message) => message,
        StderrNoticeProjection::Suppress => return Vec::new(),
    };
    vec![DriverEvent::Notice {
        level: DriverNoticeLevel::Warning,
        message,
    }]
}

impl DriverDecoder for LineDecoder {
    fn push(&mut self, frame: DriverFrame<'_>) -> Result<Vec<DriverEvent>> {
        if self.finished {
            return Ok(Vec::new());
        }
        let raw = frame.is_raw();
        let events = match frame {
            DriverFrame::RawStdout(line) => self.decode_raw(line)?,
            DriverFrame::RawStderr(_) => Vec::new(),
            DriverFrame::SafeStdout(line) => self.decode_safe(line),
            DriverFrame::SafeStderr(line) => notice_event(line),
        };
        Ok(events
            .into_iter()
            .filter(|event| {
                if raw {
                    event.is_private()
                } else {
                    event.is_display_safe()
                }
            })
            .collect())
    }

    fn finish(&mut self, reason: EndReason) -> Result<Vec<DriverEvent>> {
        if self.finished {
            return Ok(Vec::new());
        }
        self.finished = true;
        let tail = self.delta.finish();
        let mut events = Vec::new();
        if !tail.is_empty() {
            events.push(DriverEvent::SafeDisplay {
                kind: TranscriptKind::Text,
                text: tail,
            });
        }
        if self.terminal_seen {
            return Ok(events);
        }
        let event = match reason {
            EndReason::ProcessExited { exit_code: Some(0) } => {
                DriverEvent::Completed { summary: None }
            }
            EndReason::ProcessExited { exit_code } => DriverEvent::Failed {
                reason: format!(
                    "process exited with code {}",
                    exit_code.map_or_else(|| "signal".to_owned(), |code| code.to_string())
                ),
            },
            EndReason::Eof => DriverEvent::Failed {
                reason: "stdout EOF before protocol terminal frame".to_owned(),
            },
            EndReason::Cancelled => DriverEvent::Failed {
                reason: "cancelled".to_owned(),
            },
            EndReason::Terminated => DriverEvent::Failed {
                reason: "terminated".to_owned(),
            },
        };
        events.push(event);
        Ok(events)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{
        GoalId, ProcessId, TranscriptKind, UsageCharge, UsageReport, UsageSettlement,
    };

    fn key(seq: u64) -> ExecKey {
        let goal_id: GoalId = "goal-1"
            .parse()
            .unwrap_or_else(|e| panic!("bad goal id: {e}"));
        let process_id: ProcessId = "proc-1"
            .parse()
            .unwrap_or_else(|e| panic!("bad process id: {e}"));
        ExecKey::new(goal_id, process_id, 1, seq)
    }

    fn decoder(protocol: Protocol, seq: u64) -> LineDecoder {
        LineDecoder::new(protocol, key(seq))
    }

    fn raw(decoder: &mut LineDecoder, line: &str) -> Vec<DriverEvent> {
        decoder
            .push(DriverFrame::RawStdout(line))
            .unwrap_or_else(|e| panic!("raw push failed: {e}"))
    }

    fn safe(decoder: &mut LineDecoder, line: &str) -> Vec<DriverEvent> {
        decoder
            .push(DriverFrame::SafeStdout(line))
            .unwrap_or_else(|e| panic!("safe push failed: {e}"))
    }

    fn finish(decoder: &mut LineDecoder, reason: EndReason) -> Vec<DriverEvent> {
        decoder
            .finish(reason)
            .unwrap_or_else(|e| panic!("finish failed: {e}"))
    }

    fn usage_event(events: &[DriverEvent]) -> &DriverEvent {
        events
            .iter()
            .find(|event| matches!(event, DriverEvent::Usage(_)))
            .unwrap_or_else(|| panic!("missing usage event: {events:?}"))
    }

    fn settlement(event: &DriverEvent) -> &UsageSettlement {
        match event {
            DriverEvent::Usage(settlement) => settlement,
            other => panic!("not usage: {other:?}"),
        }
    }

    fn charge(currency: &str, minor: i64) -> UsageCharge {
        UsageCharge {
            currency: currency.to_owned(),
            minor,
        }
    }

    #[test]
    fn session_capture_dedupes_and_rejects_unsafe_ids() {
        let mut claude = decoder(Protocol::Claude, 1);
        let first = raw(&mut claude, r#"{"type":"system","session_id":"sess-1"}"#);
        assert_eq!(
            first,
            vec![DriverEvent::SessionCaptured {
                session_id: "sess-1".into()
            }]
        );
        assert!(raw(&mut claude, r#"{"type":"system","session_id":"sess-1"}"#).is_empty());
        for bad in [
            r#"{"type":"system","session_id":"--flag"}"#,
            r#"{"type":"system","session_id":"a b"}"#,
            r#"{"type":"system","session_id":""}"#,
        ] {
            assert!(raw(&mut claude, bad).is_empty(), "{bad}");
        }

        let mut codex = decoder(Protocol::Codex, 2);
        let thread = raw(
            &mut codex,
            r#"{"type":"thread.started","thread_id":"th-1"}"#,
        );
        assert_eq!(
            thread,
            vec![DriverEvent::SessionCaptured {
                session_id: "th-1".into()
            }]
        );
    }

    #[test]
    fn raw_usage_decoding_covers_exact_estimated_missing_and_zero() {
        let mut claude = decoder(Protocol::Claude, 1);
        let events = raw(
            &mut claude,
            r#"{"type":"assistant","session_id":"s-1","message":{"id":"m1","usage":{"input_tokens":10,"output_tokens":2,"cache_creation_input_tokens":1,"cache_read_input_tokens":3}}}"#,
        );
        let first = settlement(usage_event(&events));
        assert_eq!(first.tokens, UsageReport::Exact(16));
        assert_eq!(first.cost, UsageReport::Missing);
        assert_eq!(events.len(), 2, "session + usage only: {events:?}");

        let events = raw(
            &mut claude,
            r#"{"type":"result","subtype":"success","total_cost_usd":0.0123,"usage":{"input_tokens":10,"output_tokens":2}}"#,
        );
        let estimated = settlement(usage_event(&events));
        assert_eq!(estimated.tokens, UsageReport::Exact(12));
        assert_eq!(
            estimated.cost,
            UsageReport::Estimated(charge("USD", 1)),
            "sub-cent decimal is an estimate"
        );

        let events = raw(
            &mut claude,
            r#"{"type":"result","subtype":"success","total_cost_usd":0.5}"#,
        );
        let cost_only = settlement(usage_event(&events));
        assert_eq!(cost_only.tokens, UsageReport::Missing);
        assert_eq!(cost_only.cost, UsageReport::Exact(charge("USD", 50)));

        let events = raw(
            &mut claude,
            r#"{"type":"result","subtype":"success","usage":{"input_tokens":0,"output_tokens":0},"cost_minor":0,"currency":"USD"}"#,
        );
        let zero = settlement(usage_event(&events));
        assert_eq!(zero.tokens, UsageReport::Exact(0));
        assert_eq!(zero.cost, UsageReport::Exact(charge("USD", 0)));

        let mut codex = decoder(Protocol::Codex, 2);
        let events = raw(
            &mut codex,
            r#"{"type":"turn.completed","usage":{"input_tokens":100,"cached_input_tokens":40,"output_tokens":20}}"#,
        );
        let codex_usage = settlement(usage_event(&events));
        assert_eq!(codex_usage.tokens, UsageReport::Exact(120));
        assert_eq!(codex_usage.cost, UsageReport::Missing);

        let events = raw(
            &mut codex,
            r#"{"type":"turn.completed","estimated":true,"usage":{"input_tokens":1,"output_tokens":1}}"#,
        );
        let estimated_tokens = settlement(usage_event(&events));
        assert_eq!(estimated_tokens.tokens, UsageReport::Estimated(2));

        let mut gemini = decoder(Protocol::Gemini, 3);
        let events = raw(
            &mut gemini,
            r#"{"type":"result","status":"success","stats":{"input_tokens":100,"output_tokens":20,"cached_tokens":40,"thoughts_tokens":5}}"#,
        );
        assert_eq!(
            settlement(usage_event(&events)).tokens,
            UsageReport::Exact(125)
        );
        let events = raw(
            &mut gemini,
            r#"{"type":"result","status":"success","stats":{"total_tokens":120}}"#,
        );
        assert_eq!(
            settlement(usage_event(&events)).tokens,
            UsageReport::Exact(120)
        );

        let mut custom = decoder(Protocol::Custom, 4);
        let events = raw(
            &mut custom,
            r#"{"type":"usage","tokens":7,"cost_minor":0,"currency":"USD"}"#,
        );
        let custom_usage = settlement(usage_event(&events));
        assert_eq!(custom_usage.tokens, UsageReport::Exact(7));
        assert_eq!(custom_usage.cost, UsageReport::Exact(charge("USD", 0)));

        let events = raw(
            &mut custom,
            r#"{"type":"usage","tokens":5,"cost_minor":10,"currency":"usd"}"#,
        );
        let bad_currency = settlement(usage_event(&events));
        assert_eq!(bad_currency.tokens, UsageReport::Exact(5));
        assert_eq!(bad_currency.cost, UsageReport::Missing);

        assert!(
            raw(&mut custom, r#"{"type":"usage","tokens":-5}"#).is_empty(),
            "negative counters must never produce a settlement"
        );
        assert!(
            custom
                .push(DriverFrame::RawStderr("ignored"))
                .unwrap_or_else(|e| panic!("{e}"))
                .is_empty()
        );
        let notice = custom
            .push(DriverFrame::SafeStderr("safe warning"))
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(matches!(
            notice.as_slice(),
            [DriverEvent::Notice {
                level: DriverNoticeLevel::Warning,
                ..
            }]
        ));
    }

    #[test]
    fn raw_frames_never_emit_display_events_and_usage_ids_are_scoped() {
        let mut claude = decoder(Protocol::Claude, 1);
        assert!(
            raw(&mut claude, r#"{"type":"result","subtype":"success"}"#).is_empty(),
            "raw terminal frame must not emit Completed"
        );
        assert!(
            raw(
                &mut claude,
                r#"{"type":"assistant","message":{"content":[{"type":"text","text":"secret"}]}}"#
            )
            .is_empty(),
            "raw text must not enter display chain"
        );
        let usage_line = r#"{"type":"result","subtype":"success","usage":{"input_tokens":4}}"#;
        let first = raw(&mut claude, usage_line);
        let mut second = decoder(Protocol::Claude, 2);
        let other = raw(&mut second, usage_line);
        let first_id = &settlement(usage_event(&first)).request_id;
        let other_id = &settlement(usage_event(&other)).request_id;
        assert_ne!(first_id, other_id);
        assert!(first_id.len() <= 128);
        assert!(first_id.bytes().all(|b| b.is_ascii_graphic()));
        assert!(first.iter().all(DriverEvent::is_private));
        assert!(
            first
                .iter()
                .all(|event| matches!(event, DriverEvent::Usage(_)))
        );

        let completed = safe(&mut claude, r#"{"type":"result","subtype":"success"}"#);
        assert!(matches!(
            completed.as_slice(),
            [
                DriverEvent::SafeDisplay {
                    kind: TranscriptKind::Status,
                    ..
                },
                DriverEvent::Completed { summary: None }
            ]
        ));
        assert!(completed.iter().all(DriverEvent::is_display_safe));
    }

    #[test]
    fn safe_display_decodes_protocols_and_masks_cross_delta_secrets() {
        let mut claude = decoder(Protocol::Claude, 1);
        let first = safe(
            &mut claude,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"Bearer "}}}"#,
        );
        let second = safe(
            &mut claude,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"SUPERSECRET tail"}}}"#,
        );
        assert!(matches!(
            first.as_slice(),
            [DriverEvent::TextDelta {
                kind: TranscriptKind::Text,
                text
            }] if text == "Bearer "
        ));
        assert!(
            !format!("{second:?}").contains("SUPERSECRET"),
            "cross-delta secret leaked: {second:?}"
        );
        assert!(matches!(
            second.as_slice(),
            [DriverEvent::TextDelta {
                kind: TranscriptKind::Text,
                text
            }] if text == "[REDACTED] tail"
        ));

        let init = safe(
            &mut claude,
            r#"{"type":"system","subtype":"init","session_id":"sess-private"}"#,
        );
        assert!(matches!(
            init.as_slice(),
            [DriverEvent::SafeDisplay {
                kind: TranscriptKind::Status,
                ..
            }]
        ));
        assert!(!format!("{init:?}").contains("sess-private"));
        let assistant = safe(
            &mut claude,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Answer"},{"type":"thinking","thinking":"plan"}]}}"#,
        );
        assert_eq!(assistant.len(), 2);
        assert!(
            assistant
                .iter()
                .all(|event| matches!(event, DriverEvent::SafeDisplay { .. }))
        );

        let mut codex = decoder(Protocol::Codex, 2);
        let item = safe(
            &mut codex,
            r#"{"type":"item.completed","item":{"id":"i1","type":"agent_message","text":"Done."}}"#,
        );
        assert!(matches!(
            item.as_slice(),
            [DriverEvent::SafeDisplay {
                kind: TranscriptKind::Text,
                text
            }] if text == "Done."
        ));
        let turn = safe(&mut codex, r#"{"type":"turn.completed"}"#);
        assert!(matches!(turn.last(), Some(DriverEvent::Completed { .. })));
        let failed = safe(
            &mut codex,
            r#"{"type":"turn.failed","error":{"message":"boom"}}"#,
        );
        assert!(matches!(
            failed.last(),
            Some(DriverEvent::Failed { reason }) if reason == "boom"
        ));

        let mut gemini = decoder(Protocol::Gemini, 3);
        let delta = safe(
            &mut gemini,
            r#"{"type":"message","role":"model","content":"Hel","delta":true}"#,
        );
        assert!(matches!(
            delta.as_slice(),
            [DriverEvent::TextDelta {
                kind: TranscriptKind::Text,
                ..
            }]
        ));
        let complete = safe(
            &mut gemini,
            r#"{"type":"message","role":"model","content":"Hello"}"#,
        );
        assert!(matches!(
            complete.as_slice(),
            [DriverEvent::SafeDisplay {
                kind: TranscriptKind::Text,
                ..
            }]
        ));
        let result = safe(
            &mut gemini,
            r#"{"type":"result","status":"error","error":{"message":"quota"}}"#,
        );
        assert!(matches!(
            result.last(),
            Some(DriverEvent::Failed { reason }) if reason == "quota"
        ));

        let mut custom = decoder(Protocol::Custom, 4);
        let plain = safe(&mut custom, "plain C:/Users/Fixture/key.txt output");
        assert!(matches!(
            plain.as_slice(),
            [DriverEvent::SafeDisplay {
                kind: TranscriptKind::Text,
                text
            }] if !text.contains("C:/Users") && text.contains("[PATH]")
        ));
        let done = safe(&mut custom, r#"{"type":"result","subtype":"success"}"#);
        assert!(matches!(done.last(), Some(DriverEvent::Completed { .. })));
        let err = safe(&mut custom, r#"{"type":"error","message":"bad"}"#);
        assert!(matches!(
            err.last(),
            Some(DriverEvent::Failed { reason }) if reason == "bad"
        ));
    }

    #[test]
    fn finish_is_single_and_maps_all_end_reasons() {
        for (reason, expect_completed, needle) in [
            (EndReason::ProcessExited { exit_code: Some(0) }, true, ""),
            (EndReason::ProcessExited { exit_code: Some(7) }, false, "7"),
            (
                EndReason::ProcessExited { exit_code: None },
                false,
                "signal",
            ),
            (EndReason::Cancelled, false, "cancelled"),
            (EndReason::Terminated, false, "terminated"),
            (EndReason::Eof, false, "EOF"),
        ] {
            let mut decoder = decoder(Protocol::Claude, 1);
            let events = finish(&mut decoder, reason);
            assert_eq!(events.len(), 1, "{reason:?}");
            match &events[0] {
                DriverEvent::Completed { .. } => assert!(expect_completed, "{reason:?}"),
                DriverEvent::Failed { reason: text } => {
                    assert!(!expect_completed, "{reason:?}");
                    assert!(text.contains(needle), "{text} missing {needle}");
                }
                other => panic!("unexpected terminal event: {other:?}"),
            }
            assert!(finish(&mut decoder, reason).is_empty());
            assert!(
                decoder
                    .push(DriverFrame::SafeStdout("late"))
                    .unwrap_or_else(|e| panic!("{e}"))
                    .is_empty()
            );
            assert!(
                decoder
                    .push(DriverFrame::RawStdout(r#"{"type":"usage","tokens":1}"#))
                    .unwrap_or_else(|e| panic!("{e}"))
                    .is_empty()
            );
        }

        let mut decoded = decoder(Protocol::Claude, 9);
        let terminal = safe(&mut decoded, r#"{"type":"result","subtype":"success"}"#);
        assert!(matches!(
            terminal.last(),
            Some(DriverEvent::Completed { .. })
        ));
        assert!(
            finish(
                &mut decoded,
                EndReason::ProcessExited { exit_code: Some(0) }
            )
            .is_empty()
        );
        assert!(finish(&mut decoded, EndReason::Cancelled).is_empty());
    }

    #[test]
    fn safe_stderr_projects_json_private_fields_recursively() {
        let mut claude = decoder(Protocol::Claude, 1);
        let notice = |decoder: &mut LineDecoder, line: &str| {
            decoder
                .push(DriverFrame::SafeStderr(line))
                .unwrap_or_else(|e| panic!("{e}"))
        };
        assert!(
            notice(
                &mut claude,
                r#"{"session_id":"R1_PRIVATE_ID","type":"usage","tokens":10}"#
            )
            .is_empty()
        );
        let nested = notice(
            &mut claude,
            r#"{"outer":{"session_id":"SID_A","thread_id":"TH_A","usage":{"input_tokens":5},"cost_minor":7,"message":"diagnostic ok"},"total_cost_usd":0.1}"#,
        );
        assert_eq!(nested.len(), 1, "{nested:?}");
        let rendered = format!("{nested:?}");
        for forbidden in [
            "SID_A",
            "TH_A",
            "input_tokens",
            "cost_minor",
            "total_cost_usd",
        ] {
            assert!(
                !rendered.contains(forbidden),
                "leaked {forbidden}: {rendered}"
            );
        }
        assert!(rendered.contains("diagnostic ok"), "{rendered}");
        let array = notice(
            &mut claude,
            r#"[{"session_id":"SID_B","text":"array diag"}]"#,
        );
        assert!(!format!("{array:?}").contains("SID_B"));
        assert!(format!("{array:?}").contains("array diag"));
        let plain = notice(&mut claude, "safe warning");
        assert!(matches!(
            plain.as_slice(),
            [DriverEvent::Notice { message, .. }] if message == "safe warning"
        ));
    }

    #[test]
    fn stderr_json_never_interrupts_stdout_delta_redaction() {
        let delta = |text: &str| {
            serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text}
            })
            .to_string()
        };
        let mut claude = decoder(Protocol::Claude, 1);
        let plain = safe(&mut claude, "Bearer [REDACTED] safe");
        assert!(
            matches!(plain.as_slice(), [DriverEvent::SafeDisplay { text, .. }] if text == "Bearer [REDACTED] safe")
        );
        let first = safe(&mut claude, &delta("Bearer "));
        assert!(matches!(
            first.as_slice(),
            [DriverEvent::TextDelta { text, .. }] if text == "Bearer "
        ));
        let stderr = claude
            .push(DriverFrame::SafeStderr(r#"{"text":"normal diagnostic"}"#))
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(stderr.iter().all(DriverEvent::is_display_safe));
        let second = safe(&mut claude, &delta("R1DELTAEND done"));
        assert!(!format!("{second:?}").contains("R1DELTAEND"), "{second:?}");
        assert!(matches!(
            second.as_slice(),
            [DriverEvent::TextDelta { text, .. }] if text == "[REDACTED] done"
        ));

        let mut split = decoder(Protocol::Claude, 2);
        assert!(safe(&mut split, &delta("Bea")).is_empty());
        let _ = split
            .push(DriverFrame::SafeStderr(
                r#"{"session_id":"SID_C","text":"diag"}"#,
            ))
            .unwrap_or_else(|e| panic!("{e}"));
        let completed = safe(&mut split, &delta("rer R1DELTAEND done"));
        assert!(!format!("{completed:?}").contains("R1DELTAEND"));
        assert!(matches!(
            completed.as_slice(),
            [DriverEvent::TextDelta { text, .. }] if text == "Bearer [REDACTED] done"
        ));
    }

    fn delta_line(text: &str) -> String {
        serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": text}
        })
        .to_string()
    }

    fn safe_events_text(events: &[DriverEvent]) -> String {
        events
            .iter()
            .filter_map(|event| match event {
                DriverEvent::TextDelta { text, .. } | DriverEvent::SafeDisplay { text, .. } => {
                    Some(text.as_str())
                }
                _ => None,
            })
            .collect()
    }

    fn safe_delta_texts(decoder: &mut LineDecoder, chunks: &[&str]) -> String {
        let mut out = String::new();
        for chunk in chunks {
            let events = safe(decoder, &delta_line(chunk));
            out.push_str(&safe_events_text(&events));
        }
        let tail = finish(decoder, EndReason::Eof);
        out.push_str(&safe_events_text(&tail));
        out
    }

    #[test]
    fn safe_delta_redaction_covers_auth_split_escaped_quotes_and_control_text() {
        let mut auth = decoder(Protocol::Claude, 1);
        let text = safe_delta_texts(&mut auth, &["Authorization: Bea", "rer R1DELTAEND done"]);
        assert!(!text.contains("R1DELTAEND"), "{text}");
        assert!(text.contains("[REDACTED]"), "{text}");

        let mut auth_key = decoder(Protocol::Claude, 2);
        let text = safe_delta_texts(
            &mut auth_key,
            &["Authoriz", "ation: Bearer R1DELTAEND done"],
        );
        assert!(!text.contains("R1DELTAEND"), "{text}");
        assert!(text.contains("[REDACTED]"), "{text}");

        let mut escaped = decoder(Protocol::Claude, 3);
        let text = safe_delta_texts(
            &mut escaped,
            &[r#"{"tok"#, r#"en":"abc\"R1DELTAEND"} done"#],
        );
        assert_eq!(text, r#"{"token":"[REDACTED]"} done"#);
        assert!(!text.contains("R1DELTAEND"));

        let mut ws = decoder(Protocol::Claude, 4);
        let text = safe_delta_texts(&mut ws, &[r#"{"password":"abc"#, r#"\"R2_SUFFIX"}"#]);
        assert_eq!(text, r#"{"password":"[REDACTED]"}"#);
        assert!(!text.contains("R2_SUFFIX"));

        let mut key = decoder(Protocol::Claude, 5);
        let text = safe_delta_texts(&mut key, &[r#"{"tok"#, r#"en":"R1DELTAEND"} done"#]);
        assert_eq!(text, r#"{"token":"[REDACTED]"} done"#);

        let mut control = decoder(Protocol::Claude, 6);
        let text = safe_delta_texts(&mut control, &["hello ", "Bea", "ch 中文!"]);
        assert_eq!(text, "hello Beach 中文!");
        assert_eq!(text.matches("hello Beach 中文!").count(), 1);
    }

    #[test]
    fn safe_stderr_nested_json_drops_private_fields_and_keeps_diagnostics() {
        let mut claude = decoder(Protocol::Claude, 7);
        let nested = serde_json::json!({"thread_id": "PRIVATE_B", "text": "ok"}).to_string();
        let diag = serde_json::json!({
            "message": [
                {"session_id": "PRIVATE_A", "text": "good"},
                nested
            ]
        })
        .to_string();
        let events = claude
            .push(DriverFrame::SafeStderr(&diag))
            .unwrap_or_else(|e| panic!("{e}"));
        let rendered = format!("{events:?}");
        assert!(rendered.contains("good"), "{rendered}");
        assert!(rendered.contains("ok"), "{rendered}");
        assert!(!rendered.contains("PRIVATE_"), "{rendered}");
    }
}
