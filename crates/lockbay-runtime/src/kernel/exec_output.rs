use super::{
    drivers::AgentDriver,
    exit_merge::TerminalFrameOutcome,
    monitor_io::OutputContext,
    redaction::{DeltaRedactor, project_stdout_lines},
    runner::{self, OutputStreamKind},
    transcript::{DeltaBuffer, DeltaConfig, ParsedItem},
};
use crate::artifacts::Result;
use lockbay_core::{DriverEvent, EndReason, ExecKey, TranscriptKind};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
pub(super) struct OutputPipeline {
    pub(super) events: runner::OutputPipeline,
    pub(super) delta: DeltaRedactor,
    pub(super) transcript_delta: DeltaBuffer,
    started: Instant,
    pub(super) protocol_terminal: TerminalFrameOutcome,
    pending_deltas: Vec<(TranscriptKind, String)>,
    pending_since_ms: Option<u64>,
    exec_key: ExecKey,
    saw_usage: bool,
}
impl OutputPipeline {
    pub(super) fn from_driver(
        driver: Arc<dyn AgentDriver>,
        key: ExecKey,
        mirror: Option<runner::LogMirror>,
    ) -> Self {
        let mut events = runner::OutputPipeline::new(driver.decoder(key.clone()));
        if let Some(mirror) = mirror {
            events = events.with_log_mirror(mirror);
        }
        Self {
            events,
            delta: DeltaRedactor::new(),
            transcript_delta: DeltaBuffer::new(DeltaConfig::default()),
            started: Instant::now(),
            protocol_terminal: TerminalFrameOutcome::None,
            pending_deltas: Vec::new(),
            pending_since_ms: None,
            exec_key: key,
            saw_usage: false,
        }
    }
    pub(super) fn mark_usage(&mut self) {
        self.saw_usage = true;
    }
    pub(super) fn saw_usage(&self) -> bool {
        self.saw_usage
    }
    pub(super) fn missing_turn_request_id(&self) -> String {
        format!(
            "os1:turn-missing:{}:{}:{}:{}",
            self.exec_key.goal_id.as_str(),
            self.exec_key.process_id.as_str(),
            self.exec_key.generation,
            self.exec_key.exec_seq
        )
    }
    pub(super) fn push_text_delta(&mut self, kind: TranscriptKind, text: &str) {
        if text.is_empty() {
            return;
        }
        let now = self.now_ms();
        match self.pending_deltas.last_mut() {
            Some((seen, buf)) if *seen == kind => {
                if buf.len() < 64 * 1024 {
                    buf.push_str(text);
                }
            }
            _ => self.pending_deltas.push((kind, text.to_owned())),
        }
        if self.pending_since_ms.is_none() {
            self.pending_since_ms = Some(now);
        }
    }
    pub(super) fn take_pending_deltas(&mut self) -> Vec<ParsedItem> {
        self.pending_since_ms = None;
        self.pending_deltas
            .drain(..)
            .map(|(kind, text)| ParsedItem {
                kind,
                payload_json: json!({ "text": text }).to_string(),
                context_pct: None,
            })
            .collect()
    }
    pub(super) fn take_expired_deltas(&mut self, now_ms: u64) -> Vec<ParsedItem> {
        let expired = self
            .pending_since_ms
            .is_some_and(|since| now_ms.saturating_sub(since) >= self.transcript_delta.window_ms());
        if expired {
            self.take_pending_deltas()
        } else {
            Vec::new()
        }
    }
    pub(super) fn now_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
    pub(super) fn wait_timeout(&self) -> Duration {
        Duration::from_millis(self.transcript_delta.window_ms().max(1))
    }
    pub(super) fn feed_stdout(&mut self, chunk: &str) -> Result<Vec<DriverEvent>> {
        self.events.push_stdout(chunk)
    }
    pub(super) fn feed_stderr(&mut self, chunk: &str) -> Result<Vec<DriverEvent>> {
        self.events.push_stderr(chunk)
    }
    pub(super) fn finish(&mut self, reason: EndReason) -> Result<Vec<DriverEvent>> {
        let (tail, terminal) = super::runner::finish_split(&mut self.events, reason)?;
        let mut events = tail;
        events.extend(terminal);
        Ok(events)
    }
    pub(super) fn finish_phases(
        &mut self,
        reason: EndReason,
    ) -> Result<(Vec<DriverEvent>, Vec<DriverEvent>)> {
        super::runner::finish_split(&mut self.events, reason)
    }
}
#[derive(Default)]
struct MirrorState {
    stdout_json: DeltaRedactor,
    stdout_plain: DeltaRedactor,
    stderr_json: DeltaRedactor,
    stderr_plain: DeltaRedactor,
}
impl MirrorState {
    fn json(&mut self, stream: OutputStreamKind) -> &mut DeltaRedactor {
        match stream {
            OutputStreamKind::Stdout => &mut self.stdout_json,
            OutputStreamKind::Stderr => &mut self.stderr_json,
        }
    }
    fn plain(&mut self, stream: OutputStreamKind) -> &mut DeltaRedactor {
        match stream {
            OutputStreamKind::Stdout => &mut self.stdout_plain,
            OutputStreamKind::Stderr => &mut self.stderr_plain,
        }
    }
    fn finish(&mut self, stream: OutputStreamKind) -> String {
        let json = self.json(stream).finish();
        let plain = self.plain(stream).finish();
        format!("{json}{plain}")
    }
}
struct MirrorSink {
    store: super::process_log::ProcessLogStore,
    binding: super::process_log::ProcessLogBinding,
    db: std::path::PathBuf,
}
fn append_final_leaf(value: &mut Value, tail: &str) -> bool {
    match value {
        Value::Array(items) => items.iter_mut().any(|v| append_final_leaf(v, tail)),
        Value::Object(map) => {
            for key in ["text", "thinking"] {
                if let Some(Value::String(text)) = map.get_mut(key) {
                    text.push_str(tail);
                    return true;
                }
            }
            map.values_mut().any(|item| append_final_leaf(item, tail))
        }
        _ => false,
    }
}
impl MirrorSink {
    fn append(&mut self, safe: &str) {
        let trimmed = safe.trim_end();
        if trimmed.is_empty() {
            return;
        }
        if let Err(err) = self
            .store
            .append(&self.binding, &self.db, &format!("{trimmed}\r\n"))
        {
            tracing::debug!(%err, "process log mirror append skipped");
        }
    }
}
pub(super) fn process_log_mirror(ctx: &OutputContext) -> Option<runner::LogMirror> {
    let store = ctx.process_log.as_ref()?.clone();
    let binding = super::process_log::ProcessLogBinding::parse(
        &ctx.workspace_id,
        ctx.goal_id.as_str(),
        ctx.proc_id.as_str(),
    )
    .map_err(|err| tracing::debug!(%err, "process log binding rejected"))
    .ok()?;
    let state = Arc::new(Mutex::new(MirrorState::default()));
    let sink = Arc::new(Mutex::new(MirrorSink {
        store,
        binding,
        db: ctx.db_path.clone(),
    }));
    let line_state = Arc::clone(&state);
    let line_sink = Arc::clone(&sink);
    let line = move |stream: OutputStreamKind, safe_line: &str, is_final: bool| {
        let Ok(mut state) = line_state.lock() else {
            return;
        };
        let safe = match serde_json::from_str::<serde_json::Value>(safe_line.trim()) {
            Ok(mut value) => {
                let delta = state.json(stream);
                delta.sanitize_json_text_keys(&mut value);
                let mut pending = if is_final {
                    delta.finish()
                } else {
                    String::new()
                };
                if !pending.is_empty() && append_final_leaf(&mut value, &pending) {
                    pending.clear();
                }
                let json = project_stdout_lines(&value.to_string());
                if pending.is_empty() {
                    json
                } else {
                    format!("{}\n{json}", project_stdout_lines(&pending))
                }
            }
            Err(_) => {
                let mut safe = state.plain(stream).sanitize_text(safe_line);
                if is_final {
                    safe.push_str(&state.plain(stream).finish());
                }
                project_stdout_lines(&safe)
            }
        };
        if let Ok(mut sink) = line_sink.lock() {
            sink.append(&safe);
        }
    };
    let finish = move |stream: OutputStreamKind| {
        let flushed = state
            .lock()
            .map(|mut state| state.finish(stream))
            .unwrap_or_default();
        if let Ok(mut sink) = sink.lock() {
            sink.append(&flushed);
        }
    };
    Some(runner::LogMirror::new(line, finish))
}
#[cfg(test)]
mod compat_support {
    use super::OutputPipeline;
    use crate::kernel::drivers::driver_for;
    use lockbay_core::{ExecKey, GoalId, ProcessId};

    impl OutputPipeline {
        /// 兼容既有预算单测的构造入口（仅测试模式暴露）。
        pub(crate) fn new(preset_id: &str) -> Self {
            let driver = driver_for(preset_id).unwrap_or_else(|e| panic!("{e}"));
            let goal_id: GoalId = "goal-1".parse().unwrap_or_else(|e| panic!("{e}"));
            let process_id: ProcessId = "proc_1".parse().unwrap_or_else(|e| panic!("{e}"));
            Self::from_driver(driver, ExecKey::new(goal_id, process_id, 1, 1), None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        child_proc::ExecClock,
        drivers::driver_for,
        exec_events::{consume_stderr_chunk, consume_stdout_chunk, finish_pipeline},
        exec_handle::{LiveRoot, RootState},
        input_queue::StartupGate,
        monitor_io::{LineControl, OutputContext},
        paths::PathScope,
        policy_gate::{PolicyContext, PolicyGate},
        process_log::{ProcessLogBinding, ProcessLogStore},
        root_guard::RootConfig,
        service::AgentOsKernel,
    };
    use lockbay_core::{
        CapMask, ContextMode, EndReason, ExecKey, GoalId, IsolationMode, PermissionMode, ProcessId,
        ProcessKind,
    };
    use lockbay_store::{
        Blackboard, NewGoal, NewProcess,
        transcript_page::{TranscriptPage, TranscriptPageQuery},
        usage::Limits,
    };
    use std::sync::atomic::AtomicBool;
    use tempfile::tempdir;

    struct CaseFixture {
        _temp: tempfile::TempDir,
        kernel: AgentOsKernel,
        db: std::path::PathBuf,
        goal_id: GoalId,
        proc_id: ProcessId,
        ctx: OutputContext,
    }

    fn root_config(repo: &std::path::Path, goal_id: &GoalId) -> RootConfig {
        let gate = PolicyGate::new(PolicyContext {
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            scope: PathScope::new(repo, vec![]).unwrap_or_else(|e| panic!("{e}")),
        })
        .unwrap_or_else(|e| panic!("{e}"));
        RootConfig {
            workspace_id: "ws-0123456789ab".into(),
            repo_root: repo.to_path_buf(),
            db_path: repo.join("board.db"),
            goal_id: goal_id.clone(),
            prompt: "p".into(),
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            custom_cmd: None,
            isolation_mode: IsolationMode::SharedReadWrite,
            permission_mode: PermissionMode::Auto,
            skills_index_path: repo.join("skills.json"),
            max_turns: 4,
            context_threshold_pct: 80,
            terminals: Default::default(),
            policy_gate: gate,
            max_exec_ms: None,
        }
    }

    fn case_fixture() -> CaseFixture {
        let temp = tempdir().unwrap_or_else(|e| panic!("{e}"));
        let repo = temp.path();
        let db = repo.join("board.db");
        let goal_id: GoalId = "goal-orch0001".parse().unwrap_or_else(|e| panic!("{e}"));
        let proc_id: ProcessId = "proc-orch0001".parse().unwrap_or_else(|e| panic!("{e}"));
        let mut board = Blackboard::new(&db).unwrap_or_else(|e| panic!("{e}"));
        board
            .create_goal(&NewGoal {
                goal_id: goal_id.clone(),
                workspace_id: "ws-0123456789ab".into(),
                title: "t".into(),
                prompt: "p".into(),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::SharedReadWrite,
                model_name: None,
                reasoning_effort: None,
                reference_dirs: Vec::new(),
                usage_limits: Limits::default(),
            })
            .unwrap_or_else(|e| panic!("{e}"));
        board
            .create_process(&NewProcess {
                process_id: proc_id.clone(),
                goal_id: goal_id.clone(),
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::SharedReadWrite,
                context_mode: ContextMode::Persistent,
                cap_mask: CapMask::for_kind(ProcessKind::Root),
                depth: 0,
                generation: 2,
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: None,
            })
            .unwrap_or_else(|e| panic!("{e}"));
        drop(board);
        let kernel = AgentOsKernel::new(temp.path().join("data"), 0, None);
        let cfg = root_config(repo, &goal_id);
        let live = LiveRoot {
            process_id: proc_id.clone(),
            generation: 2,
            turns: 1,
            config: cfg,
            cancel: Arc::new(AtomicBool::new(false)),
            clock: ExecClock::start_running(),
            stdin: None,
            state: RootState::Running,
            exec_seq: 7,
            cwd: repo.to_path_buf(),
            single_turn: false,
            launcher: None,
            on_running: None,
            exec: None,
        };
        kernel
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(goal_id.clone(), Arc::new(Mutex::new(live)));
        let gate = StartupGate::new();
        gate.commit();
        let store = ProcessLogStore::new(&kernel.inner.data_dir).unwrap_or_else(|e| panic!("{e}"));
        let ctx = OutputContext {
            db_path: db.clone(),
            goal_id: goal_id.clone(),
            proc_id: proc_id.clone(),
            repo_root: repo.to_path_buf(),
            terminals: Default::default(),
            context_threshold_pct: 80,
            workspace_id: "ws-0123456789ab".into(),
            process_log: Some(store),
            root_exec: Some((2, 7, gate)),
        };
        CaseFixture {
            _temp: temp,
            kernel,
            db,
            goal_id,
            proc_id,
            ctx,
        }
    }

    fn run_case(first: &str, second: &str, stderr: &str) -> (String, String, String) {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        let mut rx = f.kernel.subscribe_transcript(&f.goal_id);
        let delta = |text: &str| {
            serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text}
            })
            .to_string()
        };
        let send = |pipeline: &mut OutputPipeline, line: &str| {
            matches!(
                consume_stdout_chunk(&f.kernel.inner, &f.ctx, pipeline, &format!("{line}\n"))
                    .unwrap_or_else(|e| panic!("{e}")),
                LineControl::Continue
            )
        };
        assert!(send(
            &mut pipeline,
            r#"{"type":"system","session_id":"priv-0007"}"#
        ));
        consume_stdout_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, "Bearer R1CHU")
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(send(&mut pipeline, "NKEND safe"));
        assert!(send(&mut pipeline, &delta(first)));
        consume_stderr_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, stderr)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(send(&mut pipeline, &delta(second)));
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        let binding =
            ProcessLogBinding::parse("ws-0123456789ab", f.goal_id.as_str(), f.proc_id.as_str())
                .unwrap_or_else(|e| panic!("{e}"));
        let raw = f
            .ctx
            .process_log
            .as_ref()
            .and_then(|store| store.read_log(&binding, &f.db).ok().flatten())
            .map(|(text, _)| text)
            .unwrap_or_default();
        let board = Blackboard::read_snapshot(&f.db).unwrap_or_else(|e| panic!("{e}"));
        let rows = board
            .list_transcript_page(
                &f.goal_id,
                &TranscriptPageQuery {
                    page: TranscriptPage::After(0),
                    limit: 100,
                    max_bytes: 65536,
                },
            )
            .unwrap_or_else(|e| panic!("{e}"));
        let transcript = rows
            .iter()
            .map(|row| row.payload_json.clone())
            .collect::<Vec<_>>()
            .join("|");
        let mut ws = String::new();
        while let Ok(event) = rx.try_recv() {
            ws.push_str(&serde_json::to_string(&event).unwrap_or_default());
        }
        (raw, transcript, ws)
    }

    fn run_probe(first: &str, second: &str, stderr: &str) -> (String, String, String) {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        let rx = f.kernel.subscribe_transcript(&f.goal_id);
        let delta = |text: &str| {
            serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text}
            })
            .to_string()
        };
        let send = |pipeline: &mut OutputPipeline, line: &str| {
            matches!(
                consume_stdout_chunk(&f.kernel.inner, &f.ctx, pipeline, &format!("{line}\n"))
                    .unwrap_or_else(|e| panic!("{e}")),
                LineControl::Continue
            )
        };
        assert!(send(
            &mut pipeline,
            r#"{"type":"system","session_id":"priv-0007"}"#
        ));
        consume_stdout_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, "Bearer R1CHU")
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(send(&mut pipeline, "NKEND safe"));
        assert!(send(&mut pipeline, &delta(first)));
        consume_stderr_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, stderr)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(send(&mut pipeline, &delta(second)));
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        capture_outputs(&f, rx)
    }

    fn capture_outputs(
        f: &CaseFixture,
        mut rx: tokio::sync::broadcast::Receiver<crate::kernel::rpc_wire::TranscriptEventView>,
    ) -> (String, String, String) {
        let binding =
            ProcessLogBinding::parse("ws-0123456789ab", f.goal_id.as_str(), f.proc_id.as_str())
                .unwrap_or_else(|e| panic!("{e}"));
        let raw = f
            .ctx
            .process_log
            .as_ref()
            .and_then(|store| store.read_log(&binding, &f.db).ok().flatten())
            .map(|(text, _)| text)
            .unwrap_or_default();
        let board = Blackboard::read_snapshot(&f.db).unwrap_or_else(|e| panic!("{e}"));
        let rows = board
            .list_transcript_page(
                &f.goal_id,
                &TranscriptPageQuery {
                    page: TranscriptPage::After(0),
                    limit: 100,
                    max_bytes: 65536,
                },
            )
            .unwrap_or_else(|e| panic!("{e}"));
        let transcript = rows
            .iter()
            .map(|row| row.payload_json.clone())
            .collect::<Vec<_>>()
            .join("|");
        let mut ws = String::new();
        while let Ok(event) = rx.try_recv() {
            ws.push_str(&serde_json::to_string(&event).unwrap_or_default());
        }
        (raw, transcript, ws)
    }

    #[test]
    fn json_value_delta_ws_broadcast_redacts_escaped_quote_suffix() {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        let mut rx = f.kernel.subscribe_transcript(&f.goal_id);
        let delta = |text: &str| {
            serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text}
            })
            .to_string()
        };
        for text in [r#"{"password":"abc"#, r#"\"R2_SUFFIX"}"#] {
            let line = format!("{}\n", delta(text));
            assert!(matches!(
                consume_stdout_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, &line)
                    .unwrap_or_else(|e| panic!("{e}")),
                LineControl::Continue
            ));
        }
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        let mut ws = String::new();
        while let Ok(event) = rx.try_recv() {
            ws.push_str(&serde_json::to_string(&event).unwrap_or_default());
        }
        assert!(!ws.is_empty(), "empty ws broadcast");
        assert!(!ws.contains("R2_SUFFIX"), "{ws}");
    }

    #[test]
    fn structured_delta_frames_redact_auth_escapes_and_private_usage() {
        for (first, second, stderr, marker) in [
            (
                "Authorization: Bea",
                "rer R1DELTAEND done",
                "notice\n",
                "R1DELTAEND",
            ),
            (
                r#"{"password":"abc"#,
                r#"\"R2_SUFFIX"}"#,
                "notice\n",
                "R2_SUFFIX",
            ),
            (
                r#"{"tok"#,
                r#"en":"abc\"R1DELTAEND"} done"#,
                "warning\n",
                "R1DELTAEND",
            ),
            (
                "Authoriz",
                "ation: Bearer R1DELTAEND done",
                "notice\n",
                "R1DELTAEND",
            ),
            (
                r#"{"tok"#,
                r#"en":"R1DELTAEND"} done"#,
                "notice\n",
                "R1DELTAEND",
            ),
        ] {
            let (raw, transcript, ws) = run_probe(first, second, stderr);
            assert!(!raw.is_empty(), "{first}/{second}: empty mirror");
            assert!(!transcript.is_empty(), "{first}/{second}: empty transcript");
            assert!(!ws.is_empty(), "{first}/{second}: empty broadcast");
            for text in [&raw, &transcript, &ws] {
                assert!(!text.contains(marker), "leaked {marker}: {text}");
                assert!(!text.contains("priv-0007"), "leaked session: {text}");
            }
            assert!(
                !transcript.contains("content_block_delta"),
                "outer protocol leaked as text: {transcript}"
            );
        }
        let (_, transcript, ws) = run_probe(r#"{"password":"abc"#, r#"\"R2_SUFFIX"}"#, "notice\n");
        assert!(!ws.is_empty() && !ws.contains("R2_SUFFIX"), "{ws}");
        assert!(transcript.contains("[REDACTED]"), "{transcript}");
    }

    #[test]
    fn structured_text_control_emits_exact_once_and_nested_stderr_strips_private() {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        let delta = |text: &str| {
            serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text}
            })
            .to_string()
        };
        let send = |pipeline: &mut OutputPipeline, line: &str| {
            matches!(
                consume_stdout_chunk(&f.kernel.inner, &f.ctx, pipeline, &format!("{line}\n"))
                    .unwrap_or_else(|e| panic!("{e}")),
                LineControl::Continue
            )
        };
        for text in ["hello ", "Bea", "ch 中文!"] {
            assert!(send(&mut pipeline, &delta(text)));
        }
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        let board = Blackboard::read_snapshot(&f.db).unwrap_or_else(|e| panic!("{e}"));
        let rows = board
            .list_transcript_page(
                &f.goal_id,
                &TranscriptPageQuery {
                    page: TranscriptPage::After(0),
                    limit: 100,
                    max_bytes: 65536,
                },
            )
            .unwrap_or_else(|e| panic!("{e}"));
        let transcript = rows
            .iter()
            .map(|row| row.payload_json.clone())
            .collect::<Vec<_>>()
            .join("|");
        assert_eq!(transcript.matches("hello Beach 中文!").count(), 1);

        let f2 = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f2.goal_id.clone(), f2.proc_id.clone(), 2, 7),
            process_log_mirror(&f2.ctx),
        );
        let nested = serde_json::json!({"thread_id": "PRIVATE_B", "text": "ok"}).to_string();
        let diag = serde_json::json!({
            "message": [
                {"session_id": "PRIVATE_A", "text": "good"},
                nested
            ]
        })
        .to_string();
        consume_stderr_chunk(
            &f2.kernel.inner,
            &f2.ctx,
            &mut pipeline,
            &format!("{diag}\n"),
        )
        .unwrap_or_else(|e| panic!("{e}"));
        finish_pipeline(&f2.kernel.inner, &f2.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        let board = Blackboard::read_snapshot(&f2.db).unwrap_or_else(|e| panic!("{e}"));
        let rows = board
            .list_transcript_page(
                &f2.goal_id,
                &TranscriptPageQuery {
                    page: TranscriptPage::After(0),
                    limit: 100,
                    max_bytes: 65536,
                },
            )
            .unwrap_or_else(|e| panic!("{e}"));
        let text = rows
            .iter()
            .map(|row| row.payload_json.clone())
            .collect::<Vec<_>>()
            .join("|");
        assert!(text.contains("good") && text.contains("ok"), "{text}");
        assert!(!text.contains("PRIVATE_"), "{text}");
    }

    #[test]
    fn p1r3_tail_no_newline() {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        let frame = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "hello token"}
        });
        consume_stdout_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, &frame.to_string())
            .unwrap_or_else(|e| panic!("{e}"));
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        let board = Blackboard::read_snapshot(&f.db).unwrap_or_else(|e| panic!("{e}"));
        let rows = board
            .list_transcript_page(
                &f.goal_id,
                &TranscriptPageQuery {
                    page: TranscriptPage::After(0),
                    limit: 100,
                    max_bytes: 65536,
                },
            )
            .unwrap_or_else(|e| panic!("{e}"));
        let transcript = rows
            .iter()
            .map(|row| row.payload_json.clone())
            .collect::<Vec<_>>()
            .join("|");
        assert!(
            !transcript.contains("content_block_delta"),
            "protocol frame leaked as text: {transcript}"
        );
        let text = rows
            .iter()
            .filter_map(|row| serde_json::from_str::<serde_json::Value>(&row.payload_json).ok())
            .filter_map(|value| value["text"].as_str().map(str::to_owned))
            .collect::<String>();
        assert_eq!(text, "hello token");
    }

    #[test]
    fn p1r3_mirror_frame() {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        for text in ["Authorization: Bea", "rer MARKER done"] {
            let frame = serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text}
            });
            let line = format!("{}\n", frame);
            assert!(matches!(
                consume_stdout_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, &line)
                    .unwrap_or_else(|e| panic!("{e}")),
                LineControl::Continue
            ));
        }
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        let binding =
            ProcessLogBinding::parse("ws-0123456789ab", f.goal_id.as_str(), f.proc_id.as_str())
                .unwrap_or_else(|e| panic!("{e}"));
        let raw = f
            .ctx
            .process_log
            .as_ref()
            .and_then(|store| store.read_log(&binding, &f.db).ok().flatten())
            .map(|(text, _)| text)
            .unwrap_or_default();
        assert!(!raw.contains("MARKER"), "{raw}");
        assert!(!raw.is_empty(), "empty mirror log");
        for line in raw.lines() {
            assert!(
                serde_json::from_str::<serde_json::Value>(line).is_ok(),
                "mirror line damaged: {line}"
            );
        }
    }

    fn transcript_text(f: &CaseFixture) -> String {
        let board = Blackboard::read_snapshot(&f.db).unwrap_or_else(|e| panic!("{e}"));
        let rows = board
            .list_transcript_page(
                &f.goal_id,
                &TranscriptPageQuery {
                    page: TranscriptPage::After(0),
                    limit: 100,
                    max_bytes: 65536,
                },
            )
            .unwrap_or_else(|e| panic!("{e}"));
        rows.iter()
            .filter_map(|row| serde_json::from_str::<serde_json::Value>(&row.payload_json).ok())
            .filter_map(|value| value["text"].as_str().map(str::to_owned))
            .collect()
    }

    #[test]
    fn p1r4_tail_after_delta() {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        let delta = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "hello token"}
        });
        let _ = consume_stdout_chunk(
            &f.kernel.inner,
            &f.ctx,
            &mut pipeline,
            &format!("{delta}\n"),
        )
        .unwrap_or_else(|e| panic!("{e}"));
        let _ = consume_stdout_chunk(
            &f.kernel.inner,
            &f.ctx,
            &mut pipeline,
            r#"{"type":"result","usage":{"total_tokens":1},"cost_usd":0.01}"#,
        )
        .unwrap_or_else(|e| panic!("{e}"));
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(transcript_text(&f), "hello token");
    }

    #[test]
    fn p1r4_newline_control() {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        let delta = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "hello token"}
        });
        for line in [
            format!("{delta}\n"),
            "{\"type\":\"result\",\"usage\":{\"total_tokens\":1},\"cost_usd\":0.01}\n".to_owned(),
        ] {
            let _ = consume_stdout_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, &line)
                .unwrap_or_else(|e| panic!("{e}"));
        }
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(transcript_text(&f), "hello token");
    }

    #[test]
    fn p1r4_mirror_eof_json() {
        let f = case_fixture();
        let driver = driver_for("claude").unwrap_or_else(|e| panic!("{e}"));
        let mut pipeline = OutputPipeline::from_driver(
            driver,
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, 7),
            process_log_mirror(&f.ctx),
        );
        let frame = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "hello token"}
        });
        let _ = consume_stdout_chunk(&f.kernel.inner, &f.ctx, &mut pipeline, &frame.to_string())
            .unwrap_or_else(|e| panic!("{e}"));
        finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        let binding =
            ProcessLogBinding::parse("ws-0123456789ab", f.goal_id.as_str(), f.proc_id.as_str())
                .unwrap_or_else(|e| panic!("{e}"));
        let raw = f
            .ctx
            .process_log
            .as_ref()
            .and_then(|store| store.read_log(&binding, &f.db).ok().flatten())
            .map(|(text, _)| text)
            .unwrap_or_default();
        let parsed: serde_json::Value =
            serde_json::from_str(&raw).unwrap_or_else(|e| panic!("{e}: {raw}"));
        assert_eq!(parsed["delta"]["text"], "hello token");
    }

    #[test]
    fn stdout_json_and_stderr_interleaving_never_leaks_secrets() {
        for (first, second, stderr) in [
            ("Bearer ", "R1DELTAEND done", "normal diagnostic\n"),
            (
                "Bearer ",
                "R1DELTAEND done",
                "{\"text\":\"normal diagnostic\"}\n",
            ),
            ("Bearer AB1234", "R1DELTAEND done", "normal diagnostic\n"),
            ("Bea", "rer R1DELTAEND done", "normal diagnostic\n"),
        ] {
            let (raw, transcript, ws) = run_case(first, second, stderr);
            assert!(!raw.is_empty(), "{first}/{stderr}: empty raw mirror");
            assert!(!transcript.is_empty(), "{first}/{stderr}: empty transcript");
            assert!(!ws.is_empty(), "{first}/{stderr}: empty ws broadcast");
            for marker in ["R1CHUNKEND", "R1DELTAEND", "priv-0007"] {
                assert!(
                    !raw.contains(marker),
                    "mirror leaked {marker} for {first:?}+{second:?}: {raw}"
                );
                assert!(
                    !transcript.contains(marker),
                    "transcript leaked {marker} for {first:?}+{second:?}: {transcript}"
                );
                assert!(
                    !ws.contains(marker),
                    "ws leaked {marker} for {first:?}+{second:?}: {ws}"
                );
            }
        }
    }
}
