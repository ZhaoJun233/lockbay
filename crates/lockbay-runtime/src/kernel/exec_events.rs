use super::{
    budget_tracker::{
        UsageSession, UsageStatus, goal_limit_reached, is_crash_handoff_retry, mark_usage_failure,
    },
    exec_output::OutputPipeline,
    exit_merge::TerminalFrameOutcome,
    monitor_io::{LineControl, OutputContext, display_item},
    service::KernelInner,
    transcript::{FlushReason, ParsedItem, monitor_emit},
};
use crate::artifacts::Result;
use lockbay_core::driver::DriverUsage;
use lockbay_core::{DriverEvent, EndReason, TranscriptKind, UsageSettlement};
use serde_json::json;
use std::sync::Arc;
// 收口统一走 finish_pipeline；保留 OutputPipeline::finish 的引用避免收尾入口被误删。
#[allow(dead_code)]
const _FINISH_REF: fn(&mut OutputPipeline, EndReason) -> Result<Vec<DriverEvent>> =
    OutputPipeline::finish;
fn emit_item(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    item: ParsedItem,
) -> LineControl {
    let mut hit_threshold = false;
    monitor_emit::emit_items(inner, ctx, pipeline, vec![item], &mut hit_threshold);
    if hit_threshold {
        LineControl::Handoff
    } else {
        LineControl::Continue
    }
}

fn flush_pending(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
) -> LineControl {
    for item in pipeline.take_pending_deltas() {
        if matches!(emit_item(inner, ctx, pipeline, item), LineControl::Handoff) {
            return LineControl::Handoff;
        }
    }
    LineControl::Continue
}

#[allow(dead_code)]
pub(super) fn consume_usage_settlement(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    settlement: &UsageSettlement,
) -> LineControl {
    consume_driver_usage(inner, ctx, pipeline, &DriverUsage::from(settlement.clone()))
}

fn consume_driver_usage(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    usage: &DriverUsage,
) -> LineControl {
    let mut session = UsageSession::new(&ctx.db_path, &ctx.goal_id, &ctx.proc_id);
    let status = match session.ingest_driver_usage(usage) {
        Ok(status) => status,
        Err(error) => {
            tracing::error!(%error, "usage ingest failed; stopping process");
            mark_usage_failure(&ctx.db_path, &ctx.proc_id);
            return LineControl::Stop;
        }
    };
    if status != UsageStatus::NoUsage {
        pipeline.mark_usage();
    }
    if matches!(status, UsageStatus::NoUsage | UsageStatus::Duplicate) {
        return LineControl::Continue;
    }
    let exhausted = match goal_limit_reached(&ctx.db_path, &ctx.goal_id, &ctx.proc_id) {
        Ok(exhausted) => exhausted,
        Err(error) => {
            tracing::error!(%error, "usage read failed; stopping process");
            mark_usage_failure(&ctx.db_path, &ctx.proc_id);
            return LineControl::Stop;
        }
    };
    if !exhausted {
        return LineControl::Continue;
    }
    let _ = monitor_emit::flush_delta(inner, ctx, pipeline, FlushReason::AbnormalExit);
    if let Err(error) = super::budget_tree::cascade_kill_goal(
        inner,
        &ctx.repo_root,
        &ctx.goal_id,
        "Goal usage budget exhausted",
    ) {
        tracing::error!(%error, "budget cascade failed");
    }
    LineControl::Stop
}
/// 严格消费 DriverEvent：私有会话按 Root 代次落盘，展示事件入 transcript，终帧归并。
pub(super) fn consume_driver_events(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    events: Vec<DriverEvent>,
    finish_phase: bool,
) -> LineControl {
    for event in events {
        let needs_flush = matches!(
            event,
            DriverEvent::SafeDisplay { .. }
                | DriverEvent::Notice { .. }
                | DriverEvent::Completed { .. }
                | DriverEvent::Failed { .. }
        );
        if needs_flush && matches!(flush_pending(inner, ctx, pipeline), LineControl::Handoff) {
            return LineControl::Handoff;
        }
        let item = match event {
            DriverEvent::SessionCaptured { session_id } => {
                if ctx.is_current_root(inner) {
                    super::session_meta::capture_provider_session_id(
                        &ctx.db_path,
                        &ctx.goal_id,
                        &session_id,
                    );
                }
                None
            }
            DriverEvent::Usage(usage) => {
                match consume_driver_usage(inner, ctx, pipeline, &usage) {
                    LineControl::Continue => {}
                    control => return control,
                }
                None
            }
            DriverEvent::TextDelta { kind, text } => {
                pipeline.push_text_delta(kind, &text);
                ctx.push_terminal(&text);
                None
            }
            DriverEvent::SafeDisplay { kind, text } => {
                ctx.push_terminal(&text);
                Some(display_item(kind, &text))
            }
            DriverEvent::Notice { message, .. } => {
                if message.is_empty() {
                    None
                } else {
                    let payload = json!({
                        "event": "process_notice",
                        "message": message,
                    })
                    .to_string();
                    ctx.push_terminal(&message);
                    Some(ParsedItem {
                        kind: TranscriptKind::Status,
                        payload_json: payload,
                        context_pct: None,
                    })
                }
            }
            DriverEvent::Completed { .. } => {
                if finish_phase {
                    tracing::debug!("driver finish completed terminal observed");
                } else {
                    pipeline.protocol_terminal = TerminalFrameOutcome::Success;
                }
                None
            }
            DriverEvent::Failed { .. } => {
                if finish_phase {
                    tracing::debug!("driver finish failed terminal observed");
                } else {
                    pipeline.protocol_terminal = TerminalFrameOutcome::Failed;
                }
                None
            }
        };
        if let Some(item) = item
            && matches!(emit_item(inner, ctx, pipeline, item), LineControl::Handoff)
        {
            return LineControl::Handoff;
        }
    }
    LineControl::Continue
}

/// 处理一行原始 stdout：喂入 OutputPipeline 并消费 DriverEvent（私有计量走 UsageSession）。
pub(super) fn consume_stdout_chunk(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    chunk: &str,
) -> Result<LineControl> {
    let events = pipeline.feed_stdout(chunk)?;
    Ok(consume_driver_events(inner, ctx, pipeline, events, false))
}

pub(super) fn consume_stderr_chunk(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    chunk: &str,
) -> Result<LineControl> {
    let events = pipeline.feed_stderr(chunk)?;
    Ok(consume_driver_events(inner, ctx, pipeline, events, false))
}

/// EOF/退出时冲刷尾行并调用底层 `finish` 恰好一次。
pub(super) fn finish_pipeline(
    inner: &Arc<KernelInner>,
    ctx: &OutputContext,
    pipeline: &mut OutputPipeline,
    reason: EndReason,
) -> Result<LineControl> {
    let (tail, terminal) = pipeline.finish_phases(reason)?;
    let control = consume_driver_events(inner, ctx, pipeline, tail, false);
    if !matches!(control, LineControl::Continue) {
        return Ok(control);
    }
    let control = consume_driver_events(inner, ctx, pipeline, terminal, true);
    if !matches!(control, LineControl::Continue) {
        return Ok(control);
    }
    if !pipeline.saw_usage() {
        let retry = match ctx.root_exec.as_ref() {
            Some((generation, exec_seq, _)) => is_crash_handoff_retry(
                &ctx.db_path,
                &ctx.goal_id,
                &ctx.proc_id,
                *exec_seq,
                *generation,
            )
            .map_err(crate::tasks::map_board_err)?,
            None => false,
        };
        if !retry {
            let request_id = pipeline.missing_turn_request_id();
            let mut session = UsageSession::new(&ctx.db_path, &ctx.goal_id, &ctx.proc_id);
            session
                .finalize_missing_turn(&request_id)
                .map_err(crate::tasks::map_board_err)?;
        }
    }
    Ok(flush_pending(inner, ctx, pipeline))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        exec_handle::{LiveRoot, RootState},
        input_queue::StartupGate,
        paths::PathScope,
        policy_gate::{PolicyContext, PolicyGate},
        root_guard::RootConfig,
        runner::in_memory::MockDriver,
        service::AgentOsKernel,
    };
    use lockbay_core::{
        CapMask, ContextMode, DriverEvent, EndReason, ExecKey, GoalId, IsolationMode,
        PermissionMode, ProcessId, ProcessKind, TranscriptKind,
    };
    use lockbay_store::{
        Blackboard, NewGoal, NewProcess,
        transcript_page::{TranscriptPage, TranscriptPageQuery},
        usage::Limits,
    };
    use std::{
        path::Path,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };
    use tempfile::tempdir;

    fn key(generation: u32, exec_seq: u64) -> ExecKey {
        let goal: GoalId = "goal-1".parse().unwrap_or_else(|e| panic!("{e}"));
        let process: ProcessId = "proc_1".parse().unwrap_or_else(|e| panic!("{e}"));
        ExecKey::new(goal, process, generation, exec_seq)
    }

    #[test]
    fn mock_driver_pipeline_redacts_cross_chunk_and_finishes_once() {
        let driver = Arc::new(MockDriver::new());
        let finish_calls = Arc::clone(&driver.finish_calls);
        let push_calls = Arc::clone(&driver.push_calls);
        let mut pipeline = OutputPipeline::from_driver(driver, key(1, 1), None);
        assert!(
            pipeline
                .feed_stdout("Bearer ")
                .unwrap_or_else(|e| panic!("{e}"))
                .is_empty()
        );
        let second = pipeline
            .feed_stdout("SECRET tail\n")
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(matches!(
            second.as_slice(),
            [DriverEvent::SafeDisplay { kind: TranscriptKind::Text, text }]
                if text == "Bearer [REDACTED] tail"
        ));
        assert!(!format!("{second:?}").contains("SECRET"));
        let eof = pipeline
            .finish(EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(matches!(eof.as_slice(), [DriverEvent::Failed { .. }]));
        assert!(
            pipeline
                .finish(EndReason::ProcessExited { exit_code: Some(0) })
                .unwrap_or_else(|e| panic!("{e}"))
                .is_empty()
        );
        assert_eq!(finish_calls.load(Ordering::SeqCst), 1);
        let pushed = push_calls.load(Ordering::SeqCst);
        assert!(
            pipeline
                .feed_stdout("late line\n")
                .unwrap_or_else(|e| panic!("{e}"))
                .is_empty()
        );
        assert_eq!(push_calls.load(Ordering::SeqCst), pushed);
    }

    #[test]
    fn eof_finish_events_never_mark_protocol_success() {
        let f = session_fixture();
        let driver = Arc::new(MockDriver::new());
        let finish_calls = Arc::clone(&driver.finish_calls);
        let mut pipeline = OutputPipeline::from_driver(driver, key(2, 7), None);
        let control = finish_pipeline(&f.kernel.inner, &f.ctx, &mut pipeline, EndReason::Eof)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(matches!(control, LineControl::Continue));
        assert_eq!(pipeline.protocol_terminal, TerminalFrameOutcome::None);
        assert_eq!(finish_calls.load(Ordering::SeqCst), 1);
    }

    struct SessionFixture {
        _temp: tempfile::TempDir,
        kernel: AgentOsKernel,
        db: std::path::PathBuf,
        goal_id: GoalId,
        proc_id: ProcessId,
        ctx: OutputContext,
    }

    fn root_config(repo: &Path, goal_id: &GoalId) -> RootConfig {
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
            db_path: repo.join(".harness/blackboard.db"),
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

    fn session_fixture() -> SessionFixture {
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
            clock: super::super::child_proc::ExecClock::start_running(),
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
        let ctx = OutputContext {
            db_path: db.clone(),
            goal_id: goal_id.clone(),
            proc_id: proc_id.clone(),
            repo_root: repo.to_path_buf(),
            terminals: Default::default(),
            context_threshold_pct: 80,
            workspace_id: "ws-0123456789ab".into(),
            process_log: None,
            root_exec: Some((2, 7, gate)),
        };
        SessionFixture {
            _temp: temp,
            kernel,
            db,
            goal_id,
            proc_id,
            ctx,
        }
    }

    #[test]
    fn session_capture_persists_only_for_current_root_exec_generation() {
        let mut f = session_fixture();
        let mut pipeline =
            OutputPipeline::from_driver(Arc::new(MockDriver::new()), key(2, 7), None);
        let events = vec![DriverEvent::SessionCaptured {
            session_id: "sess-abc".into(),
        }];
        let control = consume_driver_events(&f.kernel.inner, &f.ctx, &mut pipeline, events, false);
        assert!(matches!(control, LineControl::Continue));
        let board = Blackboard::read_snapshot(&f.db).unwrap_or_else(|e| panic!("{e}"));
        let meta = board
            .get_agent_session_meta(&f.goal_id)
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("meta missing"));
        assert_eq!(meta.provider_session_id.as_deref(), Some("sess-abc"));
        let rows = board
            .list_transcript_page(
                &f.goal_id,
                &TranscriptPageQuery {
                    page: TranscriptPage::After(0),
                    limit: 10,
                    max_bytes: 4096,
                },
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(
            rows.is_empty(),
            "session capture must never enter transcript"
        );

        let gate = StartupGate::new();
        gate.commit();
        let mismatches = [None, Some((1, 7, gate.clone())), Some((2, 8, gate.clone()))];
        for root_exec in mismatches {
            f.ctx.root_exec = root_exec;
            let events = vec![DriverEvent::SessionCaptured {
                session_id: "sess-wrong".into(),
            }];
            let control =
                consume_driver_events(&f.kernel.inner, &f.ctx, &mut pipeline, events, false);
            assert!(matches!(control, LineControl::Continue));
        }
        let board = Blackboard::read_snapshot(&f.db).unwrap_or_else(|e| panic!("{e}"));
        let meta = board
            .get_agent_session_meta(&f.goal_id)
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("meta missing"));
        assert_eq!(meta.provider_session_id.as_deref(), Some("sess-abc"));
        assert!(f.proc_id.as_str().starts_with("proc-"));
    }
}
