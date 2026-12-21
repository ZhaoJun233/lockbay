use super::{
    child_finish::{reap_exited_child, settle_child_panic},
    exec_handle::RootExec,
    exit_merge::{TerminalFrameOutcome, defer_for_open_ask, terminal_frame_outcome},
    input_queue::{InputQueue, StartupGate},
    model::build_root_env,
    monitor_io::{
        LineControl, OutputContext, OutputPipeline, consume_safe_line, finish_delta,
        flush_process_usage, tick_delta,
    },
    process_log::ProcessLogStore,
    provider,
    redaction::StderrCapture,
    root_guard::RootConfig,
    root_monitor::{MonitorTarget, emit_stderr_summary, read_bounded_line, spawn_io_monitors},
    service::KernelInner,
    token::NewTokenClaims,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    git_exec::tree,
    manual::Terminals,
};
use lockbay_core::{CapMask, GoalId, ProcessId, ProcessKind};
use std::{
    io::{BufReader, Read},
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    process::{ChildStderr, ChildStdout, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{RecvTimeoutError, sync_channel},
    },
    thread,
};

#[rustfmt::skip]
pub(super) struct ChildMeta {
    pub workspace_id: String, pub goal_id: GoalId, pub proc_id: ProcessId, pub kind: ProcessKind,
    pub preset_id: String, pub repo_root: PathBuf, pub db_path: PathBuf, pub terminals: Terminals,
    pub cancel: Arc<AtomicBool>, pub gate: StartupGate,
}

pub(super) struct ChildMonitorSpec {
    pub meta: ChildMeta,
    pub stdout: ChildStdout,
    pub stderr: ChildStderr,
}

pub(super) struct ExecBlueprint<'a> {
    pub inner: &'a Arc<KernelInner>,
    pub cfg: &'a RootConfig,
    pub proc_id: &'a ProcessId,
    pub cwd: &'a Path,
    pub exec_seq: u64,
    pub initial: &'a str,
}

pub(super) struct StartedExec {
    pub exec: RootExec,
    pub stdin: InputQueue,
    pub cancel: Arc<AtomicBool>,
    pub gate: StartupGate,
}

/// 先启动并发 stdout/stderr 排水线程，再限时写入首条输入；失败时终止进程树并吊销新令牌。
#[rustfmt::skip]
pub(super) fn spawn_exec_child(bp: &ExecBlueprint<'_>) -> Result<StartedExec> {
    let inner = bp.inner;
    let cfg = bp.cfg;
    let resume_session = super::session_meta::provider_session_for(&cfg.db_path, &cfg.goal_id).map_err(crate::tasks::map_board_err)?;
    let spec = provider::LaunchRequest {
        repo_root: &cfg.repo_root,
        preset_id: &cfg.preset_id,
        model_name: cfg.model_name.as_deref(),
        reasoning_effort: cfg.reasoning_effort.as_deref(),
        custom_cmd: cfg.custom_cmd.as_deref(),
        permission: cfg.permission_mode,
    }
    .resolve_with_resume(resume_session.as_deref())?;
    let token = inner
        .tokens
        .issue(NewTokenClaims {
            workspace_id: cfg.workspace_id.clone(),
            goal_id: cfg.goal_id.clone(),
            process_id: bp.proc_id.clone(),
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            depth: 0,
        })
        .map_err(|err| E::Invalid(err.to_string()))?;
    let env = build_root_env(&token, inner.api_port, cfg, bp.proc_id);
    let mut cmd = Command::new(&spec.program);
    spec.apply_to(&mut cmd);
    cmd.current_dir(bp.cwd)
        .env_clear()
        .envs(env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    tree::prepare(&mut cmd);
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => { inner.tokens.revoke_process(bp.proc_id); return Err(E::Io(err)); }
    };
    let mut guard = tree::attach(&child);
    let (Some(stdin), Some(stdout), Some(stderr)) = (child.stdin.take(), child.stdout.take(), child.stderr.take()) else {
        inner.tokens.revoke_process(bp.proc_id);
        tree::kill(&mut child, &mut guard);
        return Err(E::Io(std::io::Error::other("missing root stdio pipes")));
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let queue = InputQueue::start(stdin);
    let gate = StartupGate::new();
    spawn_io_monitors(
        inner,
        cfg,
        MonitorTarget {
            proc_id: bp.proc_id.clone(),
            exec_seq: bp.exec_seq,
            cancel: Arc::clone(&cancel),
            stdout,
            gate: gate.clone(),
        },
        stderr,
    );
    if let Err(err) = queue.send_line(bp.initial) {
        gate.abort();
        cancel.store(true, Ordering::Release);
        queue.close();
        tree::kill(&mut child, &mut guard);
        inner.tokens.revoke_process(bp.proc_id);
        return Err(err);
    }
    Ok(StartedExec {
        exec: RootExec { exec_seq: bp.exec_seq, child, guard, cancel: Arc::clone(&cancel) },
        stdin: queue,
        cancel,
        gate,
    })
}
#[rustfmt::skip]
fn run_child_monitor(
    inner: &Arc<KernelInner>,
    meta: ChildMeta,
    stdout: ChildStdout,
    capture: Arc<Mutex<StderrCapture>>,
) -> bool {
    let ctx = OutputContext {
        db_path: meta.db_path.clone(),
        goal_id: meta.goal_id.clone(),
        proc_id: meta.proc_id.clone(),
        repo_root: meta.repo_root.clone(),
        terminals: meta.terminals.clone(),
        context_threshold_pct: 101,
        workspace_id: meta.workspace_id.clone(),
        process_log: ProcessLogStore::new(&inner.data_dir).ok(),
        root_exec: None,
    };
    let mut pipeline = OutputPipeline::new(&meta.preset_id);
    let mut outcome = TerminalFrameOutcome::None;
    let (tx, rx) = sync_channel::<String>(64);
    let reader = thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            match read_bounded_line(&mut reader, &mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => if tx.send(std::mem::take(&mut line)).is_err() { break; },
            }
        }
    });
    loop {
        match rx.recv_timeout(pipeline.wait_timeout()) {
            Ok(line) => {
                let safe_line = pipeline.push_line(&line);
                if outcome == TerminalFrameOutcome::None { outcome = terminal_frame_outcome(&meta.preset_id, &safe_line); }
                ctx.push_terminal(&pipeline.terminal_safe(&safe_line));
                if matches!(consume_safe_line(inner, &ctx, &mut pipeline, &line, &safe_line), LineControl::Stop) {
                    flush_process_usage(inner, &ctx);
                    return true;
                }
            }
            Err(RecvTimeoutError::Timeout) => { let _ = tick_delta(inner, &ctx, &mut pipeline); }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    let _ = reader.join();
    if !meta.gate.wait() {
        return true;
    }
    let (tail, tail_raw) = pipeline.finish_with_raw();
    if outcome == TerminalFrameOutcome::None { outcome = terminal_frame_outcome(&meta.preset_id, &tail); }
    ctx.push_terminal(&pipeline.terminal_safe(&tail));
    let _ = consume_safe_line(inner, &ctx, &mut pipeline, &tail_raw, &tail);
    let _ = finish_delta(inner, &ctx, &mut pipeline);
    flush_process_usage(inner, &ctx);
    let stderr_present = emit_stderr_summary(inner, &meta.db_path, &meta.goal_id, &meta.proc_id, &capture);
    if meta.cancel.load(Ordering::Acquire) {
        return true;
    }
    if !defer_for_open_ask(&meta) {
        return meta.cancel.load(Ordering::Acquire);
    }
    if meta.cancel.load(Ordering::Acquire) {
        return true;
    }
    if let Err(error) = reap_exited_child(inner, &meta, outcome, stderr_present) { tracing::error!(%error, "child reap failed"); }
    true
}

#[rustfmt::skip]
pub(super) fn spawn_child_monitors(inner: &Arc<KernelInner>, spec: ChildMonitorSpec) {
    let ChildMonitorSpec { meta, stdout, mut stderr } = spec;
    let capture = Arc::new(Mutex::new(StderrCapture::new()));
    let stderr_capture = Arc::clone(&capture);
    thread::spawn(move || {
        let mut buf = [0u8; 4096];
        loop {
            match stderr.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let text = String::from_utf8_lossy(&buf[..n]);
                    stderr_capture.lock().unwrap_or_else(|e| e.into_inner()).push(&text);
                }
            }
        }
    });
    let inner_ref = Arc::clone(inner);
    let panic_inner = Arc::clone(inner);
    let ended_hub = meta.terminals.clone();
    let ended_proc = meta.proc_id.clone();
    let panic_meta = ChildMeta {
        workspace_id: meta.workspace_id.clone(), goal_id: meta.goal_id.clone(), proc_id: meta.proc_id.clone(),
        kind: meta.kind, preset_id: meta.preset_id.clone(), repo_root: meta.repo_root.clone(),
        db_path: meta.db_path.clone(), terminals: meta.terminals.clone(),
        cancel: Arc::clone(&meta.cancel), gate: meta.gate.clone(),
    };
    thread::spawn(move || {
        let result = std::panic::catch_unwind(AssertUnwindSafe(move || {
            run_child_monitor(&inner_ref, meta, stdout, capture)
        }));
        let ended = match result {
            Ok(ended) => ended,
            Err(_) => { if let Err(error) = settle_child_panic(&panic_inner, &panic_meta) { tracing::error!(%error, "child panic settlement failed"); } true }
        };
        if ended { ended_hub.mark_process_channel_ended(ended_proc.as_safe_id()); }
    });
}
