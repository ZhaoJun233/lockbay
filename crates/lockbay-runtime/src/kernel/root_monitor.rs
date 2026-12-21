pub(super) use super::transcript::monitor_emit::emit_stderr_summary;
pub(super) use super::transcript::read_bounded_line;
use super::{
    child_finish::settle_root_panic,
    exec_handle::{enter_idle_for_turn_checked, is_current_exec},
    exit_merge::{
        ExitDisposition, ExitRole, ExitSignals, TerminalFrameOutcome, merge_exit_outcome,
        probe_root_exit, terminal_frame_outcome,
    },
    handoff::perform_handoff,
    input_queue::StartupGate,
    monitor_io::{
        LineControl, OutputContext, OutputPipeline, consume_safe_line, finish_delta,
        flush_process_usage, tick_delta,
    },
    process_log::ProcessLogStore,
    redaction::StderrCapture,
    root_guard::RootConfig,
    service::KernelInner,
};
use lockbay_core::ProcessId;
use std::{
    io::{BufReader, Read},
    panic::AssertUnwindSafe,
    process::{ChildStderr, ChildStdout},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{RecvTimeoutError, sync_channel},
    },
    thread,
    time::Duration,
};

const EXEC_EXIT_WAIT: Duration = Duration::from_secs(3);

pub(super) struct MonitorTarget {
    pub proc_id: ProcessId,
    pub exec_seq: u64,
    pub cancel: Arc<AtomicBool>,
    pub stdout: ChildStdout,
    pub gate: StartupGate,
}

struct MonitorRef<'a> {
    proc_id: &'a ProcessId,
    exec_seq: u64,
    cancel: &'a Arc<AtomicBool>,
    gate: &'a StartupGate,
}

enum MonitorEnd {
    Stop,
    Handoff,
    Eof,
}

fn threshold_handoff(inner: &Arc<KernelInner>, cfg: &RootConfig, target: &MonitorRef<'_>) {
    if target.gate.wait()
        && !target.cancel.load(Ordering::Acquire)
        && is_current_exec(inner, &cfg.goal_id, target.proc_id, target.exec_seq)
    {
        let _ = perform_handoff(inner, &cfg.goal_id, target.proc_id, "context_threshold");
    }
}

fn finish_exit(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    target: &MonitorRef<'_>,
    outcome: TerminalFrameOutcome,
    stderr_present: bool,
) {
    if target.cancel.load(Ordering::Acquire) {
        return;
    }
    let probe = probe_root_exit(inner, cfg, target.proc_id, target.exec_seq, EXEC_EXIT_WAIT);
    if probe.stale {
        return;
    }
    let role = if probe.turn_scoped || outcome != TerminalFrameOutcome::None {
        ExitRole::RootTurnScoped
    } else {
        ExitRole::RootPersistent
    };
    let signals = ExitSignals {
        exited: probe.exited,
        exit_success: probe.exit_success,
        exit_code: probe.exit_code,
        protocol_terminal: outcome != TerminalFrameOutcome::None,
        stderr_present,
        cancelled: target.cancel.load(Ordering::Acquire),
    };
    match merge_exit_outcome(signals, role, outcome) {
        ExitDisposition::IdleForTurn => {
            let _ =
                enter_idle_for_turn_checked(inner, cfg, target.proc_id, target.exec_seq, outcome);
        }
        ExitDisposition::Handoff { reason, .. } => {
            if is_current_exec(inner, &cfg.goal_id, target.proc_id, target.exec_seq) {
                let _ = perform_handoff(inner, &cfg.goal_id, target.proc_id, reason);
            }
        }
        ExitDisposition::Cancelled
        | ExitDisposition::Completed
        | ExitDisposition::Failed { .. } => {}
    }
    if is_current_exec(inner, &cfg.goal_id, target.proc_id, target.exec_seq)
        && let Err(error) = super::session_meta::refresh_confirmed_seq(&cfg.db_path, &cfg.goal_id)
    {
        tracing::error!(%error, "confirmed_seq refresh failed");
    }
}

#[rustfmt::skip]
fn run_root_monitor(
    inner: Arc<KernelInner>,
    cfg: RootConfig,
    target: MonitorTarget,
    capture: Arc<Mutex<StderrCapture>>,
) {
    let MonitorTarget { proc_id, exec_seq, cancel, stdout, gate } = target;
    let ctx = OutputContext {
        db_path: cfg.db_path.clone(),
        goal_id: cfg.goal_id.clone(),
        proc_id: proc_id.clone(),
        repo_root: cfg.repo_root.clone(),
        terminals: cfg.terminals.clone(),
        context_threshold_pct: cfg.context_threshold_pct,
        workspace_id: cfg.workspace_id.clone(),
        process_log: ProcessLogStore::new(&inner.data_dir).ok(),
        root_exec: Some((exec_seq, gate.clone())),
    };
    let monitor = MonitorRef { proc_id: &proc_id, exec_seq, cancel: &cancel, gate: &gate };
    let mut pipeline = OutputPipeline::new(&cfg.preset_id);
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
    let ending = loop {
        match rx.recv_timeout(pipeline.wait_timeout()) {
            Ok(line) => {
                let safe_line = pipeline.push_line(&line);
                if outcome == TerminalFrameOutcome::None { outcome = terminal_frame_outcome(&cfg.preset_id, &safe_line); }
                ctx.push_terminal(&pipeline.terminal_safe(&safe_line));
                match consume_safe_line(&inner, &ctx, &mut pipeline, &line, &safe_line) {
                    LineControl::Stop => break MonitorEnd::Stop,
                    LineControl::Handoff => break MonitorEnd::Handoff,
                    LineControl::Continue => {}
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                if matches!(tick_delta(&inner, &ctx, &mut pipeline), LineControl::Handoff) {
                    break MonitorEnd::Handoff;
                }
            }
            Err(RecvTimeoutError::Disconnected) => break MonitorEnd::Eof,
        }
    };
    match ending {
        MonitorEnd::Stop => { flush_process_usage(&inner, &ctx); return; }
        MonitorEnd::Handoff => { flush_process_usage(&inner, &ctx); threshold_handoff(&inner, &cfg, &monitor); return; }
        MonitorEnd::Eof => {}
    }
    let _ = reader.join();
    if !gate.wait() { return; }
    let (tail, tail_raw) = pipeline.finish_with_raw();
    if outcome == TerminalFrameOutcome::None { outcome = terminal_frame_outcome(&cfg.preset_id, &tail); }
    ctx.push_terminal(&pipeline.terminal_safe(&tail));
    match consume_safe_line(&inner, &ctx, &mut pipeline, &tail_raw, &tail) {
        LineControl::Stop => { flush_process_usage(&inner, &ctx); return; }
        LineControl::Handoff => {
            let _ = finish_delta(&inner, &ctx, &mut pipeline);
            flush_process_usage(&inner, &ctx);
            threshold_handoff(&inner, &cfg, &monitor);
            return;
        }
        LineControl::Continue => {}
    }
    if matches!(finish_delta(&inner, &ctx, &mut pipeline), LineControl::Handoff) {
        flush_process_usage(&inner, &ctx);
        threshold_handoff(&inner, &cfg, &monitor);
        return;
    }
    flush_process_usage(&inner, &ctx);
    let stderr_present = emit_stderr_summary(&inner, &cfg.db_path, &cfg.goal_id, &proc_id, &capture);
    finish_exit(&inner, &cfg, &monitor, outcome, stderr_present);
}

#[rustfmt::skip]
pub(super) fn spawn_io_monitors(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    target: MonitorTarget,
    mut stderr: ChildStderr,
) {
    let capture = Arc::new(Mutex::new(StderrCapture::new()));
    let stderr_capture = Arc::clone(&capture);
    let panic_proc = target.proc_id.clone();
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
    let cfg_clone = cfg.clone();
    let panic_inner = Arc::clone(inner);
    let panic_cfg = cfg.clone();
    thread::spawn(move || {
        let result = std::panic::catch_unwind(AssertUnwindSafe(move || {
            run_root_monitor(inner_ref, cfg_clone, target, capture);
        }));
        if result.is_err()
            && let Err(error) = settle_root_panic(&panic_inner, &panic_cfg, &panic_proc)
        {
            tracing::error!(%error, "root panic settlement failed");
        }
    });
}
