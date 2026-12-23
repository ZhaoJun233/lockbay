pub(super) use super::transcript::monitor_emit::emit_stderr_summary;
use super::{
    budget_tracker::{fail_root_metering, finish_pipeline_guarded, flush_guarded},
    child_finish::settle_root_panic,
    drivers::AgentDriver,
    exec_events::{consume_stderr_chunk, consume_stdout_chunk, finish_pipeline},
    exec_handle::{enter_idle_for_turn_checked, is_current_exec},
    exec_lifecycle::{ExecTarget, finish_exec},
    exec_output::{OutputPipeline, process_log_mirror},
    exit_merge::{
        ExitDisposition, ExitRole, ExitSignals, TerminalFrameOutcome, merge_exit_outcome,
        probe_root_exit,
    },
    handoff::perform_handoff,
    input_queue::StartupGate,
    monitor_io::{LineControl, OutputContext, finish_delta, tick_delta},
    process_log::ProcessLogStore,
    redaction::StderrCapture,
    root_guard::RootConfig,
    service::KernelInner,
    stdio_pump::{PumpItem, StdioPump},
};
use lockbay_core::{EndReason, ExecKey, ProcessId};
use lockbay_store::ProcessExecState;
use std::{
    io::Read,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

const EXEC_EXIT_WAIT: Duration = Duration::from_secs(3);

pub(super) struct MonitorTarget {
    pub proc_id: ProcessId,
    pub generation: u32,
    pub exec_seq: u64,
    pub cancel: Arc<AtomicBool>,
    pub stdout: Box<dyn Read + Send>,
    pub stderr: Box<dyn Read + Send>,
    pub driver: Arc<dyn AgentDriver>,
    pub exec_key: ExecKey,
    pub gate: StartupGate,
}

struct MonitorRef<'a> {
    proc_id: &'a ProcessId,
    generation: u32,
    exec_seq: u64,
    cancel: &'a Arc<AtomicBool>,
    gate: &'a StartupGate,
}

enum MonitorEnd {
    Stop,
    Handoff,
    MeteringFailed,
    Eof,
}

fn threshold_handoff(inner: &Arc<KernelInner>, cfg: &RootConfig, target: &MonitorRef<'_>) {
    if target.gate.wait()
        && !target.cancel.load(Ordering::Acquire)
        && is_current_exec(
            inner,
            &cfg.goal_id,
            target.proc_id,
            target.generation,
            target.exec_seq,
        )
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
    if probe.exited {
        let record = ExecTarget {
            workspace_id: cfg.workspace_id.clone(),
            db_path: cfg.db_path.clone(),
            process_id: target.proc_id.clone(),
            generation: target.generation,
            exec_seq: target.exec_seq,
        };
        if let Err(error) = finish_exec(inner, &record, ProcessExecState::Exited) {
            tracing::error!(%error, "root exec record finish failed");
        }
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
            if is_current_exec(
                inner,
                &cfg.goal_id,
                target.proc_id,
                target.generation,
                target.exec_seq,
            ) {
                let _ = perform_handoff(inner, &cfg.goal_id, target.proc_id, reason);
            }
        }
        ExitDisposition::Cancelled
        | ExitDisposition::Completed
        | ExitDisposition::Failed { .. } => {}
    }
    if is_current_exec(
        inner,
        &cfg.goal_id,
        target.proc_id,
        target.generation,
        target.exec_seq,
    ) && let Err(error) = super::session_meta::refresh_confirmed_seq(&cfg.db_path, &cfg.goal_id)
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
    let MonitorTarget { proc_id, generation, exec_seq, cancel, stdout, stderr, driver, exec_key, gate } = target;
    let process_log = match ProcessLogStore::new(&inner.data_dir) {
        Ok(store) => Some(store),
        Err(error) => { tracing::debug!(%error, "process log store unavailable"); None }
    };
    let ctx = OutputContext {
        db_path: cfg.db_path.clone(), goal_id: cfg.goal_id.clone(), proc_id: proc_id.clone(),
        repo_root: cfg.repo_root.clone(), terminals: cfg.terminals.clone(),
        context_threshold_pct: cfg.context_threshold_pct, workspace_id: cfg.workspace_id.clone(),
        process_log, root_exec: Some((generation, exec_seq, gate.clone())),
    };
    let monitor = MonitorRef { proc_id: &proc_id, generation, exec_seq, cancel: &cancel, gate: &gate };
    let mut pipeline = OutputPipeline::from_driver(driver, exec_key, process_log_mirror(&ctx));
    let pump = StdioPump::start(stdout, stderr);
    let ending = loop {
        match pump.next(pipeline.wait_timeout()) {
            PumpItem::Stdout(line) => match consume_stdout_chunk(&inner, &ctx, &mut pipeline, &line) {
                Ok(LineControl::Continue) => {}
                Ok(LineControl::Stop) => break MonitorEnd::Stop,
                Ok(LineControl::Handoff) => break MonitorEnd::Handoff,
                Err(error) => { tracing::error!(%error, "root stdout stream failed"); break MonitorEnd::MeteringFailed; }
            },
            PumpItem::Stderr(chunk) => {
                capture.lock().unwrap_or_else(|e| e.into_inner()).push(&chunk);
                if let Err(error) = consume_stderr_chunk(&inner, &ctx, &mut pipeline, &chunk) {
                    tracing::error!(%error, "root stderr stream failed"); break MonitorEnd::MeteringFailed;
                }
            }
            PumpItem::Timeout => {
                if matches!(tick_delta(&inner, &ctx, &mut pipeline), LineControl::Handoff) { break MonitorEnd::Handoff; }
            }
            PumpItem::Eof => break MonitorEnd::Eof,
        }
    };
    let handoff = matches!(ending, MonitorEnd::Handoff);
    match ending {
        MonitorEnd::Stop | MonitorEnd::Handoff => {
            drop(pump);
            if finish_pipeline_guarded(&inner, &cfg, &ctx, &mut pipeline, EndReason::Terminated) && handoff {
                threshold_handoff(&inner, &cfg, &monitor);
            }
            return;
        }
        MonitorEnd::MeteringFailed => {
            drop(pump);
            if let Err(error) = finish_pipeline(&inner, &ctx, &mut pipeline, EndReason::Terminated) { tracing::error!(%error, "root pipeline finish failed"); }
            fail_root_metering(&inner, &cfg, &proc_id);
            return;
        }
        MonitorEnd::Eof => pump.finish(),
    }
    if !gate.wait() { return; }
    let reason = if cancel.load(Ordering::Acquire) { EndReason::Cancelled } else { EndReason::Eof };
    match finish_pipeline(&inner, &ctx, &mut pipeline, reason) {
        Ok(LineControl::Continue) => {}
        Ok(LineControl::Stop) => { flush_guarded(&inner, &cfg, &ctx); return; }
        Ok(LineControl::Handoff) => {
            let _ = finish_delta(&inner, &ctx, &mut pipeline);
            if flush_guarded(&inner, &cfg, &ctx) { threshold_handoff(&inner, &cfg, &monitor); }
            return;
        }
        Err(error) => { tracing::error!(%error, "root pipeline finish failed"); fail_root_metering(&inner, &cfg, &proc_id); return; }
    }
    if matches!(finish_delta(&inner, &ctx, &mut pipeline), LineControl::Handoff) {
        if flush_guarded(&inner, &cfg, &ctx) { threshold_handoff(&inner, &cfg, &monitor); }
        return;
    }
    if !flush_guarded(&inner, &cfg, &ctx) { return; }
    let outcome = pipeline.protocol_terminal;
    let stderr_present = emit_stderr_summary(&inner, &cfg.db_path, &cfg.goal_id, &proc_id, &capture);
    finish_exit(&inner, &cfg, &monitor, outcome, stderr_present);
}

#[rustfmt::skip]
pub(super) fn spawn_io_monitors(inner: &Arc<KernelInner>, cfg: &RootConfig, target: MonitorTarget) {
    let capture = Arc::new(Mutex::new(StderrCapture::new()));
    let inner_ref = Arc::clone(inner);
    let cfg_clone = cfg.clone();
    let panic_inner = Arc::clone(inner);
    let panic_cfg = cfg.clone();
    let panic_proc = target.proc_id.clone();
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
