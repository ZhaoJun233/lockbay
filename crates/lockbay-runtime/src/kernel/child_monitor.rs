use super::{
    budget_tracker::{fail_child_metering, finish_child_pipeline, flush_child_guarded},
    child_finish::{reap_exited_child, settle_child_panic},
    drivers::AgentDriver,
    exec_events::{consume_stderr_chunk, consume_stdout_chunk, finish_pipeline},
    exec_output::{OutputPipeline, process_log_mirror},
    exit_merge::defer_for_open_ask,
    input_queue::StartupGate,
    monitor_io::{LineControl, OutputContext, finish_delta, tick_delta},
    process_log::ProcessLogStore,
    redaction::StderrCapture,
    service::KernelInner,
    stdio_pump::{PumpItem, StdioPump},
};
use crate::manual::Terminals;
use lockbay_core::{EndReason, ExecKey, GoalId, ProcessId, ProcessKind};
use std::{
    io::Read,
    panic::AssertUnwindSafe,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};

mod root_launch;

pub(super) use super::root_monitor::{MonitorTarget, emit_stderr_summary, spawn_io_monitors};
pub(super) use root_launch::{ExecBlueprint, StartedExec, spawn_exec_child};

pub(super) struct ChildMeta {
    pub workspace_id: String,
    pub goal_id: GoalId,
    pub proc_id: ProcessId,
    pub kind: ProcessKind,
    pub repo_root: PathBuf,
    pub db_path: PathBuf,
    pub terminals: Terminals,
    pub cancel: Arc<AtomicBool>,
    pub gate: StartupGate,
}

pub(super) struct ChildMonitorSpec {
    pub meta: ChildMeta,
    pub driver: Arc<dyn AgentDriver>,
    pub exec_key: ExecKey,
    pub stdout: Box<dyn Read + Send>,
    pub stderr: Box<dyn Read + Send>,
}

fn run_child_monitor(
    inner: &Arc<KernelInner>,
    spec: ChildMonitorSpec,
    capture: Arc<Mutex<StderrCapture>>,
) -> bool {
    let ChildMonitorSpec {
        meta,
        driver,
        exec_key,
        stdout,
        stderr,
    } = spec;
    let process_log = match ProcessLogStore::new(&inner.data_dir) {
        Ok(store) => Some(store),
        Err(error) => {
            tracing::debug!(%error, "process log store unavailable");
            None
        }
    };
    let ctx = OutputContext {
        db_path: meta.db_path.clone(),
        goal_id: meta.goal_id.clone(),
        proc_id: meta.proc_id.clone(),
        repo_root: meta.repo_root.clone(),
        terminals: meta.terminals.clone(),
        context_threshold_pct: 101,
        workspace_id: meta.workspace_id.clone(),
        process_log,
        root_exec: None,
    };
    let mut pipeline = OutputPipeline::from_driver(driver, exec_key, process_log_mirror(&ctx));
    let pump = StdioPump::start(stdout, stderr);
    let mut metering_failed = false;
    let ending = loop {
        match pump.next(pipeline.wait_timeout()) {
            PumpItem::Stdout(line) => match consume_stdout_chunk(inner, &ctx, &mut pipeline, &line)
            {
                Ok(LineControl::Continue) => {}
                Ok(_) => break None,
                Err(error) => {
                    tracing::error!(%error, "child stdout stream failed");
                    metering_failed = true;
                    break None;
                }
            },
            PumpItem::Stderr(chunk) => {
                capture
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(&chunk);
                if let Err(error) = consume_stderr_chunk(inner, &ctx, &mut pipeline, &chunk) {
                    tracing::error!(%error, "child stderr stream failed");
                    metering_failed = true;
                    break None;
                }
            }
            PumpItem::Timeout => {
                let _ = tick_delta(inner, &ctx, &mut pipeline);
            }
            PumpItem::Eof => break Some(()),
        }
    };
    if ending.is_none() {
        drop(pump);
        if metering_failed {
            if let Err(error) = finish_pipeline(inner, &ctx, &mut pipeline, EndReason::Terminated) {
                tracing::error!(%error, "child pipeline finish failed");
            }
            fail_child_metering(inner, &meta);
        } else {
            finish_child_pipeline(inner, &meta, &ctx, &mut pipeline, EndReason::Terminated);
        }
        return true;
    }
    pump.finish();
    if !meta.gate.wait() {
        return true;
    }
    let reason = if meta.cancel.load(Ordering::Acquire) {
        EndReason::Cancelled
    } else {
        EndReason::Eof
    };
    match finish_pipeline(inner, &ctx, &mut pipeline, reason) {
        Ok(LineControl::Continue) => {}
        Ok(_) => {
            flush_child_guarded(inner, &meta, &ctx);
            return true;
        }
        Err(error) => {
            tracing::error!(%error, "child pipeline finish failed");
            metering_failed = true;
        }
    }
    if metering_failed {
        fail_child_metering(inner, &meta);
        return true;
    }
    let _ = finish_delta(inner, &ctx, &mut pipeline);
    if !flush_child_guarded(inner, &meta, &ctx) {
        return true;
    }
    let stderr_present =
        emit_stderr_summary(inner, &meta.db_path, &meta.goal_id, &meta.proc_id, &capture);
    if meta.cancel.load(Ordering::Acquire) {
        return true;
    }
    if !defer_for_open_ask(&meta) {
        return meta.cancel.load(Ordering::Acquire);
    }
    if meta.cancel.load(Ordering::Acquire) {
        return true;
    }
    let outcome = pipeline.protocol_terminal;
    if let Err(error) = reap_exited_child(inner, &meta, outcome, stderr_present) {
        tracing::error!(%error, "child reap failed");
        fail_child_metering(inner, &meta);
    }
    true
}

pub(super) fn spawn_child_monitors(inner: &Arc<KernelInner>, spec: ChildMonitorSpec) {
    let capture = Arc::new(Mutex::new(StderrCapture::new()));
    let capture_worker = Arc::clone(&capture);
    let inner_ref = Arc::clone(inner);
    let panic_inner = Arc::clone(inner);
    let ended_hub = spec.meta.terminals.clone();
    let ended_proc = spec.meta.proc_id.clone();
    let panic_meta = ChildMeta {
        workspace_id: spec.meta.workspace_id.clone(),
        goal_id: spec.meta.goal_id.clone(),
        proc_id: spec.meta.proc_id.clone(),
        kind: spec.meta.kind,
        repo_root: spec.meta.repo_root.clone(),
        db_path: spec.meta.db_path.clone(),
        terminals: spec.meta.terminals.clone(),
        cancel: Arc::clone(&spec.meta.cancel),
        gate: spec.meta.gate.clone(),
    };
    thread::spawn(move || {
        let result = std::panic::catch_unwind(AssertUnwindSafe(move || {
            run_child_monitor(&inner_ref, spec, capture_worker)
        }));
        let ended = match result {
            Ok(ended) => ended,
            Err(_) => {
                if let Err(error) = settle_child_panic(&panic_inner, &panic_meta) {
                    tracing::error!(%error, "child panic settlement failed");
                }
                true
            }
        };
        if ended {
            ended_hub.mark_process_channel_ended(ended_proc.as_safe_id());
        }
    });
}
