use super::{
    budget_tracker::{fail_child_metering, finish_child_pipeline, flush_child_guarded},
    child_finish::{reap_exited_child, settle_child_panic},
    drivers::{AgentDriver, LaunchInput},
    exec_events::{consume_stderr_chunk, consume_stdout_chunk, finish_pipeline},
    exec_handle::RootExec,
    exec_launch::{LaunchArgs, launch_exec},
    exec_lifecycle::ExecRecordGuard,
    exec_output::{OutputPipeline, process_log_mirror},
    exit_merge::defer_for_open_ask,
    input_queue::{InputQueue, StartupGate},
    model::build_root_env,
    monitor_io::{LineControl, OutputContext, finish_delta, tick_delta},
    process_log::ProcessLogStore,
    redaction::StderrCapture,
    root_guard::RootConfig,
    service::KernelInner,
    stdio_pump::{PumpItem, StdioPump},
    token::NewTokenClaims,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
};
use lockbay_core::{CapMask, EndReason, ExecKey, GoalId, ProcessId, ProcessKind};
use lockbay_store::ProcessExecState;
use std::{
    io::Read,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};

#[rustfmt::skip]
pub(super) struct ChildMeta {
    pub workspace_id: String, pub goal_id: GoalId, pub proc_id: ProcessId, pub kind: ProcessKind,
    pub repo_root: PathBuf, pub db_path: PathBuf, pub terminals: Terminals,
    pub cancel: Arc<AtomicBool>, pub gate: StartupGate,
}

pub(super) struct ChildMonitorSpec {
    pub meta: ChildMeta,
    pub driver: Arc<dyn AgentDriver>,
    pub exec_key: ExecKey,
    pub stdout: Box<dyn Read + Send>,
    pub stderr: Box<dyn Read + Send>,
}

pub(super) struct ExecBlueprint<'a> {
    pub inner: &'a Arc<KernelInner>,
    pub cfg: &'a RootConfig,
    pub proc_id: &'a ProcessId,
    pub cwd: &'a Path,
    pub generation: u32,
    pub exec_seq: u64,
    pub initial: &'a str,
}

pub(super) struct StartedExec {
    pub exec: RootExec,
    pub stdin: InputQueue,
    pub cancel: Arc<AtomicBool>,
    pub gate: StartupGate,
}

/// 通过 Driver 计划 + ExecutionRunner 启动 Root 执行，登记身份后激活并泵送 IO。
#[rustfmt::skip]
pub(super) fn spawn_exec_child(bp: &ExecBlueprint<'_>) -> Result<StartedExec> {
    let inner = bp.inner;
    let cfg = bp.cfg;
    inner.ensure_reconciled(&cfg.workspace_id)?;
    let resume_session = super::session_meta::provider_session_for(&cfg.db_path, &cfg.goal_id).map_err(crate::tasks::map_board_err)?;
    let token = inner.tokens.issue(NewTokenClaims {
        workspace_id: cfg.workspace_id.clone(), goal_id: cfg.goal_id.clone(), process_id: bp.proc_id.clone(),
        kind: ProcessKind::Root, cap_mask: CapMask::for_kind(ProcessKind::Root), depth: 0,
    }).map_err(|err| E::Invalid(err.to_string()))?;
    let input = LaunchInput {
        preset_id: cfg.preset_id.clone(), repo_root: cfg.repo_root.clone(), model_name: cfg.model_name.clone(),
        reasoning_effort: cfg.reasoning_effort.clone(), custom_cmd: cfg.custom_cmd.clone(),
        permission: cfg.permission_mode, role: ProcessKind::Root, isolation: cfg.isolation_mode,
        session_id: resume_session, extra_env: Vec::new(),
    };
    let args = LaunchArgs {
        input, goal_id: &cfg.goal_id, process_id: bp.proc_id, cwd: bp.cwd, generation: bp.generation,
        exec_seq: bp.exec_seq, proc_token: Some(token.expose().clone()),
        env: build_root_env(inner.api_port, cfg, bp.proc_id),
        workspace_id: &cfg.workspace_id, db_path: &cfg.db_path,
    };
    let launched = match launch_exec(inner, inner.runner.as_ref(), args, |identity| {
        if identity.pid == 0 { return Err(E::Conflict("invalid root process identity".into())); }
        inner.coord.register_process(bp.proc_id, &cfg.goal_id);
        Ok(())
    }) {
        Ok(launched) => launched,
        Err(err) => { inner.tokens.revoke_process(bp.proc_id); return Err(err); }
    };
    let super::exec_launch::LaunchedExec { mut exec, streams, driver, exec_key, identity, target } = launched;
    let mut guard = ExecRecordGuard::new(inner, target);
    tracing::debug!(pid = identity.pid, "root execution registered and launched");
    let Some(stdin) = streams.stdin else {
        let err = super::exec_launch::abort_exec(&mut exec, E::Io(std::io::Error::other("missing root stdin pipe")));
        guard.finish(ProcessExecState::Terminated);
        inner.tokens.revoke_process(bp.proc_id);
        return Err(err);
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let queue = InputQueue::start(stdin);
    let gate = StartupGate::new();
    spawn_io_monitors(inner, cfg, MonitorTarget {
        proc_id: bp.proc_id.clone(), generation: bp.generation, exec_seq: bp.exec_seq,
        cancel: Arc::clone(&cancel), stdout: streams.stdout, stderr: streams.stderr,
        driver, exec_key, gate: gate.clone(),
    });
    if let Err(err) = queue.send_line(bp.initial) {
        let exited = exec.try_wait().is_ok_and(|facts| facts.is_some());
        if !exited {
            gate.abort();
            cancel.store(true, Ordering::Release);
            queue.close();
            let err = super::exec_launch::abort_exec(&mut exec, err);
            guard.finish(ProcessExecState::Terminated);
            inner.tokens.revoke_process(bp.proc_id);
            return Err(err);
        }
    }
    Ok(StartedExec {
        exec: RootExec { exec_seq: bp.exec_seq, handle: exec, cancel: Arc::clone(&cancel), record: guard },
        stdin: queue, cancel, gate,
    })
}

#[rustfmt::skip]
fn run_child_monitor(
    inner: &Arc<KernelInner>,
    spec: ChildMonitorSpec,
    capture: Arc<Mutex<StderrCapture>>,
) -> bool {
    let ChildMonitorSpec { meta, driver, exec_key, stdout, stderr } = spec;
    let process_log = match ProcessLogStore::new(&inner.data_dir) {
        Ok(store) => Some(store),
        Err(error) => { tracing::debug!(%error, "process log store unavailable"); None }
    };
    let ctx = OutputContext {
        db_path: meta.db_path.clone(), goal_id: meta.goal_id.clone(), proc_id: meta.proc_id.clone(),
        repo_root: meta.repo_root.clone(), terminals: meta.terminals.clone(), context_threshold_pct: 101,
        workspace_id: meta.workspace_id.clone(), process_log, root_exec: None,
    };
    let mut pipeline = OutputPipeline::from_driver(driver, exec_key, process_log_mirror(&ctx));
    let pump = StdioPump::start(stdout, stderr);
    let mut metering_failed = false;
    let ending = loop {
        match pump.next(pipeline.wait_timeout()) {
            PumpItem::Stdout(line) => match consume_stdout_chunk(inner, &ctx, &mut pipeline, &line) {
                Ok(LineControl::Continue) => {}
                Ok(_) => break None,
                Err(error) => { tracing::error!(%error, "child stdout stream failed"); metering_failed = true; break None; }
            },
            PumpItem::Stderr(chunk) => {
                capture.lock().unwrap_or_else(|e| e.into_inner()).push(&chunk);
                if let Err(error) = consume_stderr_chunk(inner, &ctx, &mut pipeline, &chunk) {
                    tracing::error!(%error, "child stderr stream failed"); metering_failed = true; break None;
                }
            }
            PumpItem::Timeout => { let _ = tick_delta(inner, &ctx, &mut pipeline); }
            PumpItem::Eof => break Some(()),
        }
    };
    if ending.is_none() {
        drop(pump);
        if metering_failed {
            if let Err(error) = finish_pipeline(inner, &ctx, &mut pipeline, EndReason::Terminated) { tracing::error!(%error, "child pipeline finish failed"); }
            fail_child_metering(inner, &meta);
        } else {
            finish_child_pipeline(inner, &meta, &ctx, &mut pipeline, EndReason::Terminated);
        }
        return true;
    }
    pump.finish();
    if !meta.gate.wait() { return true; }
    let reason = if meta.cancel.load(Ordering::Acquire) { EndReason::Cancelled } else { EndReason::Eof };
    match finish_pipeline(inner, &ctx, &mut pipeline, reason) {
        Ok(LineControl::Continue) => {}
        Ok(_) => { flush_child_guarded(inner, &meta, &ctx); return true; }
        Err(error) => { tracing::error!(%error, "child pipeline finish failed"); metering_failed = true; }
    }
    if metering_failed { fail_child_metering(inner, &meta); return true; }
    let _ = finish_delta(inner, &ctx, &mut pipeline);
    if !flush_child_guarded(inner, &meta, &ctx) { return true; }
    let stderr_present = emit_stderr_summary(inner, &meta.db_path, &meta.goal_id, &meta.proc_id, &capture);
    if meta.cancel.load(Ordering::Acquire) { return true; }
    if !defer_for_open_ask(&meta) { return meta.cancel.load(Ordering::Acquire); }
    if meta.cancel.load(Ordering::Acquire) { return true; }
    let outcome = pipeline.protocol_terminal;
    if let Err(error) = reap_exited_child(inner, &meta, outcome, stderr_present) {
        tracing::error!(%error, "child reap failed");
        fail_child_metering(inner, &meta);
    }
    true
}

#[rustfmt::skip]
pub(super) fn spawn_child_monitors(inner: &Arc<KernelInner>, spec: ChildMonitorSpec) {
    let capture = Arc::new(Mutex::new(StderrCapture::new()));
    let capture_worker = Arc::clone(&capture);
    let inner_ref = Arc::clone(inner);
    let panic_inner = Arc::clone(inner);
    let ended_hub = spec.meta.terminals.clone();
    let ended_proc = spec.meta.proc_id.clone();
    let panic_meta = ChildMeta {
        workspace_id: spec.meta.workspace_id.clone(), goal_id: spec.meta.goal_id.clone(), proc_id: spec.meta.proc_id.clone(),
        kind: spec.meta.kind, repo_root: spec.meta.repo_root.clone(), db_path: spec.meta.db_path.clone(),
        terminals: spec.meta.terminals.clone(), cancel: Arc::clone(&spec.meta.cancel), gate: spec.meta.gate.clone(),
    };
    thread::spawn(move || {
        let result = std::panic::catch_unwind(AssertUnwindSafe(move || {
            run_child_monitor(&inner_ref, spec, capture_worker)
        }));
        let ended = match result {
            Ok(ended) => ended,
            Err(_) => { if let Err(error) = settle_child_panic(&panic_inner, &panic_meta) { tracing::error!(%error, "child panic settlement failed"); } true }
        };
        if ended { ended_hub.mark_process_channel_ended(ended_proc.as_safe_id()); }
    });
}

pub(super) use super::root_monitor::{MonitorTarget, emit_stderr_summary, spawn_io_monitors};
