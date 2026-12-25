use super::MonitorRef;
use crate::kernel::{
    exec_handle::{enter_idle_for_turn_checked, is_current_exec},
    exec_lifecycle::{ExecTarget, finish_exec},
    exit_merge::{
        ExitDisposition, ExitRole, ExitSignals, TerminalFrameOutcome, merge_exit_outcome,
        probe_root_exit,
    },
    handoff::perform_handoff,
    root_guard::RootConfig,
    service::KernelInner,
    session_meta,
};
use lockbay_store::ProcessExecState;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

const EXEC_EXIT_WAIT: Duration = Duration::from_secs(3);

pub(super) fn threshold_handoff(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    target: &MonitorRef<'_>,
) {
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

pub(super) fn finish_exit(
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
    ) && let Err(error) = session_meta::refresh_confirmed_seq(&cfg.db_path, &cfg.goal_id)
    {
        tracing::error!(%error, "confirmed_seq refresh failed");
    }
}
