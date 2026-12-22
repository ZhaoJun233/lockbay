use super::super::{
    exit_merge::TerminalFrameOutcome, input_queue::InputQueue, root_guard::RootConfig,
    rpc_wire::TranscriptEventView, service::KernelInner,
};
use super::{LiveRoot, RootState, TurnLauncher, TurnRequest, TurnStart};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_core::{GoalId, ProcessId, TranscriptKind};
use lockbay_store::NewTranscriptEvent;
use serde_json::Value;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex, atomic::Ordering},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeliveryMode {
    Queue,
    StartTurn,
}

pub(crate) fn delivery_mode(
    state: RootState,
    turn_scoped: bool,
    stdin_open: bool,
) -> Result<DeliveryMode> {
    match state {
        RootState::Draining => Err(E::Conflict("Root process is draining".into())),
        RootState::IdleForTurn => Ok(DeliveryMode::StartTurn),
        RootState::Running if turn_scoped => Err(E::Conflict("Root is busy running a turn".into())),
        RootState::Running if !stdin_open => Err(E::Conflict("Root process stdin closed".into())),
        RootState::Running => Ok(DeliveryMode::Queue),
    }
}

enum DeliveryPlan {
    Queue(Arc<InputQueue>),
    StartTurn {
        cfg: Box<RootConfig>,
        proc_id: ProcessId,
        cwd: PathBuf,
        generation: u32,
        exec_seq: u64,
        launcher: Arc<TurnLauncher>,
    },
}

/// 在不持有 live 锁时执行最长 15s 的 stdin 投递或新一轮拉起。
pub(crate) fn deliver_line(
    inner: &Arc<KernelInner>,
    arc: &Arc<Mutex<LiveRoot>>,
    text: &str,
) -> Result<()> {
    let plan = {
        let live = arc.lock().unwrap_or_else(|e| e.into_inner());
        live.preflight_message(text)?;
        match delivery_mode(live.state, live.turn_scoped(), live.stdin.is_some())? {
            DeliveryMode::Queue => {
                let Some(queue) = live.stdin.as_ref() else {
                    return Err(E::Conflict("Root process stdin closed".into()));
                };
                DeliveryPlan::Queue(Arc::clone(queue))
            }
            DeliveryMode::StartTurn => {
                let launcher = live
                    .launcher
                    .clone()
                    .ok_or_else(|| E::Conflict("Root cannot start another turn".into()))?;
                DeliveryPlan::StartTurn {
                    cfg: Box::new(live.config.clone()),
                    proc_id: live.process_id.clone(),
                    cwd: live.cwd.clone(),
                    generation: live.generation,
                    exec_seq: live.exec_seq,
                    launcher,
                }
            }
        }
    };
    match plan {
        DeliveryPlan::Queue(queue) => queue.send_line(text),
        DeliveryPlan::StartTurn {
            cfg,
            proc_id,
            cwd,
            generation,
            exec_seq,
            launcher,
        } => {
            let next_seq = exec_seq.wrapping_add(1);
            let started = launcher(&TurnRequest {
                cfg: &cfg,
                proc_id: &proc_id,
                cwd: &cwd,
                generation,
                exec_seq: next_seq,
                input: text,
            })?;
            install_started(inner, arc, next_seq, started)
        }
    }
}

fn install_started(
    inner: &Arc<KernelInner>,
    arc: &Arc<Mutex<LiveRoot>>,
    next_seq: u64,
    turn: TurnStart,
) -> Result<()> {
    let TurnStart {
        started,
        reservation,
    } = turn;
    let gate = started.gate.clone();
    let (cfg, proc_id) = {
        let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
        if live.state != RootState::IdleForTurn || live.exec_seq != next_seq.wrapping_sub(1) {
            let proc_id = live.process_id.clone();
            drop(live);
            discard_started(inner, &proc_id, started);
            drop(reservation);
            return Err(E::Conflict("Root changed while starting turn".into()));
        }
        live.exec_seq = next_seq;
        live.cancel = Arc::clone(&started.cancel);
        live.stdin = Some(Arc::new(started.stdin));
        live.state = RootState::Running;
        live.exec = Some(started.exec);
        live.clock.resume();
        (live.config.clone(), live.process_id.clone())
    };
    drop(reservation);
    super::update_running_state(inner, &cfg, &proc_id);
    gate.commit();
    Ok(())
}

fn discard_started(
    inner: &KernelInner,
    proc_id: &ProcessId,
    started: super::super::child_monitor::StartedExec,
) {
    let super::super::child_monitor::StartedExec {
        mut exec,
        stdin,
        cancel,
        gate,
    } = started;
    gate.abort();
    cancel.store(true, Ordering::Release);
    stdin.close();
    exec.kill_tree();
    inner.tokens.revoke_process(proc_id);
}

/// 协议终帧明确为失败时绝不得进入 `IdleForTurn` 或生成 `turn_completed`。
pub(crate) fn may_enter_idle(outcome: TerminalFrameOutcome) -> bool {
    matches!(outcome, TerminalFrameOutcome::Success)
}

pub(crate) struct StatusNote<'a> {
    pub db: &'a std::path::Path,
    pub goal_id: &'a GoalId,
    pub proc_id: &'a ProcessId,
    pub payload: Value,
}

/// 持 `transcript_io` 串行完成投递与状态事件落盘：失败无事件，成功时消息必先于子进程响应。
pub(crate) fn deliver_then_status(
    inner: &Arc<KernelInner>,
    note: StatusNote<'_>,
    send: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let _guard = inner
        .transcript_io
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    send()?;
    let mut board = crate::kernel::board_pool::checkout(note.db).map_err(map_board_err)?;
    let kind = TranscriptKind::Status;
    let safe = NewTranscriptEvent {
        goal_id: note.goal_id.clone(),
        process_id: note.proc_id.clone(),
        kind,
        payload_json: super::super::redaction::project_payload_json(
            kind,
            &note.payload.to_string(),
        ),
    };
    let stored = board.append_transcript(&safe).map_err(map_board_err)?;
    let _ = inner
        .transcript_tx(note.goal_id)
        .send(TranscriptEventView::from(stored));
    Ok(())
}
