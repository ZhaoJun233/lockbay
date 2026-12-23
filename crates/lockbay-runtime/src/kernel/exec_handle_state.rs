use super::super::{
    exit_merge::TerminalFrameOutcome,
    handoff::{record_status_event, state_only},
    root_guard::RootConfig,
    rpc_wire::KernelNotice,
    service::KernelInner,
    wire::ProcessView,
};
use super::RootState;
use crate::artifacts::Result;
use lockbay_core::{GoalId, ProcessId, ProcessState};
use serde_json::json;
use std::sync::Arc;

fn update_root_state(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    proc_id: &ProcessId,
    state: ProcessState,
) {
    let mut board = match crate::kernel::board_pool::checkout(&cfg.db_path) {
        Ok(board) => board,
        Err(error) => {
            tracing::error!(%error, "root state board checkout failed");
            return;
        }
    };
    match super::super::control_events::update_process_state(
        inner,
        &mut board,
        &cfg.workspace_id,
        proc_id,
        &state_only(state),
    ) {
        Ok(record) => inner.emit(KernelNotice::ProcessUpdated {
            workspace_id: cfg.workspace_id.clone(),
            payload: ProcessView::from(record),
        }),
        Err(error) => tracing::error!(%error, "root state update failed"),
    }
}

pub(crate) fn update_running_state(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    proc_id: &ProcessId,
) {
    update_root_state(inner, cfg, proc_id, ProcessState::Running);
}

/// 正常回合结束：释放 OS Child、暂停时钟、撤销旧令牌并对外映射 WAITING_INPUT，不消耗交接代数。仅成功协议终帧允许进入空闲并生成 `turn_completed`；失败/无终帧直接忽略。
pub(crate) fn enter_idle_for_turn_checked(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    proc_id: &ProcessId,
    exec_seq: u64,
    outcome: TerminalFrameOutcome,
) -> Result<()> {
    if !super::may_enter_idle(outcome) {
        return Ok(());
    }
    let Some(arc) = inner
        .roots
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&cfg.goal_id)
        .cloned()
    else {
        return Ok(());
    };
    {
        let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
        if live.process_id != *proc_id
            || live.exec_seq != exec_seq
            || live.state == RootState::Draining
        {
            return Ok(());
        }
        live.state = RootState::IdleForTurn;
        live.single_turn = true;
        live.clock.pause();
        live.stdin.take();
        if let Some(mut exec) = live.exec.take() {
            exec.kill_tree();
        }
        live.cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        inner.tokens.revoke_process(proc_id);
    }
    update_root_state(inner, cfg, proc_id, ProcessState::WaitingInput);
    record_status_event(
        inner,
        &cfg.db_path,
        &cfg.goal_id,
        proc_id,
        json!({ "event": "turn_completed", "exec_seq": exec_seq }),
    );
    Ok(())
}

pub(crate) fn is_current_exec(
    inner: &KernelInner,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    generation: u32,
    exec_seq: u64,
) -> bool {
    let arc = inner
        .roots
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(goal_id)
        .cloned();
    arc.is_some_and(|arc| {
        arc.lock().is_ok_and(|live| {
            live.process_id == *proc_id
                && live.generation == generation
                && live.exec_seq == exec_seq
                && live.state != RootState::Draining
        })
    })
}
