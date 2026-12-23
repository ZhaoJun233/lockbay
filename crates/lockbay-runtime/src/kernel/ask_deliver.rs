use super::{
    handoff::{record_status_event, state_only},
    phase2_wire::ProcessAskView,
    redaction::redact_text,
    rpc_wire::KernelNotice,
    service::KernelInner,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_core::ProcessState;
use lockbay_store::ProcessAskRecord;
use serde_json::json;
use std::{path::Path, sync::Arc};

pub(super) fn deliver_answer(
    inner: &Arc<KernelInner>,
    db: &Path,
    ws_id: &str,
    ask: &ProcessAskRecord,
    answer: &str,
) -> Result<ProcessAskView> {
    let trimmed = answer.trim();
    if trimmed.is_empty() {
        return Err(E::Invalid("answer must be non-empty".into()));
    }
    let lock = inner.coord.goal_lock(&ask.goal_id);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    if !inner
        .coord
        .process_valid(&ask.from_process_id, &ask.goal_id)
    {
        return Err(E::Forbidden(
            "Process permission epoch is stale; answer rejected".into(),
        ));
    }
    let safe_answer = redact_text(trimmed);
    let mut board = crate::kernel::board_pool::checkout(db).map_err(map_board_err)?;
    let answered =
        super::control_events::reply_ask(inner, &mut board, ws_id, &ask.ask_id, &safe_answer)?;
    if let Some(rec) = board
        .get_process(&ask.from_process_id)
        .map_err(map_board_err)?
        && matches!(rec.state, ProcessState::WaitingInput | ProcessState::Paused)
    {
        let resumed = super::control_events::update_process_state(
            inner,
            &mut board,
            ws_id,
            &ask.from_process_id,
            &state_only(ProcessState::Running),
        )?;
        inner.emit(KernelNotice::ProcessUpdated {
            workspace_id: ws_id.to_owned(),
            payload: ProcessView::from(resumed),
        });
    }
    drop(board);

    record_status_event(
        inner,
        db,
        &ask.goal_id,
        &ask.from_process_id,
        json!({ "event": "ask_answered", "ask_id": ask.ask_id, "from_process_id": ask.from_process_id.as_str(), "answer": safe_answer }),
    );
    if let Some(child_arc) = inner.children.get(&ask.from_process_id) {
        let mut child = child_arc.lock().unwrap_or_else(|e| e.into_inner());
        child.clock.resume();
        let _ = child.send_line(&format!("[ANSWER ask_id={}] {safe_answer}", ask.ask_id));
    }
    Ok(ProcessAskView::from(answered))
}
