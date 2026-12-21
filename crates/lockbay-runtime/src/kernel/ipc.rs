use super::{
    handoff::{record_status_event, state_only},
    phase2_wire::{AskParentRequest, ProcessAskView, ReplyAskRequest},
    redaction::redact_text,
    rpc_wire::KernelNotice,
    service::{AgentOsKernel, KernelInner},
    token::ProcessClaims,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{CapMask, GoalId, ProcessState};
use lockbay_store::{NewProcessAsk, ProcessAskRecord};
use serde_json::json;
use std::{path::Path, sync::Arc};

fn deliver_answer(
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
    let answered = board
        .reply_ask(&ask.ask_id, &safe_answer)
        .map_err(map_board_err)?;
    if let Some(rec) = board
        .get_process(&ask.from_process_id)
        .map_err(map_board_err)?
        && matches!(rec.state, ProcessState::WaitingInput | ProcessState::Paused)
    {
        let resumed = board
            .update_process_state(&ask.from_process_id, &state_only(ProcessState::Running))
            .map_err(map_board_err)?;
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

impl AgentOsKernel {
    pub fn ask_parent(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        req: AskParentRequest,
    ) -> Result<ProcessAskView> {
        if !claims.cap_mask.contains(CapMask::ASK_PARENT) {
            return Err(E::Forbidden("process lacks ASK_PARENT capability".into()));
        }
        let question = req.question.trim();
        if question.is_empty() {
            return Err(E::Invalid("question must be non-empty".into()));
        }
        let db = db_path(repo_root)?;
        let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let proc_rec = board
            .get_process(&claims.process_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Process not found: {}", claims.process_id)))?;
        if proc_rec.state != ProcessState::Running {
            return Err(E::Conflict(format!(
                "Process {} cannot ask_parent while in state {}",
                claims.process_id, proc_rec.state
            )));
        }
        let ask_id = format!("ask-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let mut ask = board
            .create_ask(&NewProcessAsk {
                ask_id: ask_id.clone(),
                goal_id: claims.goal_id.clone(),
                from_process_id: claims.process_id.clone(),
                to_process_id: proc_rec.parent_id,
                question: redact_text(question),
            })
            .map_err(map_board_err)?;
        if req.escalate_to_user {
            ask = board.escalate_ask(&ask_id).map_err(map_board_err)?;
        }
        let waiting = board
            .update_process_state(&claims.process_id, &state_only(ProcessState::WaitingInput))
            .map_err(map_board_err)?;
        drop(board);

        if let Some(child_arc) = self.inner.children.get(&claims.process_id) {
            child_arc
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clock
                .pause();
        }
        let view = ProcessAskView::from(ask);
        record_status_event(
            &self.inner,
            &db,
            &claims.goal_id,
            &claims.process_id,
            json!({ "event": "process_ask", "ask_id": view.ask_id, "from_process_id": view.from_process_id, "question": view.question, "escalated_to_user": view.escalated_to_user }),
        );
        self.inner.emit(KernelNotice::ProcessUpdated {
            workspace_id: claims.workspace_id.clone(),
            payload: ProcessView::from(waiting),
        });
        self.inner.emit(KernelNotice::ProcessAskRequired {
            workspace_id: claims.workspace_id.clone(),
            payload: view.clone(),
        });
        let root_arc = self
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&claims.goal_id)
            .cloned();
        if !view.escalated_to_user
            && let Some(arc) = root_arc
        {
            let _ = arc
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .send_line(&format!(
                    "[ASK ask_id={} from={}] {}",
                    view.ask_id, view.from_process_id, view.question
                ));
        }
        Ok(view)
    }

    pub fn reply_or_escalate_ask(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        req: ReplyAskRequest,
    ) -> Result<ProcessAskView> {
        if !claims.cap_mask.contains(CapMask::REPLY) {
            return Err(E::Forbidden("process lacks REPLY capability".into()));
        }
        let db = db_path(repo_root)?;
        let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let ask = board
            .get_ask(&req.ask_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Ask not found: {}", req.ask_id)))?;
        if ask.goal_id != claims.goal_id {
            return Err(E::Forbidden("Ask does not belong to this goal".into()));
        }
        let answer_opt = req
            .answer
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if req.escalate_to_user && answer_opt.is_none() {
            let escalated = board.escalate_ask(&req.ask_id).map_err(map_board_err)?;
            drop(board);
            let view = ProcessAskView::from(escalated);
            record_status_event(
                &self.inner,
                &db,
                &claims.goal_id,
                &claims.process_id,
                json!({ "event": "ask_escalated", "ask_id": view.ask_id, "from_process_id": view.from_process_id }),
            );
            self.inner.emit(KernelNotice::ProcessAskRequired {
                workspace_id: claims.workspace_id.clone(),
                payload: view.clone(),
            });
            return Ok(view);
        }
        drop(board);
        let answer = answer_opt.ok_or_else(|| {
            E::Invalid("reply requires non-empty answer or escalate_to_user".into())
        })?;
        deliver_answer(&self.inner, &db, &claims.workspace_id, &ask, answer)
    }

    pub fn reply_ask_desktop(
        &self,
        workspace_id: &str,
        repo_root: &Path,
        ask_id: &str,
        answer: &str,
    ) -> Result<ProcessAskView> {
        let db = db_path(repo_root)?;
        let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let ask = board
            .get_ask(ask_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Ask not found: {ask_id}")))?;
        let goal = board
            .get_goal(&ask.goal_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Goal not found: {}", ask.goal_id)))?;
        if goal.workspace_id != workspace_id {
            return Err(E::Forbidden("Ask does not belong to this workspace".into()));
        }
        drop(board);
        deliver_answer(&self.inner, &db, workspace_id, &ask, answer)
    }

    pub fn list_asks(
        &self,
        repo_root: &Path,
        goal_id: &GoalId,
        open_only: bool,
    ) -> Result<Vec<ProcessAskView>> {
        let db = db_path(repo_root)?;
        let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let rows = board.list_asks(goal_id, open_only).map_err(map_board_err)?;
        Ok(rows.into_iter().map(ProcessAskView::from).collect())
    }
}
