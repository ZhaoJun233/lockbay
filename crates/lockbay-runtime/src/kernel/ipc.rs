use super::{
    handoff::{record_status_event, state_only},
    phase2_wire::{AskParentRequest, ProcessAskView, ReplyAskRequest},
    redaction::redact_text,
    rpc_wire::KernelNotice,
    service::AgentOsKernel,
    token::ProcessClaims,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{CapMask, GoalId, ProcessState};
use lockbay_store::NewProcessAsk;
use serde_json::json;
use std::path::Path;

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
        let mut ask = super::control_events::create_ask(
            &self.inner,
            &mut board,
            &claims.workspace_id,
            &NewProcessAsk {
                ask_id: ask_id.clone(),
                goal_id: claims.goal_id.clone(),
                from_process_id: claims.process_id.clone(),
                to_process_id: proc_rec.parent_id,
                question: redact_text(question),
            },
        )?;
        if req.escalate_to_user {
            ask = super::control_events::escalate_ask(
                &self.inner,
                &mut board,
                &claims.workspace_id,
                &ask_id,
            )?;
        }
        let waiting = super::control_events::update_process_state(
            &self.inner,
            &mut board,
            &claims.workspace_id,
            &claims.process_id,
            &state_only(ProcessState::WaitingInput),
        )?;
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
            let escalated = super::control_events::escalate_ask(
                &self.inner,
                &mut board,
                &claims.workspace_id,
                &req.ask_id,
            )?;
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
        super::ask_deliver::deliver_answer(&self.inner, &db, &claims.workspace_id, &ask, answer)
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
        super::ask_deliver::deliver_answer(&self.inner, &db, workspace_id, &ask, answer)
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
