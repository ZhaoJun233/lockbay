use super::{
    exec_handle::{StatusNote, deliver_line, deliver_then_status},
    handoff::{record_status_event, state_only},
    rpc_wire::KernelNotice,
    service::AgentOsKernel,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{GoalId, ProcessId, ProcessState};
use serde_json::json;
use std::path::Path;

impl AgentOsKernel {
    fn toggle_clock(&self, goal_id: &GoalId, proc_id: &ProcessId, pause: bool) {
        if let Some(child_arc) = self.inner.children.get(proc_id) {
            let mut child = child_arc.lock().unwrap_or_else(|e| e.into_inner());
            if pause {
                child.clock.pause();
            } else {
                child.clock.resume();
            }
            return;
        }
        let root_arc = self
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(goal_id)
            .cloned();
        if let Some(arc) = root_arc {
            let mut root = arc.lock().unwrap_or_else(|e| e.into_inner());
            if root.process_id == *proc_id {
                if pause {
                    root.clock.pause();
                } else {
                    root.clock.resume();
                }
            }
        }
    }

    fn set_paused(
        &self,
        repo_root: &Path,
        proc_id: &ProcessId,
        pause: bool,
    ) -> Result<ProcessView> {
        let db = db_path(repo_root)?;
        let goal_id = {
            let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
            board
                .get_process(proc_id)
                .map_err(map_board_err)?
                .ok_or_else(|| E::Missing(format!("Process not found: {proc_id}")))?
                .goal_id
        };
        let lock = self.inner.coord.goal_lock(&goal_id);
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let existing = board
            .get_process(proc_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Process not found: {proc_id}")))?;
        if !pause {
            if !self.inner.coord.process_valid(proc_id, &existing.goal_id) {
                return Err(E::Forbidden(
                    "Process permission epoch is stale; resume rejected".into(),
                ));
            }
            if existing.state != ProcessState::Paused {
                return Err(E::Conflict(format!(
                    "Process {proc_id} is not paused (state={})",
                    existing.state
                )));
            }
            let has_open_ask = board
                .list_asks(&existing.goal_id, true)
                .map_err(map_board_err)?
                .iter()
                .any(|ask| ask.from_process_id == *proc_id);
            if has_open_ask {
                return Err(E::Conflict(format!(
                    "Process {proc_id} has an open ask; reply to the ask before resuming"
                )));
            }
        }
        let ws = board
            .get_goal(&existing.goal_id)
            .map_err(map_board_err)?
            .map(|g| g.workspace_id)
            .unwrap_or_default();
        let next_state = if pause {
            ProcessState::Paused
        } else {
            ProcessState::Running
        };
        let updated = super::control_events::update_process_state(
            &self.inner,
            &mut board,
            &ws,
            proc_id,
            &state_only(next_state),
        )?;
        drop(board);
        self.toggle_clock(&existing.goal_id, proc_id, pause);
        let event = if pause {
            "process_paused"
        } else {
            "process_resumed"
        };
        record_status_event(
            &self.inner,
            &db,
            &existing.goal_id,
            proc_id,
            json!({ "event": event, "process_id": proc_id.as_str() }),
        );
        let view = ProcessView::from(updated);
        self.inner.emit(KernelNotice::ProcessUpdated {
            workspace_id: ws,
            payload: view.clone(),
        });
        Ok(view)
    }

    pub fn pause_process(&self, repo_root: &Path, proc_id: &ProcessId) -> Result<ProcessView> {
        self.set_paused(repo_root, proc_id, true)
    }

    pub fn resume_process(&self, repo_root: &Path, proc_id: &ProcessId) -> Result<ProcessView> {
        self.set_paused(repo_root, proc_id, false)
    }

    pub fn message_process(
        &self,
        repo_root: &Path,
        proc_id: &ProcessId,
        content: &str,
    ) -> Result<ProcessView> {
        let text = content.trim();
        if text.is_empty() {
            return Err(E::Invalid("message content must be non-empty".into()));
        }
        let db = db_path(repo_root)?;
        let goal_id = {
            let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
            board
                .get_process(proc_id)
                .map_err(map_board_err)?
                .ok_or_else(|| E::Missing(format!("Process not found: {proc_id}")))?
                .goal_id
        };
        let lock = self.inner.coord.goal_lock(&goal_id);
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let existing = board
            .get_process(proc_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Process not found: {proc_id}")))?;
        if !existing.state.is_live() {
            return Err(E::Conflict(format!("Process {proc_id} is not live")));
        }
        if !self.inner.coord.process_valid(proc_id, &existing.goal_id) {
            return Err(E::Forbidden(
                "Process permission epoch is stale; message rejected".into(),
            ));
        }
        drop(board);

        let child_arc = self.inner.children.get(proc_id);
        let root_arc = if child_arc.is_none() {
            let candidate = self
                .inner
                .roots
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&existing.goal_id)
                .cloned();
            candidate.filter(|arc| arc.lock().is_ok_and(|r| r.process_id == *proc_id))
        } else {
            None
        };
        if child_arc.is_none() && root_arc.is_none() {
            return Err(E::Conflict(format!(
                "No active handle for process {proc_id}"
            )));
        }
        if let Some(arc) = &root_arc {
            arc.lock()
                .unwrap_or_else(|e| e.into_inner())
                .preflight_message(text)?;
        }
        if let Some(arc) = &child_arc {
            arc.lock()
                .unwrap_or_else(|e| e.into_inner())
                .preflight(text)?;
        }
        // 投递确认成功后才落盘并广播单进程纠偏消息，绝不留下未投递的虚假事件。
        let payload = || json!({ "event": "process_message", "process_id": proc_id.as_str(), "content": text });
        if let Some(arc) = &root_arc {
            deliver_then_status(
                &self.inner,
                StatusNote {
                    db: &db,
                    goal_id: &existing.goal_id,
                    proc_id,
                    payload: payload(),
                },
                || deliver_line(&self.inner, arc, text),
            )?;
        } else if let Some(arc) = &child_arc {
            deliver_then_status(
                &self.inner,
                StatusNote {
                    db: &db,
                    goal_id: &existing.goal_id,
                    proc_id,
                    payload: payload(),
                },
                || {
                    arc.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .send_line(text)
                },
            )?;
        }
        Ok(ProcessView::from(existing))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{CapMask, ContextMode, IsolationMode, PermissionMode, ProcessKind};
    use lockbay_store::Blackboard;
    use lockbay_store::{NewGoal, NewProcess, NewProcessAsk, usage::Limits};
    use tempfile::tempdir;

    #[test]
    fn resume_process_rejects_early_resume_while_ask_is_open() {
        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let repo = temp.path().join("repo");
        let data = temp.path().join("data");
        let _ = std::fs::create_dir_all(&repo);
        let _ = std::fs::create_dir_all(&data);
        let kernel = AgentOsKernel::new(data, 0, None);
        let db = db_path(&repo).ok();
        let Some(db) = db else {
            panic!("db_path failed");
        };
        let mut board = match Blackboard::new(&db) {
            Ok(b) => b,
            Err(e) => panic!("open board: {e}"),
        };
        let gid: GoalId = "goal-askres1".parse().unwrap_or_else(|_| unreachable!());
        let root_id: ProcessId = "proc-rootar1".parse().unwrap_or_else(|_| unreachable!());
        let child_id: ProcessId = "proc-childar1".parse().unwrap_or_else(|_| unreachable!());
        assert!(
            board
                .create_goal(&NewGoal {
                    goal_id: gid.clone(),
                    workspace_id: "ws-ar".into(),
                    title: "T".into(),
                    prompt: "P".into(),
                    permission_mode: PermissionMode::Auto,
                    isolation_mode: IsolationMode::SharedReadWrite,
                    model_name: None,
                    reasoning_effort: None,
                    reference_dirs: vec![],
                    usage_limits: Limits::default(),
                })
                .is_ok()
        );
        assert!(
            board
                .create_process(&NewProcess {
                    process_id: root_id.clone(),
                    goal_id: gid.clone(),
                    parent_id: None,
                    kind: ProcessKind::Root,
                    isolation_mode: IsolationMode::SharedReadWrite,
                    context_mode: ContextMode::Persistent,
                    cap_mask: CapMask::for_kind(ProcessKind::Root),
                    depth: 0,
                    generation: 1,
                    preset_id: "claude".into(),
                    model_name: None,
                    reasoning_effort: None,
                    worktree_path: None,
                })
                .is_ok()
        );
        assert!(
            board
                .create_process(&NewProcess {
                    process_id: child_id.clone(),
                    goal_id: gid.clone(),
                    parent_id: Some(root_id.clone()),
                    kind: ProcessKind::Probe,
                    isolation_mode: IsolationMode::SharedReadOnly,
                    context_mode: ContextMode::Inherit,
                    cap_mask: CapMask::for_kind(ProcessKind::Probe),
                    depth: 1,
                    generation: 1,
                    preset_id: "claude".into(),
                    model_name: None,
                    reasoning_effort: None,
                    worktree_path: None,
                })
                .is_ok()
        );
        for st in [ProcessState::Running, ProcessState::WaitingInput] {
            assert!(
                board
                    .update_process_state(&child_id, &state_only(st))
                    .is_ok()
            );
        }
        assert!(
            board
                .create_ask(&NewProcessAsk {
                    ask_id: "ask-open1".into(),
                    goal_id: gid,
                    from_process_id: child_id.clone(),
                    to_process_id: Some(root_id),
                    question: "need input?".into(),
                })
                .is_ok()
        );
        drop(board);

        assert!(kernel.pause_process(&repo, &child_id).is_ok());
        let early = kernel.resume_process(&repo, &child_id);
        assert!(matches!(early, Err(E::Conflict(_))));
        let answered = kernel.reply_ask_desktop("ws-ar", &repo, "ask-open1", "yes");
        assert!(answered.is_ok());
        let final_state = Blackboard::new(&db)
            .ok()
            .and_then(|b| b.get_process(&child_id).ok().flatten())
            .map(|r| r.state);
        assert_eq!(final_state, Some(ProcessState::Running));
    }
}
