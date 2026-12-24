use super::{
    exec_handle::{LiveRoot, StatusNote, deliver_line, deliver_then_status},
    handoff::perform_handoff_locked,
    rpc_wire::KernelNotice,
    service::AgentOsKernel,
    wire::{GoalMessageRequest, GoalView},
    worktree_archive::archive_goal_worktrees,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{GoalId, ProcessState};
use lockbay_store::WorktreeRecordState;

use serde_json::json;
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

#[rustfmt::skip]
impl AgentOsKernel {
    fn root_arc(&self, goal_id: &GoalId) -> Result<Arc<Mutex<LiveRoot>>> {
        self.inner.roots.lock().unwrap_or_else(|e| e.into_inner()).get(goal_id).cloned().ok_or_else(|| E::Conflict(format!("No active Root process for goal {goal_id}")))
    }

    pub fn send_goal_message(
        &self,
        repo_root: &Path,
        goal_id: &GoalId,
        req: GoalMessageRequest,
    ) -> Result<GoalView> {
        if self.inner.is_shutting_down() { return Err(E::Conflict("Daemon is shutting down".into())); }
        let content = req.content.trim();
        if content.is_empty() {
            return Err(E::Invalid("message content must be non-empty".into()));
        }
        let lock = self.inner.coord.goal_lock(goal_id);
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let db = db_path(repo_root)?;
        let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let goal = board
            .get_goal(goal_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Goal not found: {goal_id}")))?;
        if goal.state.is_terminal() {
            return Err(E::Conflict(format!("Goal {goal_id} is terminal")));
        }
        let usage = board.goal_usage_report(goal_id).map_err(map_board_err)?;
        if usage.exhausted() {
            return Err(E::Conflict(format!(
                "Goal {goal_id} usage budget exhausted"
            )));
        }
        if usage.pending() {
            return Err(E::Conflict(format!(
                "Goal {goal_id} usage settlement pending"
            )));
        }
        drop(board);

        let mut live_arc = self.root_arc(goal_id)?;
        // 先预检忙态与投递能力；忙态直接 409，绝不在忙态触发 turn_limit 交接杀掉运行中轮次。
        let handoff_pid = {
            let live = live_arc.lock().unwrap_or_else(|e| e.into_inner());
            let pending = super::budget_tracker::pending_tokens(&db, &live.process_id);
            if super::budget_tracker::aggregate_exhausted_with_pending(&usage, pending) {
                return Err(E::Conflict(format!(
                    "Goal {goal_id} usage budget exhausted"
                )));
            }
            live.preflight_message(content)?;
            (live.turns >= live.config.max_turns).then(|| live.process_id.clone())
        };
        if let Some(old_pid) = handoff_pid {
            perform_handoff_locked(&self.inner, goal_id, &old_pid, "turn_limit")?;
            live_arc = self.root_arc(goal_id)?;
        }
        let proc_id = {
            let live = live_arc.lock().unwrap_or_else(|e| e.into_inner());
            live.preflight_message(content)?;
            live.process_id.clone()
        };
        let payload = json!({ "event": "user_message", "content": content });
        deliver_then_status(
            &self.inner,
            StatusNote {
                db: &db,
                goal_id,
                proc_id: &proc_id,
                payload,
            },
            || deliver_line(&self.inner, &live_arc, content),
        )?;
        if let Ok(mut live) = live_arc.lock() {
            live.turns = live.turns.saturating_add(1);
        }
        let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let updated = board
            .get_goal(goal_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Goal not found: {goal_id}")))?;
        super::session_meta::goal_view_with_meta(
            &board,
            updated,
            Some(proc_id.to_string()),
        )
    }

    pub fn cancel_goal(&self, repo_root: &Path, goal_id: &GoalId) -> Result<GoalView> {
        let lock = self.inner.coord.goal_lock(goal_id);
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let cleanup = self.inner.coord.cleanup_lock(goal_id);
        let _cleanup_guard = cleanup
            .lock()
            .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
        let db = db_path(repo_root)?;
        {
            let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
            let goal = board
                .get_goal(goal_id)
                .map_err(map_board_err)?
                .ok_or_else(|| E::Missing(goal_id.to_string()))?;
            if goal.state.is_terminal() {
                return Err(E::Conflict(format!("Goal {goal_id} is terminal")));
            }
        }
        self.inner
            .children
            .cancel_goal_children(&self.inner, goal_id)?;
        let live_opt = self
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(goal_id);
        let mut killed_terminals = None;
        let killed_pid = live_opt.map(|arc| {
            let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
            live.kill_tree();
            killed_terminals = Some(live.config.terminals.clone());
            live.process_id.clone()
        });
        if let (Some(pid), Some(terminals)) = (&killed_pid, killed_terminals) {
            terminals.mark_process_channel_ended(pid.as_safe_id());
        }
        self.inner.tokens.revoke_goal(goal_id);

        let mut board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let mut ws = String::new();
        if let Some(proc_id)=&killed_pid {
        let goal=board.get_goal(goal_id).map_err(map_board_err)?.ok_or_else(||E::Missing(goal_id.to_string()))?;
        ws = goal.workspace_id.clone();
        super::handoff::reap_in_db(&self.inner,&mut board,&ws,proc_id,(ProcessState::Cancelled,"Cancelled by user".into()))?;
        }
        let updated = super::control_events::cancel_goal_with_session_meta(&self.inner, &mut board, goal_id)?;
        if ws.is_empty() { ws = updated.workspace_id.clone(); }
        drop(board);
        archive_goal_worktrees(repo_root, goal_id, WorktreeRecordState::CancelledRetained, "cancelled_by_user")?;
        self.inner.budgets.clear_goal(goal_id);
        self.inner.prune_transcript_if_idle(goal_id);
        if let Some(pid) = killed_pid {
            super::budget_tracker::flush_usage_state(&db, goal_id, &pid)?;
        }
        let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let rec = board
            .get_goal(goal_id)
            .map_err(map_board_err)?
            .unwrap_or(updated);
        let view = super::session_meta::goal_view_with_meta(&board, rec, None)?;
        self.inner.emit(KernelNotice::GoalUpdated {
            workspace_id: ws,
            payload: view.clone(),
        });
        Ok(view)
    }

    /// 关闭单个工作区时停止所属活跃 Root 进程树、吊销令牌并回收对应 Transcript 通道。
    pub fn close_workspace(&self, workspace_id: &str) {
        self.invalidate_workspace_reconcile(workspace_id);
        self.inner.policy_approvals.cancel_workspace(workspace_id);
        self.inner
            .children
            .kill_workspace_children(&self.inner.tokens, workspace_id);
        let snapshot: Vec<(GoalId, Arc<Mutex<LiveRoot>>)> = {
            let roots = self.inner.roots.lock().unwrap_or_else(|e| e.into_inner());
            roots
                .iter()
                .map(|(gid, arc)| (gid.clone(), Arc::clone(arc)))
                .collect()
        };
        let mut victims = Vec::new();
        for (gid, arc) in snapshot {
            let matches = arc
                .lock()
                .ok()
                .is_some_and(|live| live.config.workspace_id == workspace_id);
            if !matches {
                continue;
            }
            let removed = {
                let mut roots = self.inner.roots.lock().unwrap_or_else(|e| e.into_inner());
                match roots.get(&gid) {
                    Some(cur) if Arc::ptr_eq(cur, &arc) => roots.remove(&gid),
                    _ => None,
                }
            };
            if let Some(removed_arc) = removed {
                victims.push((gid, removed_arc));
            }
        }
        self.inner.boards.evict(workspace_id);
        let mut tx_guard = self
            .inner
            .transcripts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for (gid, arc) in victims {
            tx_guard.remove(&gid);
            if let Ok(mut live) = arc.lock() {
                self.inner.tokens.revoke_process(&live.process_id);
                live.kill_tree();
                live.config
                    .terminals
                    .mark_process_channel_ended(live.process_id.as_safe_id());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{
        CapMask, ContextMode, IsolationMode, PermissionMode, ProcessId, ProcessKind, TranscriptKind,
    };
    use lockbay_store::Blackboard;
    use lockbay_store::{NewGoal, NewProcess, usage::Limits};
    use std::path::PathBuf;
    use tempfile::tempdir;

    fn test_config(
        repo_root: &Path,
        goal_id: &GoalId,
        preset_id: &str,
        custom_cmd: Option<&str>,
        max_turns: u32,
    ) -> super::super::root_guard::RootConfig {
        use super::super::paths::PathScope;
        use super::super::policy_gate::{PolicyContext, PolicyGate};
        let gate = PolicyGate::new(PolicyContext {
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            scope: PathScope::new(repo_root, vec![]).unwrap_or_else(|_| unreachable!()),
        })
        .unwrap_or_else(|_| unreachable!());
        super::super::root_guard::RootConfig {
            workspace_id: "ws-bee2".into(),
            repo_root: repo_root.to_path_buf(),
            db_path: repo_root.join(".harness/blackboard.db"),
            goal_id: goal_id.clone(),
            prompt: "p".into(),
            preset_id: preset_id.into(),
            model_name: None,
            reasoning_effort: None,
            custom_cmd: custom_cmd.map(str::to_owned),
            isolation_mode: IsolationMode::SharedReadWrite,
            permission_mode: PermissionMode::Auto,
            skills_index_path: repo_root.join("skills.json"),
            max_turns,
            context_threshold_pct: 80,
            terminals: crate::manual::Terminals::default(),
            policy_gate: gate,
            max_exec_ms: None,
        }
    }

    fn seed_goal(repo: &Path) -> (AgentOsKernel, GoalId, ProcessId, PathBuf) {
        let data = repo.parent().unwrap_or(repo).join("data");
        let _ = std::fs::create_dir_all(repo);
        let _ = std::fs::create_dir_all(&data);
        let kernel = AgentOsKernel::new(data, 0, None);
        let db = db_path(repo).unwrap_or_else(|_| unreachable!());
        let mut board = Blackboard::new(&db).unwrap_or_else(|_| unreachable!());
        let gid: GoalId = "goal-bee2msg1".parse().unwrap_or_else(|_| unreachable!());
        let pid: ProcessId = "proc-bee2msg1".parse().unwrap_or_else(|_| unreachable!());
        let _ = board.create_goal(&NewGoal {
            goal_id: gid.clone(),
            workspace_id: "ws-bee2".into(),
            title: "T".into(),
            prompt: "P".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: Limits::default(),
        });
        let _ = board.create_process(&NewProcess {
            process_id: pid.clone(),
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
        });
        (kernel, gid, pid, db)
    }

    fn install_live(
        kernel: &AgentOsKernel,
        gid: &GoalId,
        pid: &ProcessId,
        config: super::super::root_guard::RootConfig,
        state_turns: (super::super::exec_handle::RootState, u32),
    ) -> Arc<Mutex<LiveRoot>> {
        use super::super::child_proc::ExecClock;
        use super::super::exec_handle::RootState;
        let (state, turns) = state_turns;
        let arc = Arc::new(Mutex::new(LiveRoot {
            process_id: pid.clone(),
            generation: 1,
            turns,
            config,
            cancel: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            clock: ExecClock::start_running(),
            stdin: None,
            state,
            exec_seq: 1,
            cwd: PathBuf::new(),
            single_turn: state == RootState::IdleForTurn,
            launcher: None,
            on_running: None,
            exec: None,
        }));
        kernel
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(gid.clone(), Arc::clone(&arc));
        arc
    }

    #[test]
    fn busy_turn_scoped_root_at_max_turns_returns_conflict_without_handoff() {
        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let repo = temp.path().join("repo");
        let (kernel, gid, pid, db) = seed_goal(&repo);
        let cfg = test_config(&repo, &gid, "claude", None, 2);
        let arc = install_live(
            &kernel,
            &gid,
            &pid,
            cfg,
            (super::super::exec_handle::RootState::Running, 2),
        );
        let err = kernel.send_goal_message(
            &repo,
            &gid,
            GoalMessageRequest {
                content: "busy".into(),
            },
        );
        assert!(matches!(err, Err(E::Conflict(_))), "{err:?}");
        let live = arc.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(live.turns, 2);
        assert_eq!(live.state, super::super::exec_handle::RootState::Running);
        assert_eq!(live.generation, 1);
        drop(live);
        let board = Blackboard::new(&db).unwrap_or_else(|_| unreachable!());
        let events = board.list_transcript_after(&gid, 0, 50).unwrap_or_default();
        assert!(
            events.is_empty(),
            "busy rejection must not write transcript: {events:?}"
        );
        assert!(
            board
                .list_goal_handoffs(&gid)
                .unwrap_or_default()
                .is_empty()
        );
    }

    #[test]
    fn failed_start_turn_delivery_leaves_no_false_user_message() {
        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let repo = temp.path().join("repo");
        let (kernel, gid, pid, db) = seed_goal(&repo);
        let cfg = test_config(
            &repo,
            &gid,
            "custom",
            Some("lockbay-nonexistent-cmd-xyz"),
            4,
        );
        let arc = install_live(
            &kernel,
            &gid,
            &pid,
            cfg,
            (super::super::exec_handle::RootState::IdleForTurn, 1),
        );
        let err = kernel.send_goal_message(
            &repo,
            &gid,
            GoalMessageRequest {
                content: "must-not-persist".into(),
            },
        );
        assert!(err.is_err(), "unavailable program must fail delivery");
        let live = arc.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(
            live.state,
            super::super::exec_handle::RootState::IdleForTurn
        );
        assert_eq!(live.turns, 1);
        drop(live);
        let board = Blackboard::new(&db).unwrap_or_else(|_| unreachable!());
        let events = board.list_transcript_after(&gid, 0, 50).unwrap_or_default();
        assert!(
            events.is_empty(),
            "failed delivery must not leave user_message: {events:?}"
        );
        let _ = TranscriptKind::Status;
    }

    #[test]
    fn status_note_is_written_only_after_successful_delivery() {
        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let repo = temp.path().join("repo");
        let (kernel, gid, pid, db) = seed_goal(&repo);
        let note = |payload: serde_json::Value| StatusNote {
            db: &db,
            goal_id: &gid,
            proc_id: &pid,
            payload,
        };
        let failed = deliver_then_status(
            &kernel.inner,
            note(json!({ "event": "user_message", "content": "lost" })),
            || Err(E::Io(std::io::Error::other("broken pipe"))),
        );
        assert!(failed.is_err());
        let board = Blackboard::new(&db).unwrap_or_else(|_| unreachable!());
        assert!(
            board
                .list_transcript_after(&gid, 0, 50)
                .unwrap_or_default()
                .is_empty()
        );
        deliver_then_status(
            &kernel.inner,
            note(json!({ "event": "user_message", "content": "kept" })),
            || Ok(()),
        )
        .unwrap_or_else(|_| unreachable!());
        let events = board.list_transcript_after(&gid, 0, 50).unwrap_or_default();
        assert_eq!(events.len(), 1);
        assert!(events[0].payload_json.contains("kept"));
    }
}
