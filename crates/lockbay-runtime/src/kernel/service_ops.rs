use super::{
    rpc_wire::{
        ProcessLogView, ProcessReviewView, ProcessUsageView, ReapRequest, TranscriptEventView,
    },
    service::AgentOsKernel,
    token::ProcessTokenRegistry,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    mcp_hub::McpHub,
    skills::{SkillDocument, SkillIndex, SkillRegistry},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{GoalId, ProcessId};
use std::{path::Path, sync::Arc};
use tokio::sync::broadcast;

impl AgentOsKernel {
    pub fn tokens(&self) -> Arc<ProcessTokenRegistry> {
        Arc::clone(&self.inner.tokens)
    }

    pub fn mcp_hub(&self) -> Arc<McpHub> {
        Arc::clone(&self.inner.mcp_hub)
    }

    pub fn list_processes(&self, repo_root: &Path, goal_id: &GoalId) -> Result<Vec<ProcessView>> {
        let db = db_path(repo_root)?;
        if !db.try_exists()? {
            return Err(E::Missing(format!("Goal not found: {goal_id}")));
        }
        let board = lockbay_store::Blackboard::read_snapshot(&db)
            .map_err(|e| E::Io(std::io::Error::other(e)))?;
        let rows = board.list_processes(goal_id).map_err(map_board_err)?;
        Ok(rows.into_iter().map(ProcessView::from).collect())
    }

    pub fn list_transcript_after(
        &self,
        repo_root: &Path,
        goal_id: &GoalId,
        after_seq: i64,
        limit: u32,
    ) -> Result<Vec<TranscriptEventView>> {
        let db = db_path(repo_root)?;
        if !db.try_exists()? {
            return Err(E::Missing(format!("Goal not found: {goal_id}")));
        }
        let board = lockbay_store::Blackboard::read_snapshot(&db)
            .map_err(|e| E::Io(std::io::Error::other(e)))?;
        let rows = board
            .list_transcript_after(goal_id, after_seq, limit)
            .map_err(map_board_err)?;
        Ok(rows.into_iter().map(TranscriptEventView::from).collect())
    }

    pub fn subscribe_transcript(
        &self,
        goal_id: &GoalId,
    ) -> broadcast::Receiver<TranscriptEventView> {
        self.inner.transcript_tx(goal_id).subscribe()
    }
}
impl AgentOsKernel {
    pub fn process_log(
        &self,
        repo_root: &Path,
        terminals: &Terminals,
        process_id: &ProcessId,
    ) -> Result<ProcessLogView> {
        super::service_phase5::read_process_log(&self.inner, repo_root, terminals, process_id)
    }

    pub fn process_review(
        &self,
        repo_root: &Path,
        terminals: &Terminals,
        process_id: &ProcessId,
    ) -> Result<ProcessReviewView> {
        super::service_phase5::read_process_review(&self.inner, repo_root, terminals, process_id)
    }

    pub fn process_usage(
        &self,
        repo_root: &Path,
        process_id: &ProcessId,
    ) -> Result<ProcessUsageView> {
        let db = db_path(repo_root)?;
        if !db.try_exists()? {
            return Err(E::Missing(format!("Process not found: {process_id}")));
        }
        let board = lockbay_store::Blackboard::read_snapshot(&db)
            .map_err(|e| E::Io(std::io::Error::other(e)))?;
        let proc = board
            .get_process(process_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Process not found: {process_id}")))?;
        let usage = board
            .process_usage_report(process_id)
            .map_err(map_board_err)?;
        Ok(ProcessUsageView::from_process(&proc, usage))
    }

    pub fn reap_process(
        &self,
        repo_root: &Path,
        process_id: &ProcessId,
        req: ReapRequest,
    ) -> Result<ProcessView> {
        super::control_events::reap_process(self, repo_root, process_id, req)
    }

    pub fn shutdown(&self) {
        self.inner.policy_approvals.cancel_all();
        self.inner.children.kill_all(&self.inner.tokens);
        let drained: Vec<_> = self
            .inner
            .roots
            .lock()
            .map(|mut guard| guard.drain().map(|(_, v)| v).collect())
            .unwrap_or_default();
        for live in drained {
            if let Ok(mut guard) = live.lock() {
                self.inner.tokens.revoke_process(&guard.process_id);
                guard.kill_tree();
                guard
                    .config
                    .terminals
                    .mark_process_channel_ended(guard.process_id.as_safe_id());
            }
        }
        self.inner.mcp_hub.shutdown();
    }
}

impl AgentOsKernel {
    pub fn skills_index(&self, repo_root: &Path) -> Result<SkillIndex> {
        let reg = SkillRegistry::load(&self.inner.data_dir, Some(repo_root))
            .map_err(|err| E::Invalid(err.to_string()))?;
        Ok(reg.index())
    }

    pub fn read_skill(&self, repo_root: &Path, skill_id: &str) -> Result<SkillDocument> {
        let reg = SkillRegistry::load(&self.inner.data_dir, Some(repo_root))
            .map_err(|err| E::Invalid(err.to_string()))?;
        reg.read_skill(skill_id).cloned().map_err(|err| match err {
            crate::skills::SkillError::NotFound(m) => E::Missing(m),
            other => E::Invalid(other.to_string()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::ProcessState;
    use lockbay_store::Blackboard;

    #[test]
    fn read_queries_do_not_create_or_upgrade_workspace_database()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        let kernel = AgentOsKernel::new(dir.path().join("data"), 0, None);
        let id: GoalId = "goal-1".parse()?;
        let ws =
            lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string();
        let result = kernel.list_processes(&root, &id);
        assert!(result.is_err());
        assert!(
            !crate::tasks::logs::db_path(&root)?.exists(),
            "missing db must not be created by reads"
        );
        let db = crate::tasks::logs::db_path(&root)?;
        drop(Blackboard::new(&db)?);
        let conn = rusqlite::Connection::open(&db)?;
        conn.execute_batch("PRAGMA user_version=0;")?;
        let goals = kernel.list_goals(&ws, &root)?;
        assert!(goals.is_empty());
        let version: i32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        assert_eq!(version, 0, "read query must not upgrade old database");
        Ok(())
    }

    #[test]
    fn reap_process_archives_active_worktree_without_overwriting_protected_states()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use crate::kernel::worktree_archive::{
            PreparedWorktreeSpec, RetainRequest, UnresolvedSpec, WorktreeKey,
            mark_worktree_running, mark_worktree_unresolved, record_prepared_worktree,
            retain_worktree_once,
        };
        use lockbay_core::{CapMask, ContextMode, IsolationMode, PermissionMode, ProcessKind};
        use lockbay_store::{NewGoal, NewProcess, ProcessStatePatch, WorktreeRecordState};
        for case in ["running", "retained", "unresolved"] {
            let dir = tempfile::tempdir()?;
            let root = dunce::canonicalize(dir.path())?;
            let data = dir.path().join("data");
            let db = crate::tasks::logs::db_path(&root)?;
            let ws = lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?)
                .to_string();
            let gid: GoalId = "goal-reap1".parse()?;
            let pid: ProcessId = "proc-reap1".parse()?;
            let parent: ProcessId = "proc-reap-parent".parse()?;
            let wt_path = root.join(".lockbay/worktrees").join(pid.as_str());
            std::fs::create_dir_all(&wt_path)?;
            {
                let mut board = Blackboard::new(&db)?;
                board.create_goal(&NewGoal {
                    goal_id: gid.clone(),
                    workspace_id: ws.clone(),
                    title: "Reap".into(),
                    prompt: "p".into(),
                    permission_mode: PermissionMode::Auto,
                    isolation_mode: IsolationMode::Worktree,
                    model_name: None,
                    reasoning_effort: None,
                    reference_dirs: vec![],
                    usage_limits: lockbay_store::usage::Limits::default(),
                })?;
                board.create_process(&NewProcess {
                    process_id: parent.clone(),
                    goal_id: gid.clone(),
                    parent_id: None,
                    kind: ProcessKind::Root,
                    isolation_mode: IsolationMode::Worktree,
                    context_mode: ContextMode::Persistent,
                    cap_mask: CapMask::for_kind(ProcessKind::Root),
                    depth: 0,
                    generation: 1,
                    preset_id: "custom".into(),
                    model_name: None,
                    reasoning_effort: None,
                    worktree_path: None,
                })?;
                board.create_process(&NewProcess {
                    process_id: pid.clone(),
                    goal_id: gid.clone(),
                    parent_id: Some(parent.clone()),
                    kind: ProcessKind::Worker,
                    isolation_mode: IsolationMode::Worktree,
                    context_mode: ContextMode::Inherit,
                    cap_mask: CapMask::for_kind(ProcessKind::Worker),
                    depth: 1,
                    generation: 1,
                    preset_id: "custom".into(),
                    model_name: None,
                    reasoning_effort: None,
                    worktree_path: Some(wt_path.display().to_string()),
                })?;
                board.update_process_state(
                    &pid,
                    &ProcessStatePatch {
                        next_state: ProcessState::Running,
                        worktree_path: None,
                        snapshot_commit: None,
                        exit_summary: None,
                    },
                )?;
            }
            {
                let board = crate::kernel::board_pool::checkout(&db)?;
                match case {
                    "running" => {
                        record_prepared_worktree(
                            &board,
                            &PreparedWorktreeSpec {
                                workspace_id: &ws,
                                worktree_id: pid.as_str(),
                                process_id: Some(pid.as_str()),
                                goal_id: Some(gid.as_str()),
                                generation: Some(1),
                                branch: Some("lockbay/proc-reap1"),
                                base_oid: None,
                                now_rfc3339: "2026-01-01T00:00:00Z",
                            },
                        )?;
                        mark_worktree_running(
                            &board,
                            WorktreeKey {
                                workspace_id: &ws,
                                worktree_id: pid.as_str(),
                            },
                            "2026-01-01T00:00:01Z",
                        )?;
                    }
                    "retained" => {
                        retain_worktree_once(
                            &board,
                            &RetainRequest {
                                workspace_id: &ws,
                                worktree_id: pid.as_str(),
                                state: WorktreeRecordState::FailedRetained,
                                now_rfc3339: "2026-01-01T00:00:00.000Z",
                                ttl_ms: 1_000,
                                reason: "pre",
                                last_error: None,
                            },
                        )?;
                    }
                    _ => {
                        mark_worktree_unresolved(
                            &board,
                            &UnresolvedSpec {
                                workspace_id: &ws,
                                worktree_id: pid.as_str(),
                                branch: "lockbay/proc-reap1",
                                reason: "fixture",
                                now_rfc3339: "2026-01-01T00:00:00Z",
                            },
                        )?;
                    }
                }
            }
            let kernel = AgentOsKernel::new(data, 0, None);
            let view = kernel.reap_process(
                &root,
                &pid,
                ReapRequest {
                    exit_summary: None,
                    failed: true,
                },
            )?;
            assert_eq!(view.state, "REAPED", "{case}");
            let snapshot = Blackboard::read_snapshot(&db)?;
            let record = snapshot
                .get_worktree_record(&ws, pid.as_str())?
                .ok_or("worktree record missing")?;
            match case {
                "running" => {
                    assert_eq!(record.state, WorktreeRecordState::FailedRetained);
                    assert_eq!(record.reason.as_deref(), Some("reaped_via_kernel"));
                    assert!(record.retained_at.is_some() && record.expires_at.is_some());
                }
                "retained" => {
                    assert_eq!(
                        record.retained_at.as_deref(),
                        Some("2026-01-01T00:00:00.000Z")
                    );
                    assert_eq!(
                        record.expires_at.as_deref(),
                        Some("2026-01-01T00:00:01.000Z")
                    );
                    assert_eq!(record.reason.as_deref(), Some("pre"));
                }
                _ => {
                    assert_eq!(record.state, WorktreeRecordState::Unresolved);
                    assert!(record.retained_at.is_none());
                }
            }
        }
        Ok(())
    }
}
