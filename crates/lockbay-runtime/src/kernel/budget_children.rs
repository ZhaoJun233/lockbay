use super::{
    budget_tracker::flush_usage_state,
    handoff::{reap_in_db, record_status_event},
    review_bundle::remove_review_bundle,
    service::KernelInner,
    worktree_archive::{RetainRequest, effective_ttl_ms, now_utc_rfc3339, retain_worktree_once},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_core::{GoalId, ProcessId, ProcessState};
use lockbay_store::{Blackboard, WorktreeRecordState};
use serde_json::json;
use std::{collections::HashSet, path::Path, sync::Arc};

pub(super) fn kill_over_budget_children(
    inner: &Arc<KernelInner>,
    repo_root: &Path,
    db: &Path,
) -> Result<(HashSet<GoalId>, usize)> {
    let mut kills = 0usize;
    let mut active_goals = HashSet::new();
    for arc in inner.children.all_handles() {
        let expired = {
            let c = arc
                .lock()
                .map_err(|_| E::Conflict("child lock poisoned".into()))?;
            if c.db_path != db {
                continue;
            }
            active_goals.insert(c.goal_id.clone());
            c.max_exec_ms
                .filter(|&limit| c.clock.elapsed_ms() >= limit)
                .map(|_| {
                    (
                        c.process_id.clone(),
                        c.goal_id.clone(),
                        c.workspace_id.clone(),
                    )
                })
        };
        if let Some((pid, gid, ws)) = expired
            && let Some(removed) = inner.children.remove(&pid)
        {
            let elapsed = {
                let mut c = removed
                    .lock()
                    .map_err(|_| E::Conflict("child lock poisoned".into()))?;
                let ms = c.clock.elapsed_ms();
                c.kill_tree();
                ms
            };
            inner.budgets.add_retired_ms(&gid, elapsed);
            inner.tokens.revoke_process(&pid);
            flush_usage_state(db, &gid, &pid)?;
            reap_victim(inner, db, &ws, &pid, "Child execution time budget exceeded")?;
            remove_review_bundle(repo_root, &gid, &pid);
            record_status_event(
                inner,
                db,
                &gid,
                &pid,
                json!({ "event": "child_budget_exceeded", "process_id": pid.as_str() }),
            );
            inner.children.notify_changed();
            kills += 1;
        }
    }
    Ok((active_goals, kills))
}

pub(super) fn mark_victim_failed(
    inner: &Arc<KernelInner>,
    db: &Path,
    ws_id: &str,
    pid: &ProcessId,
    summary: &str,
) -> Result<bool> {
    inner.with_board(db, |board| {
        super::control_events::cancel_open_asks(inner, board, ws_id, pid)?;
        super::reap::mark_failed_in_db(
            inner,
            board,
            ws_id,
            pid,
            (ProcessState::Failed, summary.to_owned()),
        )
    })
}

fn reap_victim(
    inner: &Arc<KernelInner>,
    db: &Path,
    ws: &str,
    pid: &ProcessId,
    summary: &str,
) -> Result<()> {
    inner.with_board(db, |board| {
        super::control_events::cancel_open_asks(inner, board, ws, pid)?;
        reap_in_db(
            inner,
            board,
            ws,
            pid,
            (ProcessState::Failed, summary.to_owned()),
        )?;
        retain_active_worktree(
            board,
            ws,
            pid,
            WorktreeRecordState::FailedRetained,
            "budget_exceeded",
        )
    })
}

/// 进程落终态后按进程状态即时归档仍处于准备/运行态的 Worktree 台账。
pub(super) fn retain_reaped_worktree(
    board: &Blackboard,
    workspace_id: &str,
    proc_id: &ProcessId,
    proc_state: ProcessState,
    reason: &str,
) -> Result<()> {
    let state = if proc_state == ProcessState::Cancelled {
        WorktreeRecordState::CancelledRetained
    } else {
        WorktreeRecordState::FailedRetained
    };
    retain_active_worktree(board, workspace_id, proc_id, state, reason)
}

/// Root 异常收尾后即时以 CrashRetained 归档仍活跃的 Worktree。
pub(super) fn retain_crash_worktree(
    board: &Blackboard,
    workspace_id: &str,
    proc_id: &ProcessId,
    reason: &str,
) -> Result<()> {
    retain_active_worktree(
        board,
        workspace_id,
        proc_id,
        WorktreeRecordState::CrashRetained,
        reason,
    )
}

fn retain_active_worktree(
    board: &Blackboard,
    workspace_id: &str,
    proc_id: &ProcessId,
    state: WorktreeRecordState,
    reason: &str,
) -> Result<()> {
    let Some(proc) = board.get_process(proc_id).map_err(map_board_err)? else {
        return Ok(());
    };
    if proc.worktree_path.is_none() {
        return Ok(());
    }
    if let Some(record) = board
        .get_worktree_record(workspace_id, proc_id.as_str())
        .map_err(map_board_err)?
        && !matches!(
            record.state,
            WorktreeRecordState::Prepared | WorktreeRecordState::Running
        )
    {
        return Ok(());
    }
    let now = now_utc_rfc3339()?;
    retain_worktree_once(
        board,
        &RetainRequest {
            workspace_id,
            worktree_id: proc_id.as_str(),
            state,
            now_rfc3339: &now,
            ttl_ms: effective_ttl_ms()?,
            reason,
            last_error: None,
        },
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        child_proc::{ExecClock, LiveChild},
        exec_lifecycle::{ExecRecordGuard, ExecTarget},
        runner::{ExecutionRunner, SpawnSpec, in_memory::InMemoryRunner},
        service::AgentOsKernel,
        worktree_archive::{
            PreparedWorktreeSpec, WorktreeKey, mark_worktree_running, record_prepared_worktree,
        },
    };
    use lockbay_core::{CapMask, ContextMode, IsolationMode, PermissionMode, ProcessKind};
    use lockbay_store::{NewGoal, NewProcess, ProcessStatePatch};
    use std::sync::{Mutex, atomic::AtomicBool};

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn budget_kill_archives_running_worktree_immediately() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        let data = root.join("data");
        std::fs::create_dir_all(&data)?;
        let db = root.join(".harness/blackboard.db");
        let ws = lockbay_core::WorkspaceId::for_resolved_root(&root.to_string_lossy()).to_string();
        let gid: GoalId = "goal-budget-ttl".parse()?;
        let pid: ProcessId = "proc-budget1".parse()?;
        let parent: ProcessId = "proc-budget-parent".parse()?;
        let wt_path = root.join(".lockbay/worktrees").join(pid.as_str());
        std::fs::create_dir_all(&wt_path)?;
        {
            let mut board = Blackboard::new(&db)?;
            board.create_goal(&NewGoal {
                goal_id: gid.clone(),
                workspace_id: ws.clone(),
                title: "Budget".into(),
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
            record_prepared_worktree(
                &board,
                &PreparedWorktreeSpec {
                    workspace_id: &ws,
                    worktree_id: pid.as_str(),
                    process_id: Some(pid.as_str()),
                    goal_id: Some(gid.as_str()),
                    generation: Some(1),
                    branch: Some("lockbay/proc-budget1"),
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
        let kernel = AgentOsKernel::new(data, 0, None);
        let runner = InMemoryRunner::new();
        let exec = runner.spawn(SpawnSpec {
            program: Path::new("mock").to_path_buf(),
            argv: vec![],
            cwd: root.clone(),
            env: vec![],
            extra_env: vec![],
            proc_token: None,
            process_id: pid.to_string(),
            raw_tail: None,
            same_package_dir: None,
        })?;
        let record = ExecRecordGuard::new(
            &kernel.inner,
            ExecTarget {
                workspace_id: ws.clone(),
                db_path: db.clone(),
                process_id: pid.clone(),
                generation: 1,
                exec_seq: 1,
            },
        );
        let live = LiveChild {
            process_id: pid.clone(),
            goal_id: gid.clone(),
            workspace_id: ws.clone(),
            db_path: db.clone(),
            cancel: Arc::new(AtomicBool::new(false)),
            clock: ExecClock::start_running(),
            max_exec_ms: Some(0),
            stdin: None,
            handle: exec,
            record,
        };
        kernel
            .inner
            .children
            .insert(pid.clone(), Arc::new(Mutex::new(live)));
        let (_active, kills) = kill_over_budget_children(&kernel.inner, &root, &db)?;
        assert_eq!(kills, 1);
        let snapshot = Blackboard::read_snapshot(&db)?;
        let proc_rec = snapshot
            .get_process(&pid)?
            .ok_or("process record missing")?;
        assert_eq!(proc_rec.state, ProcessState::Reaped);
        let retained = snapshot
            .get_worktree_record(&ws, pid.as_str())?
            .ok_or("worktree record missing")?;
        assert_eq!(retained.state, WorktreeRecordState::FailedRetained);
        assert_eq!(retained.reason.as_deref(), Some("budget_exceeded"));
        assert!(retained.retained_at.is_some() && retained.expires_at.is_some());
        Ok(())
    }
}
