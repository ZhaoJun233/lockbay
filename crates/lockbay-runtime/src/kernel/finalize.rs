use super::{
    gc_worktree::workspace_matches, root_guard::RootConfig, rpc_wire::KernelNotice,
    service::KernelInner, worktree_archive::archive_goal_worktrees,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_core::GoalId;
use std::sync::Arc;

/// Root 耗尽最大交接代数后，先核验归属并持久化终态，再强杀活跃子进程、清理 Worktree/预算/运行态。
pub(super) fn terminate_exhausted_goal(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    goal_id: &GoalId,
) -> Result<()> {
    let lock = inner.coord.cleanup_lock(goal_id);
    let _guard = lock
        .lock()
        .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
    let mut board = crate::kernel::board_pool::checkout(&cfg.db_path).map_err(map_board_err)?;
    let current = board
        .get_goal(goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(goal_id.to_string()))?;
    if !workspace_matches(&cfg.repo_root, &cfg.workspace_id)?
        || !workspace_matches(&cfg.repo_root, &current.workspace_id)?
    {
        return Err(E::Conflict(format!("workspace mismatch: {goal_id}")));
    }
    let failed = super::control_events::fail_goal_with_session_meta(
        inner,
        &mut board,
        goal_id,
        "transient_process_crash",
        true,
    )?;
    let view = super::session_meta::goal_view_with_meta(&board, failed, None)?;
    drop(board);
    inner.children.cancel_goal_children(inner, goal_id)?;
    inner.tokens.revoke_goal(goal_id);
    inner.emit(KernelNotice::GoalUpdated {
        workspace_id: cfg.workspace_id.clone(),
        payload: view,
    });
    archive_goal_worktrees(
        &cfg.repo_root,
        goal_id,
        lockbay_store::WorktreeRecordState::CrashRetained,
        "exhausted_goal",
    )?;
    inner.budgets.clear_goal(goal_id);
    inner.prune_transcript_if_idle(goal_id);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        paths::PathScope,
        policy_gate::{PolicyContext, PolicyGate},
        service::AgentOsKernel,
    };
    use lockbay_core::{CapMask, IsolationMode, PermissionMode, ProcessKind};
    use std::path::Path;

    fn config(root: &Path, db: &Path, goal: GoalId, ws: String) -> RootConfig {
        let scope = PathScope::new(root, vec![]).unwrap_or_else(|_| unreachable!());
        RootConfig {
            goal_id: goal,
            workspace_id: ws,
            repo_root: root.to_path_buf(),
            db_path: db.to_path_buf(),
            prompt: "t".into(),
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            custom_cmd: None,
            isolation_mode: IsolationMode::Worktree,
            permission_mode: PermissionMode::Auto,
            skills_index_path: root.join("index"),
            max_turns: 4,
            context_threshold_pct: 80,
            terminals: Default::default(),
            max_exec_ms: Some(10),
            policy_gate: PolicyGate::new(PolicyContext {
                kind: ProcessKind::Root,
                cap_mask: CapMask::for_kind(ProcessKind::Root),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::Worktree,
                scope,
            })
            .unwrap_or_else(|_| unreachable!()),
        }
    }

    #[test]
    fn exhausted_goal_finalize_failure_preserves_runtime_and_budget()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        std::fs::create_dir_all(root.join("data"))?;
        let db = root.join(".harness/blackboard.db");
        let ws =
            lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string();
        let gid: GoalId = "goal-1".parse()?;
        let mut board = lockbay_store::Blackboard::new(&db)?;
        board.create_goal(&lockbay_store::NewGoal {
            goal_id: gid.clone(),
            workspace_id: ws.clone(),
            title: "t".into(),
            prompt: "p".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: lockbay_store::usage::Limits::default(),
        })?;
        drop(board);
        let runtime = root.join(".lockbay/runtime").join(gid.as_str());
        std::fs::create_dir_all(&runtime)?;
        std::fs::write(runtime.join("r1"), "keep")?;
        let conn = rusqlite::Connection::open(&db)?;
        conn.execute_batch(
            "CREATE TRIGGER r1_stop BEFORE UPDATE OF state ON goals BEGIN SELECT RAISE(ABORT,'r1 stop'); END;",
        )?;
        let kernel = AgentOsKernel::new(root.join("data"), 0, None);
        kernel
            .inner
            .budgets
            .set_goal_exec_limit(gid.clone(), Some(10));
        let cfg = config(&root, &db, gid.clone(), ws);
        let error = terminate_exhausted_goal(&kernel.inner, &cfg, &gid)
            .err()
            .ok_or("expected terminal persistence failure")?;
        assert!(error.to_string().contains("r1 stop"), "{error}");
        let state: String =
            conn.query_row("SELECT state FROM goals WHERE goal_id='goal-1';", [], |r| {
                r.get(0)
            })?;
        assert_eq!(state, "ACTIVE");
        assert!(
            runtime.join("r1").exists(),
            "runtime must be preserved when finalize fails"
        );
        assert_eq!(
            kernel.inner.budgets.goal_exec_limit(&gid),
            Some(10),
            "budget must not be cleared"
        );
        Ok(())
    }
    #[test]
    fn finalize_retries_metadata_persistence_before_cleanup()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        std::fs::create_dir_all(root.join("data"))?;
        let db = root.join(".harness/blackboard.db");
        let ws =
            lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string();
        let gid: GoalId = "goal-1".parse()?;
        let mut board = lockbay_store::Blackboard::new(&db)?;
        board.create_goal(&lockbay_store::NewGoal {
            goal_id: gid.clone(),
            workspace_id: ws.clone(),
            title: "t".into(),
            prompt: "p".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: lockbay_store::usage::Limits::default(),
        })?;
        drop(board);
        let runtime = root.join(".lockbay/runtime").join(gid.as_str());
        std::fs::create_dir_all(&runtime)?;
        let marker = runtime.join("r1");
        std::fs::write(&marker, "keep")?;
        let conn = rusqlite::Connection::open(&db)?;
        conn.execute_batch(
            "CREATE TRIGGER meta_stop BEFORE INSERT ON agent_session_meta BEGIN SELECT RAISE(ABORT,'meta stop'); END;",
        )?;
        let kernel = AgentOsKernel::new(root.join("data"), 0, None);
        kernel
            .inner
            .budgets
            .set_goal_exec_limit(gid.clone(), Some(10));
        let cfg = config(&root, &db, gid.clone(), ws);
        assert!(terminate_exhausted_goal(&kernel.inner, &cfg, &gid).is_err());
        assert!(marker.exists());
        assert_eq!(kernel.inner.budgets.goal_exec_limit(&gid), Some(10));
        let state: String = conn.query_row("SELECT state FROM goals;", [], |r| r.get(0))?;
        assert_eq!(state, "ACTIVE");
        assert!(terminate_exhausted_goal(&kernel.inner, &cfg, &gid).is_err());
        assert!(marker.exists());
        assert_eq!(kernel.inner.budgets.goal_exec_limit(&gid), Some(10));
        conn.execute_batch("DROP TRIGGER meta_stop")?;
        terminate_exhausted_goal(&kernel.inner, &cfg, &gid)?;
        assert!(!marker.exists());
        assert_eq!(kernel.inner.budgets.goal_exec_limit(&gid), None);
        let metas: i64 =
            conn.query_row("SELECT count(*) FROM agent_session_meta;", [], |r| r.get(0))?;
        assert_eq!(metas, 1);
        Ok(())
    }
}
