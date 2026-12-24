use super::{
    runner::{
        ExecIdentityKey, OsProcessIdentityVerifier, ProcessIdentityVerifier, ReconcileContext,
        ReconcileRunState, reconcile_workspace_execs,
    },
    service::AgentOsKernel,
    worktree_archive::effective_ttl_ms,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use std::{collections::HashSet, path::Path, time::Duration};

impl AgentOsKernel {
    /// 按 `(workspace_id, lease_gen)` 单次执行 `process_execs` 对账 + 启动期工作树保守对账。
    pub fn reconcile_workspace_once(
        &self,
        workspace_id: &str,
        lease_gen: u64,
        repo_root: &Path,
    ) -> Result<ReconcileRunState> {
        let verifier = OsProcessIdentityVerifier::new();
        self.reconcile_workspace_with_verifier(workspace_id, lease_gen, repo_root, &verifier)
    }

    /// 可注入 `ProcessIdentityVerifier` 的单测入口；生产入口委托本方法。
    pub fn reconcile_workspace_with_verifier(
        &self,
        workspace_id: &str,
        lease_gen: u64,
        repo_root: &Path,
        verifier: &dyn ProcessIdentityVerifier,
    ) -> Result<ReconcileRunState> {
        self.inner
            .bind_workspace_lease(workspace_id, lease_gen, repo_root)?;
        let gate = std::sync::Arc::clone(&self.inner.reconcile_gate);
        gate.reconcile_once(workspace_id, lease_gen, || {
            self.reconcile_body(workspace_id, repo_root, verifier)
        })
    }

    /// `spawn`/GC/Teardown 前置门禁：正在对账则阻塞等待，未对账按合法租约单次对账，失败显式报错。
    pub fn ensure_workspace_reconciled(
        &self,
        workspace_id: &str,
        lease_gen: u64,
        repo_root: &Path,
    ) -> Result<()> {
        self.reconcile_workspace_once(workspace_id, lease_gen, repo_root)
            .map(|_| ())
    }

    /// 工作区关闭或租约切代时清理旧对账槽位与租约代次。
    pub fn invalidate_workspace_reconcile(&self, workspace_id: &str) {
        self.inner.clear_workspace_lease(workspace_id);
        self.inner.reconcile_gate.invalidate(workspace_id);
    }

    /// 汇总当前实例仍在执行的 Root/Child 执行键，防止对账误杀活句柄。
    pub fn live_exec_keys(&self) -> Result<HashSet<ExecIdentityKey>> {
        self.inner.live_exec_keys()
    }

    fn reconcile_body(
        &self,
        workspace_id: &str,
        repo_root: &Path,
        verifier: &dyn ProcessIdentityVerifier,
    ) -> Result<()> {
        let db = db_path(repo_root)?;
        let ttl_ms = effective_ttl_ms()?;
        if db.try_exists()? {
            let now = super::worktree_archive::now_utc_rfc3339()?;
            let live = self.inner.live_exec_keys()?;
            let ctx = ReconcileContext {
                workspace_id,
                current_daemon_instance_id: &self.inner.daemon_instance_id,
                now_rfc3339: &now,
                worktree_ttl_ms: i64::try_from(ttl_ms)
                    .map_err(|_| E::Invalid("worktree ttl out of range".into()))?,
                trusted_store: &self.inner.trusted_execs,
                verifier,
                live_exec_keys: &live,
            };
            let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
            reconcile_workspace_execs(&board, &ctx)?;
            drop(board);
            self.sweep_orphans_body(repo_root, workspace_id)?;
        }
        let now = super::worktree_archive::now_utc_rfc3339()?;
        self.gc_worktrees_internal_at(repo_root, Duration::from_millis(ttl_ms), &now)?;
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn with_worktree_ttl_ms<T>(value: &str, run: impl FnOnce() -> T) -> T {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    struct Restore(Option<std::ffi::OsString>);
    impl Drop for Restore {
        fn drop(&mut self) {
            match self.0.take() {
                Some(old) => unsafe { std::env::set_var("LOCKBAY_WORKTREE_TTL_MS", old) },
                None => unsafe { std::env::remove_var("LOCKBAY_WORKTREE_TTL_MS") },
            }
        }
    }
    let old = std::env::var_os("LOCKBAY_WORKTREE_TTL_MS");
    // SAFETY: LOCK serializes TTL env mutations inside this test binary.
    unsafe { std::env::set_var("LOCKBAY_WORKTREE_TTL_MS", value) };
    let _restore = Restore(old);
    run()
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{
        CapMask, ContextMode, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind,
        ProcessState, WorkspaceId,
    };
    use lockbay_store::{
        Blackboard, NewGoal, NewProcess, ProcessStatePatch, WorktreeRecordState, usage::Limits,
    };
    use std::fs;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    fn git(root: &Path, args: &[&str]) -> TestResult {
        let out = std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .output()?;
        if !out.status.success() {
            return Err(format!("git {args:?}: {}", String::from_utf8_lossy(&out.stderr)).into());
        }
        Ok(())
    }

    #[test]
    fn reconcile_uses_env_worktree_ttl_for_backfilled_records() -> TestResult {
        let temp = tempfile::tempdir()?;
        let repo = temp.path().join("repo");
        let data = temp.path().join("data");
        fs::create_dir_all(&repo)?;
        fs::create_dir_all(&data)?;
        git(&repo, &["init", "-b", "main"])?;
        git(&repo, &["config", "user.name", "Test"])?;
        git(&repo, &["config", "user.email", "t@local"])?;
        git(&repo, &["commit", "--allow-empty", "-m", "base"])?;
        let root = dunce::canonicalize(&repo)?;
        let root_str = root.to_string_lossy();
        let ws = WorkspaceId::for_resolved_root(&root_str).to_string();
        let db = root.join(".harness/blackboard.db");
        let gid: GoalId = "goal-ttl-reconcile".parse()?;
        let pid: ProcessId = "proc-ttl-reconcile".parse()?;
        let wt_path = root.join(".lockbay/worktrees").join(pid.as_str());
        fs::create_dir_all(&wt_path)?;
        {
            let mut board = Blackboard::new(&db)?;
            board.create_goal(&NewGoal {
                goal_id: gid.clone(),
                workspace_id: ws.clone(),
                title: "TTL test".into(),
                prompt: "p".into(),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::Worktree,
                model_name: None,
                reasoning_effort: None,
                reference_dirs: vec![],
                usage_limits: Limits::default(),
            })?;
            board.create_process(&NewProcess {
                process_id: pid.clone(),
                goal_id: gid,
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::Worktree,
                context_mode: ContextMode::Fresh,
                cap_mask: CapMask::for_kind(ProcessKind::Root),
                depth: 0,
                generation: 1,
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: Some(wt_path.display().to_string()),
            })?;
            board.update_process_state(
                &pid,
                &ProcessStatePatch {
                    next_state: ProcessState::Failed,
                    worktree_path: None,
                    snapshot_commit: None,
                    exit_summary: Some("failed".into()),
                },
            )?;
        }
        let kernel = AgentOsKernel::new(data, 0, None);
        with_worktree_ttl_ms("1000", || -> TestResult {
            kernel.reconcile_workspace_once(&ws, 1, &root)?;
            Ok(())
        })?;
        let snapshot = Blackboard::read_snapshot(&db)?;
        let record = snapshot
            .get_worktree_record(&ws, pid.as_str())?
            .ok_or("backfilled worktree record missing")?;
        assert_eq!(record.state, WorktreeRecordState::FailedRetained);
        let retained = chrono::DateTime::parse_from_rfc3339(
            record.retained_at.as_deref().ok_or("retained_at missing")?,
        )?;
        let expires = chrono::DateTime::parse_from_rfc3339(
            record.expires_at.as_deref().ok_or("expires_at missing")?,
        )?;
        assert_eq!((expires - retained).num_milliseconds(), 1000);
        Ok(())
    }
}
