use super::{
    gc_worktree::{cleanup_process_worktree, is_expired, remove_runtime, repo_workspace, snapshot},
    handoff::reap_in_db,
    phase2b_wire::GcReport,
    rpc_wire::KernelNotice,
    service::AgentOsKernel,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{ProcessId, ProcessKind, ProcessState};
use std::{collections::HashSet, path::Path, time::Duration};

pub const DEFAULT_WORKTREE_TTL_SECS: u64 = 24 * 3600;

impl AgentOsKernel {
    pub(super) fn live_process_ids(&self) -> Result<HashSet<ProcessId>> {
        let mut live = HashSet::new();
        let root_handles: Vec<_> = self
            .inner
            .roots
            .lock()
            .map_err(|_| E::Conflict("root registry poisoned".into()))?
            .values()
            .cloned()
            .collect();
        for arc in root_handles {
            live.insert(
                arc.lock()
                    .map_err(|_| E::Conflict("root lock poisoned".into()))?
                    .process_id
                    .clone(),
            );
        }
        live.extend(self.inner.children.checked_ids()?);
        live.extend(self.inner.spawning.snapshot()?);
        Ok(live)
    }
    pub fn gc_worktrees(&self, repo_root: &Path, ttl: Duration) -> Result<GcReport> {
        let candidates = crate::worktrees::inventory(repo_root)?;
        let live = self.live_process_ids()?;
        let mut removed = 0;
        let mut eligible = Vec::new();
        let mut terminal = Vec::new();
        if db_path(repo_root)?.try_exists()? {
            let board = snapshot(repo_root)?;
            for id in candidates.keys().filter(|id| id.starts_with("proc-")) {
                let pid = id
                    .parse::<ProcessId>()
                    .map_err(|e| E::Invalid(e.to_string()))?;
                if live.contains(&pid) {
                    continue;
                }
                let Some(proc) = board.get_process(&pid).map_err(map_board_err)? else {
                    tracing::warn!(%pid,"unowned worktree retained");
                    continue;
                };
                if proc.state.is_live() {
                    continue;
                }
                let expired = is_expired(&proc.updated_at, ttl)?;
                let goal = board
                    .get_goal(&proc.goal_id)
                    .map_err(map_board_err)?
                    .ok_or_else(|| E::Missing(proc.goal_id.to_string()))?;
                if goal.state.is_terminal() || proc.kind != ProcessKind::Worker || expired {
                    eligible.push((pid, proc.goal_id));
                }
            }
            terminal = board.list_goals(None).map_err(map_board_err)?;
        } else if candidates
            .keys()
            .any(|id| id.starts_with("proc-") && !live.iter().any(|pid| pid.as_str() == id))
        {
            return Err(E::Missing("worktree database missing".into()));
        }
        for (pid, goal_id) in eligible {
            let lock = self.inner.coord.cleanup_lock(&goal_id);
            let _guard = lock
                .lock()
                .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
            if !self.live_process_ids()?.contains(&pid)
                && cleanup_process_worktree(repo_root, &pid)?
            {
                removed += 1;
            }
        }
        let workspace = repo_workspace(repo_root)?;
        for g in terminal.into_iter().filter(|g| g.state.is_terminal()) {
            if g.workspace_id != workspace {
                tracing::warn!(goal_id = %g.goal_id, "foreign workspace runtime retained");
                continue;
            }
            let lock = self.inner.coord.cleanup_lock(&g.goal_id);
            let _guard = lock
                .lock()
                .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
            let fresh = snapshot(repo_root)?;
            let Some(current) = fresh.get_goal(&g.goal_id).map_err(map_board_err)? else {
                continue;
            };
            if !current.state.is_terminal() || current.workspace_id != workspace {
                continue;
            }
            remove_runtime(repo_root, &g.goal_id)?;
        }
        Ok(GcReport {
            stale_processes_reaped: 0,
            worktrees_removed: removed,
        })
    }

    /// 守护进程崩溃重启后的启动期孤儿扫盘：将库内无存活句柄的非终态进程置 `Failed -> Reaped` 并清扫孤儿 Worktree。
    pub fn sweep_orphans_on_startup(
        &self,
        repo_root: &Path,
        workspace_id: &str,
    ) -> Result<GcReport> {
        let live = self.live_process_ids()?;
        let db = db_path(repo_root)?;
        let mut stale_reaped = 0usize;
        if db.try_exists()? {
            let mut board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
            let goals = board.list_goals(None).map_err(map_board_err)?;
            let repo_ws = repo_workspace(repo_root)?;
            if workspace_id.trim().is_empty() || workspace_id != repo_ws {
                return Err(E::Conflict("sweep workspace mismatch".into()));
            }
            for goal in &goals {
                if goal.workspace_id.trim().is_empty() || goal.workspace_id != repo_ws {
                    return Err(E::Conflict(format!(
                        "sweep workspace mismatch: {}",
                        goal.goal_id
                    )));
                }
            }
            for goal in goals {
                let lock = self.inner.coord.cleanup_lock(&goal.goal_id);
                let _guard = lock
                    .lock()
                    .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
                let Some(goal) = board.get_goal(&goal.goal_id).map_err(map_board_err)? else {
                    continue;
                };
                if goal.workspace_id.trim().is_empty() || goal.workspace_id != repo_ws {
                    return Err(E::Conflict(format!(
                        "sweep workspace mismatch: {}",
                        goal.goal_id
                    )));
                }
                let procs = board.list_processes(&goal.goal_id).map_err(map_board_err)?;
                for proc_rec in procs {
                    if proc_rec.state.is_live() && !live.contains(&proc_rec.process_id) {
                        self.inner.tokens.revoke_process(&proc_rec.process_id);
                        board
                            .cancel_open_asks(&proc_rec.process_id)
                            .map_err(map_board_err)?;
                        reap_in_db(
                            &self.inner,
                            &mut board,
                            &goal.workspace_id,
                            &proc_rec.process_id,
                            (
                                ProcessState::Failed,
                                "Reaped on daemon startup sweep".into(),
                            ),
                        )?;
                        stale_reaped += 1;
                    }
                }
                if !goal.state.is_terminal() {
                    let has_live_root = self
                        .inner
                        .roots
                        .lock()
                        .map_err(|_| E::Conflict("root registry poisoned".into()))?
                        .contains_key(&goal.goal_id);
                    if !has_live_root {
                        let failed = board
                            .fail_goal_with_session_meta(
                                &goal.goal_id,
                                "daemon_restart_interrupted",
                                true,
                            )
                            .map_err(map_board_err)?;
                        let view = super::session_meta::goal_view_with_meta(&board, failed, None)?;
                        self.inner.emit(KernelNotice::GoalUpdated {
                            workspace_id: goal.workspace_id.clone(),
                            payload: view,
                        });
                    }
                }
            }
        }
        let wt_report =
            self.gc_worktrees(repo_root, Duration::from_secs(DEFAULT_WORKTREE_TTL_SECS))?;
        Ok(GcReport {
            stale_processes_reaped: stale_reaped,
            worktrees_removed: wt_report.worktrees_removed,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{GoalId, GoalState};
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn gc_worktrees_never_deletes_reserved_spawning_worktree() {
        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let repo = temp.path().join("repo");
        let data = temp.path().join("data");
        let _ = fs::create_dir_all(&repo);
        let _ = fs::create_dir_all(&data);
        let kernel = AgentOsKernel::new(data, 0, None);

        let gid: GoalId = "goal-spawngc1".parse().unwrap_or_else(|_| unreachable!());
        let pid: ProcessId = "proc-inflight1".parse().unwrap_or_else(|_| unreachable!());
        let wt_dir = repo.join(".lockbay/worktrees").join(pid.as_str());
        let _ = fs::create_dir_all(&wt_dir);
        let _ = fs::write(wt_dir.join("in_flight.txt"), "creating");

        // 模拟在途创建：尚无 DB 行且尚未进 children，但持有 SpawningSet 预留。
        let guard = kernel.inner.spawning.reserve_root(pid.clone(), gid);
        let report = kernel.gc_worktrees(&repo, Duration::ZERO).ok();
        assert!(report.is_some_and(|r| r.worktrees_removed == 0));
        assert!(
            wt_dir.is_dir(),
            "reserved spawning worktree must survive GC"
        );

        drop(guard);
        assert!(kernel.gc_worktrees(&repo, Duration::ZERO).is_err());
        assert!(wt_dir.is_dir());
    }

    #[test]
    fn live_snapshot_releases_roots_lock_before_waiting_on_live_lock() {
        use super::super::exec_handle::{LiveRoot, RootState};
        use super::super::paths::PathScope;
        use super::super::policy_gate::{PolicyContext, PolicyGate};
        use super::super::root_guard::RootConfig;
        use lockbay_core::{CapMask, IsolationMode, PermissionMode, ProcessKind};
        use std::sync::{Arc, Mutex, atomic::AtomicBool, mpsc};

        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let repo = temp.path().join("repo");
        let data = temp.path().join("data");
        let _ = fs::create_dir_all(&repo);
        let _ = fs::create_dir_all(&data);
        let kernel = AgentOsKernel::new(data, 0, None);
        let gid: GoalId = "goal-bee2gc1".parse().unwrap_or_else(|_| unreachable!());
        let pid: ProcessId = "proc-bee2gc1".parse().unwrap_or_else(|_| unreachable!());
        let gate = PolicyGate::new(PolicyContext {
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            scope: PathScope::new(&repo, vec![]).unwrap_or_else(|_| unreachable!()),
        })
        .unwrap_or_else(|_| unreachable!());
        let cfg = RootConfig {
            workspace_id: "ws-bee2".into(),
            repo_root: repo.clone(),
            db_path: repo.join(".harness/blackboard.db"),
            goal_id: gid.clone(),
            prompt: "p".into(),
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            custom_cmd: None,
            isolation_mode: IsolationMode::SharedReadWrite,
            permission_mode: PermissionMode::Auto,
            skills_index_path: repo.join("skills.json"),
            max_turns: 4,
            context_threshold_pct: 80,
            terminals: crate::manual::Terminals::default(),
            policy_gate: gate,
            max_exec_ms: None,
        };
        let live = Arc::new(Mutex::new(LiveRoot {
            process_id: pid.clone(),
            generation: 1,
            turns: 1,
            config: cfg,
            cancel: Arc::new(AtomicBool::new(false)),
            clock: super::super::child_proc::ExecClock::start_running(),
            stdin: None,
            state: RootState::IdleForTurn,
            exec_seq: 1,
            cwd: repo,
            single_turn: true,
            launcher: None,
            on_running: None,
            exec: None,
        }));
        kernel
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(gid, Arc::clone(&live));
        let live_guard = live.lock().unwrap_or_else(|e| e.into_inner());
        let (tx, rx) = mpsc::channel();
        let active = kernel.clone();
        let handle = std::thread::spawn(move || {
            let mut ids = active.live_process_ids().unwrap_or_else(|_| unreachable!());
            let _ = tx.send(ids.remove(&pid));
            ids
        });
        let mut roots_unlocked = false;
        for _ in 0..200 {
            if kernel.inner.roots.try_lock().is_ok() {
                roots_unlocked = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            roots_unlocked,
            "global roots lock must be released before attempting live lock"
        );
        assert!(
            rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "snapshot should still be waiting on the held live lock"
        );
        drop(live_guard);
        assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap_or(false));
        assert!(handle.join().is_ok());
    }
    fn test_git(root: &Path, args: &[&str]) -> bool {
        std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .output()
            .is_ok_and(|out| out.status.success())
    }
    fn add_process(
        root: &Path,
        goal: &GoalId,
        proc_id: &ProcessId,
        path: Option<String>,
        terminal: bool,
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let db = crate::tasks::logs::db_path(root)?;
        let mut board = lockbay_store::Blackboard::new(&db)?;
        board.create_process(&lockbay_store::NewProcess {
            process_id: proc_id.clone(),
            goal_id: goal.clone(),
            parent_id: None,
            kind: ProcessKind::Root,
            isolation_mode: lockbay_core::IsolationMode::Worktree,
            context_mode: lockbay_core::ContextMode::Persistent,
            cap_mask: lockbay_core::CapMask::for_kind(ProcessKind::Root),
            depth: 0,
            generation: 1,
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            worktree_path: path,
        })?;
        if terminal {
            for state in [
                ProcessState::Running,
                ProcessState::Failed,
                ProcessState::Reaped,
            ] {
                board.update_process_state(
                    proc_id,
                    &lockbay_store::ProcessStatePatch {
                        next_state: state,
                        worktree_path: None,
                        snapshot_commit: None,
                        exit_summary: None,
                    },
                )?;
            }
        }
        Ok(())
    }
    fn create_repo_goal(
        root: &Path,
    ) -> std::result::Result<(AgentOsKernel, GoalId), Box<dyn std::error::Error>> {
        let data = root.join("data");
        fs::create_dir_all(&data)?;
        assert!(test_git(root, &["init", "-b", "main"]));
        assert!(test_git(
            root,
            &[
                "-c",
                "user.name=test",
                "-c",
                "user.email=t@local",
                "commit",
                "--allow-empty",
                "-m",
                "base"
            ]
        ));
        let db = crate::tasks::logs::db_path(root)?;
        let ws =
            lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string();
        let gid: GoalId = "goal-1".parse()?;
        let mut board = lockbay_store::Blackboard::new(&db)?;
        board.create_goal(&lockbay_store::NewGoal {
            goal_id: gid.clone(),
            workspace_id: ws,
            title: "GC".into(),
            prompt: "p".into(),
            permission_mode: lockbay_core::PermissionMode::Auto,
            isolation_mode: lockbay_core::IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: lockbay_store::usage::Limits::default(),
        })?;
        Ok((AgentOsKernel::new(data, 0, None), gid))
    }
    #[test]
    fn gc_retains_same_goal_live_and_cross_goal_alias_references()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        for case in ["same_goal_live", "other_goal_alias"] {
            let dir = tempdir()?;
            let root = dunce::canonicalize(dir.path())?;
            let (kernel, gid) = create_repo_goal(&root)?;
            let pid: ProcessId = "proc-r1".parse()?;
            let wt = crate::worktrees::Worktree::locate(&root, pid.as_safe_id())?;
            wt.create(None)?;
            let path = wt.planned_path();
            let marker = path.join("unpublished.txt");
            fs::write(&marker, "keep")?;
            add_process(&root, &gid, &pid, Some(path.display().to_string()), true)?;
            let live: ProcessId = "proc-live".parse()?;
            let (live_goal, live_path) = if case == "same_goal_live" {
                (gid.clone(), path.display().to_string())
            } else {
                let g2: GoalId = "goal-2".parse()?;
                let db = crate::tasks::logs::db_path(&root)?;
                let ws = lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?)
                    .to_string();
                let mut board = lockbay_store::Blackboard::new(&db)?;
                board.create_goal(&lockbay_store::NewGoal {
                    goal_id: g2.clone(),
                    workspace_id: ws,
                    title: "GC2".into(),
                    prompt: "p".into(),
                    permission_mode: lockbay_core::PermissionMode::Auto,
                    isolation_mode: lockbay_core::IsolationMode::Worktree,
                    model_name: None,
                    reasoning_effort: None,
                    reference_dirs: vec![],
                    usage_limits: lockbay_store::usage::Limits::default(),
                })?;
                (g2, path.join(".").display().to_string())
            };
            add_process(&root, &live_goal, &live, Some(live_path), false)?;
            let result = kernel.gc_worktrees(&root, Duration::ZERO);
            if case == "same_goal_live" {
                assert!(matches!(result, Ok(report) if report.worktrees_removed == 0));
            } else {
                assert!(
                    result.is_err(),
                    "cross-goal alias reference must abort cleanup"
                );
            }
            assert!(marker.exists(), "{case}: worktree file must be preserved");
            assert!(
                test_git(
                    &root,
                    &[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        "refs/heads/lockbay/proc-r1"
                    ]
                ),
                "{case}: branch must be preserved"
            );
        }
        Ok(())
    }
    #[test]
    fn gc_preserves_runtime_for_foreign_workspace_goal()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        let db = crate::tasks::logs::db_path(&root)?;
        let gid: GoalId = "goal-1".parse()?;
        let mut board = lockbay_store::Blackboard::new(&db)?;
        board.create_goal(&lockbay_store::NewGoal {
            goal_id: gid.clone(),
            workspace_id: "other".into(),
            title: "GC".into(),
            prompt: "p".into(),
            permission_mode: lockbay_core::PermissionMode::Auto,
            isolation_mode: lockbay_core::IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: lockbay_store::usage::Limits::default(),
        })?;
        board.update_goal_state(&gid, GoalState::Failed)?;
        drop(board);
        let runtime = root.join(".lockbay/runtime").join(gid.as_str());
        fs::create_dir_all(&runtime)?;
        fs::write(runtime.join("r1"), "keep")?;
        let kernel = AgentOsKernel::new(root.join("data"), 0, None);
        let report = kernel.gc_worktrees(&root, Duration::ZERO)?;
        assert_eq!(report.worktrees_removed, 0);
        assert!(
            runtime.join("r1").exists(),
            "foreign workspace runtime must be retained"
        );
        Ok(())
    }
    #[test]
    fn gc_rejects_dangling_goal_reference_and_poisoned_cleanup_lock()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        for case in ["dangling", "poison"] {
            let dir = tempdir()?;
            let root = dunce::canonicalize(dir.path())?;
            let (kernel, gid) = create_repo_goal(&root)?;
            let pid: ProcessId = "proc-r1".parse()?;
            let wt = crate::worktrees::Worktree::locate(&root, pid.as_safe_id())?;
            wt.create(None)?;
            let path = wt.planned_path();
            let marker = path.join("unpublished.txt");
            fs::write(&marker, "keep")?;
            add_process(&root, &gid, &pid, Some(path.display().to_string()), true)?;
            if case == "dangling" {
                let db = crate::tasks::logs::db_path(&root)?;
                let conn = rusqlite::Connection::open(&db)?;
                conn.execute_batch(
                    "PRAGMA foreign_keys=OFF; INSERT INTO processes(process_id,goal_id,kind,state,isolation_mode,context_mode,cap_mask,depth,generation,preset_id,worktree_path,created_at,updated_at) SELECT 'proc-live','goal-missing',kind,'RUNNING',isolation_mode,context_mode,cap_mask,depth,generation,preset_id,worktree_path,'2025-01-01T00:00:00Z','2025-01-01T00:00:00Z' FROM processes WHERE process_id='proc-r1';",
                )?;
            } else {
                let _panic_test_guard = crate::PANIC_TEST_LOCK
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let lock = kernel.inner.coord.cleanup_lock(&gid);
                let _ = std::thread::spawn(move || {
                    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                    panic!("intentional cleanup lock poison");
                })
                .join();
            }
            let result = kernel.gc_worktrees(&root, Duration::ZERO);
            assert!(result.is_err(), "{case} must abort cleanup");
            assert!(marker.exists(), "{case} worktree file must be preserved");
            assert!(
                test_git(
                    &root,
                    &[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        "refs/heads/lockbay/proc-r1"
                    ]
                ),
                "{case} branch must be preserved"
            );
        }
        Ok(())
    }

    #[test]
    fn gc_runtime_cleanup_waits_for_goal_lock()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        let db = crate::tasks::logs::db_path(&root)?;
        let gid: GoalId = "goal-1".parse()?;
        let ws =
            lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string();
        let mut board = lockbay_store::Blackboard::new(&db)?;
        board.create_goal(&lockbay_store::NewGoal {
            goal_id: gid.clone(),
            workspace_id: ws,
            title: "GC".into(),
            prompt: "p".into(),
            permission_mode: lockbay_core::PermissionMode::Auto,
            isolation_mode: lockbay_core::IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: lockbay_store::usage::Limits::default(),
        })?;
        board.update_goal_state(&gid, GoalState::Failed)?;
        drop(board);
        let runtime = root.join(".lockbay/runtime").join(gid.as_str());
        fs::create_dir_all(&runtime)?;
        let marker = runtime.join("marker");
        fs::write(&marker, "keep")?;
        let kernel = AgentOsKernel::new(root.join("data"), 0, None);
        let lock = kernel.inner.coord.cleanup_lock(&gid);
        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let kernel_ref = &kernel;
            let root_ref = &root;
            scope.spawn(move || {
                let result = kernel_ref
                    .gc_worktrees(root_ref, Duration::ZERO)
                    .map(|report| report.worktrees_removed);
                let _ = tx.send(result);
            });
            assert!(
                rx.recv_timeout(Duration::from_millis(300)).is_err(),
                "runtime cleanup must wait for goal cleanup lock"
            );
            assert!(marker.exists());
            drop(guard);
        });
        assert!(rx.recv_timeout(Duration::from_secs(2))?.is_ok());
        assert!(!marker.exists());
        Ok(())
    }

    #[test]
    fn sweep_rejects_foreign_workspace_before_mutating_state()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        let (kernel, gid) = create_repo_goal(&root)?;
        let pid: ProcessId = "proc-live".parse()?;
        add_process(&root, &gid, &pid, None, false)?;
        let db = crate::tasks::logs::db_path(&root)?;
        let conn = rusqlite::Connection::open(&db)?;
        conn.execute_batch("UPDATE goals SET workspace_id='foreign';")?;
        let ws =
            lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string();
        assert!(kernel.sweep_orphans_on_startup(&root, &ws).is_err());
        let (goal_state, proc_state): (String, String) = conn.query_row(
            "SELECT goals.state, processes.state FROM goals, processes;",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(goal_state, "ACTIVE");
        assert_eq!(proc_state, "STARTING");
        Ok(())
    }
}
