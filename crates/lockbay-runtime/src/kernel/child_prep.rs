pub(super) use super::child_setup::{
    ChildLaunchRequest, build_child_env, ensure_skills_index, prepare_child_cwd, resolve_child_spec,
};
use super::{
    gc_worktree::ensure_worktree_unreferenced,
    handoff::reap_in_db,
    paths::{CanonicalReadOnlyPath, PathScope},
    policy_gate::{GateDecision, PolicyContext, PolicyGate},
    provider::{self, RootPolicy},
    reap::{TargetCheck, validate_rollback_target, verify_reaped_unreferenced},
    root_guard::RootConfig,
    service::KernelInner,
    wire::CreateGoalRequest,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
    worktrees::Worktree,
};
use lockbay_core::{CapMask, IsolationMode, PermissionMode, ProcessId, ProcessKind, ProcessState};
use std::{path::Path, sync::Arc};

pub(super) fn allocate_process_id() -> Result<ProcessId> {
    format!("proc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
        .parse()
        .map_err(|_| E::Invalid("failed to allocate process_id".into()))
}

pub(super) fn compose_prompt(prompt: &str, summary_context: Option<&str>) -> String {
    match summary_context.map(str::trim).filter(|s| !s.is_empty()) {
        Some(ctx) => format!("[CONTEXT] {ctx}\n{prompt}"),
        None => prompt.to_owned(),
    }
}

pub(super) struct SpawnRollback<'a> {
    pub db: &'a Path,
    pub ws_id: &'a str,
    pub goal_id: &'a lockbay_core::GoalId,
    pub proc_id: &'a ProcessId,
    pub wt: Option<&'a Worktree>,
}

pub(super) fn rollback_error(original: E, rollback: Result<()>) -> E {
    match rollback {
        Ok(()) => original,
        Err(failure) => E::Conflict(format!("{original}; rollback failed: {failure}")),
    }
}

pub(super) fn cleanup_worktree(wt: Option<&Worktree>) -> Result<()> {
    if let Some(wt) = wt {
        wt.remove_for_retry()?;
    }
    Ok(())
}

fn with_cleanup_lock<T>(
    inner: &Arc<KernelInner>,
    goal_id: &lockbay_core::GoalId,
    run: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let lock = inner.coord.cleanup_lock(goal_id);
    let _guard = lock
        .lock()
        .map_err(|_| E::Conflict("cleanup lock poisoned".into()))?;
    run()
}

fn database_repo(db: &Path) -> Result<std::path::PathBuf> {
    let repo = db
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| E::Conflict("invalid rollback database path".into()))?;
    Ok(dunce::canonicalize(repo)?)
}

pub(super) fn rollback_child_spawn(
    inner: &Arc<KernelInner>,
    target: SpawnRollback<'_>,
) -> Result<()> {
    inner.tokens.revoke_process(target.proc_id);
    inner.coord.forget_process(target.proc_id);
    let repo = database_repo(target.db)?;
    with_cleanup_lock(inner, target.goal_id, || {
        let mut board = crate::kernel::board_pool::checkout(target.db).map_err(map_board_err)?;
        let check = TargetCheck {
            repo: &repo,
            workspace_id: target.ws_id,
            goal_id: target.goal_id,
            proc_id: target.proc_id,
            wt: target.wt,
        };
        let proc = validate_rollback_target(&board, &check)?;
        if target.wt.is_some() {
            ensure_worktree_unreferenced(&board, &proc)?;
        }
        reap_in_db(
            inner,
            &mut board,
            target.ws_id,
            target.proc_id,
            (ProcessState::Failed, "Child spawn failed".into()),
        )?;
        verify_reaped_unreferenced(&board, &check)?;
        drop(board);
        super::worktree_archive::finish_spawn_rollback(
            target.db,
            target.ws_id,
            target.proc_id.as_str(),
            cleanup_worktree(target.wt),
        )
    })
}

pub(super) fn rollback_failed_spawn(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    proc_id: &ProcessId,
    wt: Option<&Worktree>,
    reason: &str,
) -> Result<()> {
    inner.tokens.revoke_process(proc_id);
    inner.coord.forget_process(proc_id);
    cfg.terminals
        .mark_process_channel_ended(proc_id.as_safe_id());
    with_cleanup_lock(inner, &cfg.goal_id, || {
        let mut board = crate::kernel::board_pool::checkout(&cfg.db_path).map_err(map_board_err)?;
        let check = TargetCheck {
            repo: &cfg.repo_root,
            workspace_id: &cfg.workspace_id,
            goal_id: &cfg.goal_id,
            proc_id,
            wt,
        };
        let proc = validate_rollback_target(&board, &check)?;
        if wt.is_some() {
            ensure_worktree_unreferenced(&board, &proc)?;
        }
        reap_in_db(
            inner,
            &mut board,
            &cfg.workspace_id,
            proc_id,
            (ProcessState::Failed, reason.to_owned()),
        )?;
        verify_reaped_unreferenced(&board, &check)?;
        drop(board);
        super::worktree_archive::finish_spawn_rollback(
            &cfg.db_path,
            &cfg.workspace_id,
            proc_id.as_str(),
            cleanup_worktree(wt),
        )
    })
}

pub(super) fn validate_goal_policy(
    repo_root: &Path,
    req: &CreateGoalRequest,
) -> Result<(PermissionMode, IsolationMode, Vec<String>, PolicyGate)> {
    let driver = super::drivers::driver_for(&req.preset_id)?;
    let permission_mode: PermissionMode = req
        .permission_mode
        .parse()
        .map_err(|err: lockbay_core::InvalidAgentOsValue| E::Invalid(err.to_string()))?;
    let isolation_mode: IsolationMode = req
        .isolation_mode
        .parse()
        .map_err(|err: lockbay_core::InvalidAgentOsValue| E::Invalid(err.to_string()))?;
    if isolation_mode == IsolationMode::Worktree && !repo_root.join(".git").exists() {
        return Err(E::Invalid(
            "worktree isolation requires a Git repository".into(),
        ));
    }
    let mut canon_refs = Vec::with_capacity(req.reference_dirs.len());
    let mut ref_strings = Vec::with_capacity(req.reference_dirs.len());
    for raw in &req.reference_dirs {
        let resolved = CanonicalReadOnlyPath::resolve(Path::new(raw), repo_root)
            .map_err(|err| E::Invalid(err.to_string()))?;
        ref_strings.push(resolved.as_path().display().to_string());
        canon_refs.push(resolved);
    }
    let scope = PathScope::new(repo_root, canon_refs).map_err(|e| E::Invalid(e.to_string()))?;
    provider::authorize_root(&RootPolicy {
        provider: &req.preset_id,
        role: ProcessKind::Root,
        isolation: isolation_mode,
        permission: permission_mode,
        custom_script: req
            .custom_cmd
            .as_deref()
            .is_some_and(|cmd| !cmd.trim().is_empty()),
        trusted_custom_script: true,
        has_reference_dirs: !req.reference_dirs.is_empty(),
    })?;
    let gate = PolicyGate::new(PolicyContext {
        kind: ProcessKind::Root,
        cap_mask: CapMask::for_kind(ProcessKind::Root),
        permission_mode,
        isolation_mode,
        scope,
    })
    .map_err(|err| E::Invalid(err.to_string()))?;
    if driver.meta().command_policy
        && !matches!(
            gate.evaluate_command(&req.prompt, repo_root),
            GateDecision::Allow
        )
    {
        return Err(E::Forbidden(
            "Root shell initial command blocked by policy (approval required or read-only reference)"
                .into(),
        ));
    }
    Ok((permission_mode, isolation_mode, ref_strings, gate))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    fn git(root: &Path, args: &[&str]) -> bool {
        std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .output()
            .is_ok_and(|out| out.status.success())
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        kernel: crate::kernel::service::AgentOsKernel,
        root: PathBuf,
        db: PathBuf,
        ws: String,
        goal: lockbay_core::GoalId,
        pid: ProcessId,
        wt: Worktree,
        marker: PathBuf,
    }

    fn fixture(decode_error: bool) -> std::result::Result<Fixture, Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        let data = root.join("data");
        std::fs::create_dir_all(&data)?;
        assert!(git(&root, &["init", "-b", "main"]));
        assert!(git(
            &root,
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
        let ws =
            lockbay_core::WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string();
        let db = root.join(".harness/blackboard.db");
        let goal: lockbay_core::GoalId = "goal-1".parse()?;
        let pid: ProcessId = "proc-r1".parse()?;
        let mut board = lockbay_store::Blackboard::new(&db)?;
        board.create_goal(&lockbay_store::NewGoal {
            goal_id: goal.clone(),
            workspace_id: ws.clone(),
            title: "t".into(),
            prompt: "p".into(),
            permission_mode: lockbay_core::PermissionMode::Auto,
            isolation_mode: lockbay_core::IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: lockbay_store::usage::Limits::default(),
        })?;
        drop(board);
        let wt = Worktree::locate(&root, pid.as_safe_id())?;
        wt.create(None)?;
        let marker = wt.planned_path().join("unpublished.txt");
        std::fs::write(&marker, "keep")?;
        if decode_error {
            let mut board = lockbay_store::Blackboard::new(&db)?;
            board.create_process(&lockbay_store::NewProcess {
                process_id: pid.clone(),
                goal_id: goal.clone(),
                parent_id: None,
                kind: lockbay_core::ProcessKind::Root,
                isolation_mode: lockbay_core::IsolationMode::Worktree,
                context_mode: lockbay_core::ContextMode::Persistent,
                cap_mask: lockbay_core::CapMask::for_kind(lockbay_core::ProcessKind::Root),
                depth: 0,
                generation: 1,
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: Some(wt.planned_path().display().to_string()),
            })?;
            board.update_process_state(
                &pid,
                &lockbay_store::ProcessStatePatch {
                    next_state: lockbay_core::ProcessState::Running,
                    worktree_path: None,
                    snapshot_commit: None,
                    exit_summary: None,
                },
            )?;
            drop(board);
            let conn = rusqlite::Connection::open(&db)?;
            conn.execute_batch(
                "UPDATE processes SET depth = 4294967296 WHERE process_id = 'proc-r1';",
            )?;
        }
        let kernel = crate::kernel::service::AgentOsKernel::new(data, 0, None);
        kernel.inner.force_reconciled_for_test(&ws, 1);
        Ok(Fixture {
            _dir: dir,
            kernel,
            root,
            db,
            ws,
            goal,
            pid,
            wt,
            marker,
        })
    }

    fn root_cfg(f: &Fixture) -> RootConfig {
        use crate::kernel::{
            paths::PathScope,
            policy_gate::{PolicyContext, PolicyGate},
        };
        let scope = PathScope::new(&f.root, vec![]).unwrap_or_else(|_| unreachable!());
        RootConfig {
            workspace_id: f.ws.clone(),
            repo_root: f.root.clone(),
            db_path: f.db.clone(),
            goal_id: f.goal.clone(),
            prompt: "p".into(),
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            custom_cmd: None,
            isolation_mode: IsolationMode::Worktree,
            permission_mode: PermissionMode::Auto,
            skills_index_path: f.root.join("index"),
            max_turns: 4,
            context_threshold_pct: 80,
            terminals: Default::default(),
            policy_gate: PolicyGate::new(PolicyContext {
                kind: ProcessKind::Root,
                cap_mask: CapMask::for_kind(ProcessKind::Root),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::Worktree,
                scope,
            })
            .unwrap_or_else(|_| unreachable!()),
            max_exec_ms: None,
        }
    }

    #[test]
    fn rollback_retains_worktree_on_decode_error_missing_record_or_wrong_owner() -> TestResult {
        let child = fixture(true)?;
        let target = SpawnRollback {
            db: &child.db,
            ws_id: &child.ws,
            goal_id: &child.goal,
            proc_id: &child.pid,
            wt: Some(&child.wt),
        };
        let error = rollback_child_spawn(&child.kernel.inner, target)
            .err()
            .ok_or("expected error")?;
        assert!(error.to_string().contains("invalid depth"), "{error}");
        assert!(
            child.marker.exists(),
            "decode error must retain child worktree"
        );
        assert!(git(
            &child.root,
            &[
                "show-ref",
                "--verify",
                "--quiet",
                "refs/heads/lockbay/proc-r1"
            ]
        ));
        let conn = rusqlite::Connection::open(&child.db)?;
        let state: String = conn.query_row(
            "SELECT state FROM processes WHERE process_id = 'proc-r1';",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(
            state, "RUNNING",
            "record must stay untouched when rollback cannot decode it"
        );

        let root = fixture(true)?;
        let cfg = root_cfg(&root);
        let error = rollback_failed_spawn(
            &root.kernel.inner,
            &cfg,
            &root.pid,
            Some(&root.wt),
            "spawn failed",
        )
        .err()
        .ok_or("expected error")?;
        assert!(error.to_string().contains("invalid depth"), "{error}");
        assert!(
            root.marker.exists(),
            "decode error must retain root worktree"
        );
        assert!(git(
            &root.root,
            &[
                "show-ref",
                "--verify",
                "--quiet",
                "refs/heads/lockbay/proc-r1"
            ]
        ));

        let missing = fixture(false)?;
        let target = SpawnRollback {
            db: &missing.db,
            ws_id: &missing.ws,
            goal_id: &missing.goal,
            proc_id: &missing.pid,
            wt: Some(&missing.wt),
        };
        assert!(rollback_child_spawn(&missing.kernel.inner, target).is_err());
        assert!(
            missing.marker.exists(),
            "missing record must retain worktree"
        );
        assert!(git(
            &missing.root,
            &[
                "show-ref",
                "--verify",
                "--quiet",
                "refs/heads/lockbay/proc-r1"
            ]
        ));

        let wrong = fixture(true)?;
        let other_goal: lockbay_core::GoalId = "goal-2".parse()?;
        let target = SpawnRollback {
            db: &wrong.db,
            ws_id: &wrong.ws,
            goal_id: &other_goal,
            proc_id: &wrong.pid,
            wt: Some(&wrong.wt),
        };
        assert!(rollback_child_spawn(&wrong.kernel.inner, target).is_err());
        assert!(
            wrong.marker.exists(),
            "ownership mismatch must retain worktree"
        );
        assert!(git(
            &wrong.root,
            &[
                "show-ref",
                "--verify",
                "--quiet",
                "refs/heads/lockbay/proc-r1"
            ]
        ));
        Ok(())
    }
    #[test]
    fn rollback_rejects_workspace_path_and_reference_mismatches() -> TestResult {
        for route in ["child", "root"] {
            for case in ["workspace", "path", "reference"] {
                let f = fixture(true)?;
                let conn = rusqlite::Connection::open(&f.db)?;
                conn.execute_batch("UPDATE processes SET depth=0;")?;
                match case {
                    "workspace" => conn.execute_batch("UPDATE goals SET workspace_id='elsewhere';")?,
                    "path" => conn.execute_batch("UPDATE processes SET worktree_path='another-directory';")?,
                    _ => conn.execute_batch(
                        "PRAGMA foreign_keys=OFF; INSERT INTO processes(process_id,goal_id,kind,state,isolation_mode,context_mode,cap_mask,depth,generation,preset_id,worktree_path,created_at,updated_at) SELECT 'proc-live','goal-missing',kind,'RUNNING',isolation_mode,context_mode,cap_mask,depth,generation,preset_id,worktree_path,'2025-01-01T00:00:00Z','2025-01-01T00:00:00Z' FROM processes WHERE process_id='proc-r1';",
                    )?,
                }
                let result = if route == "root" {
                    rollback_failed_spawn(
                        &f.kernel.inner,
                        &root_cfg(&f),
                        &f.pid,
                        Some(&f.wt),
                        "fail",
                    )
                } else {
                    rollback_child_spawn(
                        &f.kernel.inner,
                        SpawnRollback {
                            db: &f.db,
                            ws_id: &f.ws,
                            goal_id: &f.goal,
                            proc_id: &f.pid,
                            wt: Some(&f.wt),
                        },
                    )
                };
                assert!(result.is_err(), "{route} {case} must fail");
                assert!(f.marker.exists(), "{route} {case} must preserve worktree");
                assert!(git(
                    &f.root,
                    &[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        "refs/heads/lockbay/proc-r1"
                    ]
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn rollback_removes_worktree_when_ownership_matches() -> TestResult {
        for route in ["child", "root"] {
            let f = fixture(true)?;
            let conn = rusqlite::Connection::open(&f.db)?;
            conn.execute_batch("UPDATE processes SET depth=0;")?;
            if route == "root" {
                rollback_failed_spawn(&f.kernel.inner, &root_cfg(&f), &f.pid, Some(&f.wt), "fail")?;
            } else {
                rollback_child_spawn(
                    &f.kernel.inner,
                    SpawnRollback {
                        db: &f.db,
                        ws_id: &f.ws,
                        goal_id: &f.goal,
                        proc_id: &f.pid,
                        wt: Some(&f.wt),
                    },
                )?;
            }
            assert!(!f.marker.exists(), "{route} worktree must be removed");
            assert!(
                !git(
                    &f.root,
                    &[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        "refs/heads/lockbay/proc-r1"
                    ]
                ),
                "{route} branch must be removed"
            );
            let state: String = conn.query_row(
                "SELECT state FROM processes WHERE process_id='proc-r1';",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(state, "REAPED");
        }
        Ok(())
    }

    #[test]
    fn cascade_persists_metadata_before_cleanup_and_supports_retry() -> TestResult {
        use crate::kernel::budget_tree::cascade_kill_goal;
        for case in ["goal", "meta", "normal"] {
            let f = fixture(true)?;
            let conn = rusqlite::Connection::open(&f.db)?;
            conn.execute_batch("UPDATE processes SET depth=0,state='REAPED';")?;
            let runtime = f.root.join(".lockbay/runtime/goal-1");
            std::fs::create_dir_all(&runtime)?;
            let runtime_marker = runtime.join("marker");
            std::fs::write(&runtime_marker, "keep")?;
            f.kernel
                .inner
                .budgets
                .set_goal_exec_limit(f.goal.clone(), Some(10));
            match case {
                "goal" => conn.execute_batch(
                    "CREATE TRIGGER stop BEFORE UPDATE OF state ON goals BEGIN SELECT RAISE(ABORT,'goal write');END;",
                )?,
                "meta" => conn.execute_batch(
                    "CREATE TRIGGER stop BEFORE INSERT ON agent_session_meta BEGIN SELECT RAISE(ABORT,'meta write');END;",
                )?,
                _ => (),
            }
            let result = cascade_kill_goal(&f.kernel.inner, &f.root, &f.goal, "fixture");
            let state: String = conn.query_row("SELECT state FROM goals;", [], |r| r.get(0))?;
            let metas: i64 =
                conn.query_row("SELECT count(*) FROM agent_session_meta;", [], |r| r.get(0))?;
            match case {
                "goal" => {
                    assert!(result.is_err());
                    assert_eq!(state, "ACTIVE");
                    assert!(f.marker.exists() && runtime_marker.exists());
                    assert_eq!(f.kernel.inner.budgets.goal_exec_limit(&f.goal), Some(10));
                }
                "meta" => {
                    assert!(result.is_err());
                    assert_eq!(state, "ACTIVE");
                    assert!(f.marker.exists() && runtime_marker.exists());
                    assert_eq!(f.kernel.inner.budgets.goal_exec_limit(&f.goal), Some(10));
                    assert_eq!(metas, 0);
                    assert!(
                        cascade_kill_goal(&f.kernel.inner, &f.root, &f.goal, "fixture").is_err()
                    );
                    let retry_state: String =
                        conn.query_row("SELECT state FROM goals;", [], |r| r.get(0))?;
                    assert_eq!(retry_state, "ACTIVE");
                    assert!(f.marker.exists() && runtime_marker.exists());
                    assert_eq!(f.kernel.inner.budgets.goal_exec_limit(&f.goal), Some(10));
                    assert_eq!(metas, 0);
                    conn.execute_batch("DROP TRIGGER stop")?;
                    assert!(
                        cascade_kill_goal(&f.kernel.inner, &f.root, &f.goal, "fixture").is_ok()
                    );
                    let final_state: String =
                        conn.query_row("SELECT state FROM goals;", [], |r| r.get(0))?;
                    assert_eq!(final_state, "FAILED");
                    assert!(f.marker.exists());
                    assert!(!runtime_marker.exists());
                    assert!(git(
                        &f.root,
                        &[
                            "show-ref",
                            "--verify",
                            "--quiet",
                            "refs/heads/lockbay/proc-r1"
                        ]
                    ));
                    assert_eq!(f.kernel.inner.budgets.goal_exec_limit(&f.goal), None);
                    let metas: i64 =
                        conn.query_row("SELECT count(*) FROM agent_session_meta;", [], |r| {
                            r.get(0)
                        })?;
                    assert_eq!(metas, 1);
                }
                _ => {
                    assert!(result.is_ok());
                    assert_eq!(state, "FAILED");
                    assert!(f.marker.exists() && !runtime_marker.exists());
                    assert_eq!(f.kernel.inner.budgets.goal_exec_limit(&f.goal), None);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn rollback_rejects_task_owner_late_reference_and_skipped_reap() -> TestResult {
        for route in ["child", "root"] {
            for case in ["task_owner", "late_reference", "reap_ignored"] {
                let f = fixture(true)?;
                let conn = rusqlite::Connection::open(&f.db)?;
                conn.execute_batch("UPDATE processes SET depth=0;")?;
                match case {
                    "task_owner" => conn.execute_batch(
                        "INSERT INTO tasks(task_id,title,prompt,status,worktree_id,worktree_path,created_at,updated_at) \
                         SELECT 'task-old','t','p','FAILED',process_id,worktree_path,created_at,updated_at FROM processes;",
                    )?,
                    "late_reference" => conn.execute_batch(
                        "CREATE TRIGGER observe AFTER UPDATE OF state ON processes WHEN NEW.state='REAPED' BEGIN \
                         INSERT INTO processes(process_id,goal_id,kind,state,isolation_mode,context_mode,cap_mask,depth,generation,preset_id,worktree_path,created_at,updated_at) \
                         SELECT 'proc-late',NEW.goal_id,NEW.kind,'RUNNING',NEW.isolation_mode,NEW.context_mode,NEW.cap_mask,0,NEW.generation,NEW.preset_id,NEW.worktree_path,NEW.created_at,NEW.updated_at; END;",
                    )?,
                    _ => conn.execute_batch(
                        "CREATE TRIGGER observe BEFORE UPDATE OF state ON processes WHEN NEW.state='REAPED' BEGIN SELECT RAISE(IGNORE); END;",
                    )?,
                }
                let result = if route == "root" {
                    rollback_failed_spawn(
                        &f.kernel.inner,
                        &root_cfg(&f),
                        &f.pid,
                        Some(&f.wt),
                        "fail",
                    )
                } else {
                    rollback_child_spawn(
                        &f.kernel.inner,
                        SpawnRollback {
                            db: &f.db,
                            ws_id: &f.ws,
                            goal_id: &f.goal,
                            proc_id: &f.pid,
                            wt: Some(&f.wt),
                        },
                    )
                };
                assert!(result.is_err(), "{route} {case} must fail");
                if case == "task_owner" {
                    assert!(
                        result
                            .as_ref()
                            .is_err_and(|e| e.to_string().contains("ambiguous task ownership")),
                        "{route} {case}: {result:?}"
                    );
                }
                assert!(f.marker.exists(), "{route} {case} must preserve worktree");
                assert!(git(
                    &f.root,
                    &[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        "refs/heads/lockbay/proc-r1"
                    ]
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn sweep_rejects_empty_workspace_without_mutating_state() -> TestResult {
        for empty in ["", "   "] {
            let f = fixture(true)?;
            let conn = rusqlite::Connection::open(&f.db)?;
            conn.execute_batch("UPDATE processes SET depth=0,state='RUNNING';")?;
            conn.execute("UPDATE goals SET workspace_id = ?1;", [empty])?;
            let res = f.kernel.sweep_orphans_on_startup(&f.root, &f.ws);
            assert!(res.is_err(), "empty workspace {empty:?} must fail");
            let (goal_state, proc_state): (String, String) = conn.query_row(
                "SELECT goals.state, processes.state FROM goals, processes;",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!(goal_state, "ACTIVE");
            assert_eq!(proc_state, "RUNNING");
            assert!(f.marker.exists());
            assert!(git(
                &f.root,
                &[
                    "show-ref",
                    "--verify",
                    "--quiet",
                    "refs/heads/lockbay/proc-r1"
                ]
            ));
        }
        Ok(())
    }

    #[test]
    fn incomplete_terminal_metadata_failure_retains_cleanup_surface() -> TestResult {
        use crate::kernel::budget_tree::cascade_kill_goal;
        for mode in ["cascade", "sweep"] {
            let f = fixture(true)?;
            let conn = rusqlite::Connection::open(&f.db)?;
            conn.execute_batch(
                "UPDATE processes SET depth=0,kind='worker',state='REAPED'; \
                 CREATE TRIGGER stop BEFORE INSERT ON agent_session_meta \
                 BEGIN SELECT RAISE(ABORT,'meta blocked'); END;",
            )?;
            let runtime = f.root.join(".lockbay/runtime/goal-1");
            std::fs::create_dir_all(&runtime)?;
            let runtime_marker = runtime.join("marker");
            std::fs::write(&runtime_marker, "keep")?;
            f.kernel
                .inner
                .budgets
                .set_goal_exec_limit(f.goal.clone(), Some(10));
            let ttl = std::time::Duration::from_secs(86_400);
            let check = |stage: &str| -> TestResult {
                let (goal_state, proc_state): (String, String) = conn.query_row(
                    "SELECT goals.state, processes.state FROM goals, processes;",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let metas: i64 =
                    conn.query_row("SELECT count(*) FROM agent_session_meta;", [], |r| r.get(0))?;
                assert_eq!(goal_state, "ACTIVE", "{mode} {stage}");
                assert_eq!(proc_state, "REAPED", "{mode} {stage}");
                assert!(f.marker.exists(), "{mode} {stage} worktree");
                assert!(runtime_marker.exists(), "{mode} {stage} runtime");
                assert_eq!(f.kernel.inner.budgets.goal_exec_limit(&f.goal), Some(10));
                assert_eq!(metas, 0);
                assert!(git(
                    &f.root,
                    &[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        "refs/heads/lockbay/proc-r1"
                    ]
                ));
                Ok(())
            };
            assert_eq!(f.kernel.gc_worktrees(&f.root, ttl)?.worktrees_removed, 0);
            check("before")?;
            let attempt = || {
                if mode == "cascade" {
                    cascade_kill_goal(&f.kernel.inner, &f.root, &f.goal, "fixture").map(|_| ())
                } else {
                    f.kernel
                        .sweep_orphans_on_startup(&f.root, &f.ws)
                        .map(|_| ())
                }
            };
            assert!(attempt().is_err(), "{mode} first attempt must fail");
            check("failed")?;
            assert!(attempt().is_err(), "{mode} retry attempt must fail");
            check("retried")?;
            if mode == "cascade" {
                assert_eq!(f.kernel.gc_worktrees(&f.root, ttl)?.worktrees_removed, 0);
                check("after_gc")?;
            }
            conn.execute_batch("DROP TRIGGER stop")?;
            attempt()?;
            let goal_state: String =
                conn.query_row("SELECT state FROM goals;", [], |r| r.get(0))?;
            let proc_state: String =
                conn.query_row("SELECT state FROM processes;", [], |r| r.get(0))?;
            let metas: i64 =
                conn.query_row("SELECT count(*) FROM agent_session_meta;", [], |r| r.get(0))?;
            assert_eq!(goal_state, "FAILED");
            assert_eq!(proc_state, "REAPED");
            assert_eq!(metas, 1);
            assert!(f.marker.exists());
            assert!(!runtime_marker.exists());
            assert!(git(
                &f.root,
                &[
                    "show-ref",
                    "--verify",
                    "--quiet",
                    "refs/heads/lockbay/proc-r1"
                ]
            ));
            let retained: String = conn.query_row(
                "SELECT state FROM worktree_records WHERE worktree_id='proc-r1';",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(retained, "failed_retained");
        }
        Ok(())
    }

    #[test]
    fn rollback_rechecks_immutable_target_when_path_cleared() -> TestResult {
        for root in [false, true] {
            for transfer in [false, true] {
                let f = fixture(true)?;
                let conn = rusqlite::Connection::open(&f.db)?;
                conn.execute_batch("UPDATE processes SET depth=0;")?;
                let transfer_sql = if transfer {
                    "UPDATE processes SET worktree_path=NULL WHERE process_id=NEW.process_id;"
                } else {
                    ""
                };
                conn.execute_batch(&format!(
                    "CREATE TRIGGER observe AFTER UPDATE OF state ON processes WHEN NEW.state='REAPED' BEGIN \
                     INSERT INTO processes(process_id,goal_id,kind,state,isolation_mode,context_mode,cap_mask,depth,generation,preset_id,worktree_path,created_at,updated_at) \
                     VALUES('proc-late',NEW.goal_id,NEW.kind,'RUNNING',NEW.isolation_mode,NEW.context_mode,NEW.cap_mask,0,NEW.generation,NEW.preset_id,NEW.worktree_path,NEW.created_at,NEW.updated_at); {transfer_sql} END;"
                ))?;
                let result = if root {
                    rollback_failed_spawn(
                        &f.kernel.inner,
                        &root_cfg(&f),
                        &f.pid,
                        Some(&f.wt),
                        "fail",
                    )
                } else {
                    rollback_child_spawn(
                        &f.kernel.inner,
                        SpawnRollback {
                            db: &f.db,
                            ws_id: &f.ws,
                            goal_id: &f.goal,
                            proc_id: &f.pid,
                            wt: Some(&f.wt),
                        },
                    )
                };
                assert!(
                    matches!(result, Err(crate::artifacts::ArtifactError::Conflict(_))),
                    "root={root} transfer={transfer}: {result:?}"
                );
                let (state, unbound): (String, bool) = conn.query_row(
                    "SELECT state, worktree_path IS NULL FROM processes WHERE process_id='proc-r1'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let live: i64 = conn.query_row(
                    "SELECT count(*) FROM processes WHERE state='RUNNING' AND worktree_path=?1",
                    [f.wt.planned_path().display().to_string()],
                    |r| r.get(0),
                )?;
                assert_eq!(state, "REAPED");
                assert_eq!(unbound, transfer);
                assert_eq!(live, 1);
                assert!(
                    f.marker.exists(),
                    "root={root} transfer={transfer} must preserve worktree"
                );
                assert!(git(
                    &f.root,
                    &[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        "refs/heads/lockbay/proc-r1"
                    ]
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn handoff_preserves_inherited_worktree_and_reaps_failed_root() -> TestResult {
        use crate::kernel::{
            child_proc::ExecClock,
            exec_handle::{LiveRoot, RootState},
            handoff::perform_handoff_locked,
        };
        use std::sync::{Mutex, atomic::AtomicBool};
        for inherited in [false, true] {
            let f = fixture(true)?;
            let conn = rusqlite::Connection::open(&f.db)?;
            conn.execute_batch("UPDATE processes SET depth=0,preset_id='custom';")?;
            let mut cfg = root_cfg(&f);
            cfg.preset_id = "custom".into();
            cfg.custom_cmd = Some("./r4-missing-launcher.exe".into());
            if !inherited {
                conn.execute_batch("UPDATE processes SET worktree_path=NULL;")?;
            }
            let live = LiveRoot {
                process_id: f.pid.clone(),
                generation: 1,
                turns: 4,
                config: cfg,
                cancel: Arc::new(AtomicBool::new(false)),
                clock: ExecClock::start_running(),
                stdin: None,
                state: RootState::IdleForTurn,
                exec_seq: 1,
                cwd: f.wt.planned_path().to_owned(),
                single_turn: true,
                launcher: None,
                on_running: None,
                exec: None,
            };
            let inner = &f.kernel.inner;
            inner
                .roots
                .lock()
                .map_err(|_| "lock")?
                .insert(f.goal.clone(), Arc::new(Mutex::new(live)));
            let lock = inner.coord.goal_lock(&f.goal);
            let guard = lock.lock().map_err(|_| "goal lock")?;
            let result = perform_handoff_locked(inner, &f.goal, &f.pid, "turn_limit");
            drop(guard);
            let error = result.err().ok_or("missing program must cause failure")?;
            let text = error.to_string();
            assert!(!text.contains("unverified worktree path"), "{text}");
            assert!(!text.contains("rollback failed"), "{text}");
            let old: String =
                conn.query_row("SELECT state FROM processes WHERE generation=1", [], |r| {
                    r.get(0)
                })?;
            let (new_state, new_path): (String, String) = conn.query_row(
                "SELECT state,worktree_path FROM processes WHERE generation=2",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!(old, "REAPED");
            assert_eq!(new_state, "REAPED", "inherited={inherited}");
            assert_eq!(Path::new(&new_path) == f.wt.planned_path(), inherited);
            assert!(
                f.kernel.live_process_ids()?.is_empty(),
                "inherited={inherited} live handles must be 0"
            );
            assert!(
                f.marker.exists(),
                "inherited={inherited} worktree must remain"
            );
            assert!(git(
                &f.root,
                &[
                    "show-ref",
                    "--verify",
                    "--quiet",
                    "refs/heads/lockbay/proc-r1"
                ]
            ));
            assert_eq!(
                f.kernel
                    .gc_worktrees(&f.root, std::time::Duration::ZERO)?
                    .worktrees_removed,
                0,
                "inherited={inherited} active-goal inherited worktree must be retained"
            );
            assert!(f.marker.exists());
            assert!(git(
                &f.root,
                &[
                    "show-ref",
                    "--verify",
                    "--quiet",
                    "refs/heads/lockbay/proc-r1"
                ]
            ));
        }
        Ok(())
    }
}
