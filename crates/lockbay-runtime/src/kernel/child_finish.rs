use super::{
    budget_children::retain_crash_worktree,
    budget_tracker::flush_usage_state,
    child_monitor::ChildMeta,
    child_settlement::finish_child,
    exit_merge::{
        ExitDisposition, ExitRole, ExitSignals, TerminalFrameOutcome, merge_exit_outcome,
        verdict_satisfied,
    },
    handoff::reap_in_db,
    root_guard::RootConfig,
    service::KernelInner,
    worktree_archive::archive_child_worktree,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    worktrees::Worktree,
};
use lockbay_core::{GoalId, ProcessId, ProcessKind, ProcessState};
use std::{
    path::Path,
    sync::{Arc, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};
pub(super) fn freeze_worker_snapshot(
    repo_root: &Path,
    proc_id: &ProcessId,
) -> crate::artifacts::Result<String> {
    Worktree::locate(repo_root, proc_id.as_safe_id())?.complete_snapshot()
}
pub(super) fn settle_child_panic(inner: &Arc<KernelInner>, meta: &ChildMeta) -> Result<()> {
    flush_usage_state(&meta.db_path, &meta.goal_id, &meta.proc_id)?;
    if let Some(arc) = inner.children.remove(&meta.proc_id) {
        let mut child = arc
            .lock()
            .map_err(|_| E::Conflict("child lock poisoned".into()))?;
        inner
            .budgets
            .add_retired_ms(&meta.goal_id, child.clock.elapsed_ms());
        child.kill_tree();
    }
    inner.tokens.revoke_process(&meta.proc_id);
    inner.coord.forget_process(&meta.proc_id);
    finish_child(
        inner,
        meta,
        ProcessState::Failed,
        "Child monitor panicked".into(),
        None,
    );
    archive_child_worktree(meta, ProcessState::Failed, None, "Child monitor panicked")?;
    Ok(())
}
pub(super) fn settle_root_panic(
    inner: &Arc<KernelInner>,
    cfg: &RootConfig,
    proc_id: &ProcessId,
) -> Result<()> {
    flush_usage_state(&cfg.db_path, &cfg.goal_id, proc_id)?;
    inner.tokens.revoke_process(proc_id);
    inner.coord.forget_process(proc_id);
    let candidate = inner
        .roots
        .lock()
        .map_err(|_| E::Conflict("root registry poisoned".into()))?
        .get(&cfg.goal_id)
        .cloned();
    let removed = match candidate {
        Some(arc)
            if arc
                .lock()
                .map_err(|_| E::Conflict("root lock poisoned".into()))?
                .process_id
                == *proc_id =>
        {
            let mut roots = inner
                .roots
                .lock()
                .map_err(|_| E::Conflict("root registry poisoned".into()))?;
            match roots.get(&cfg.goal_id) {
                Some(current) if Arc::ptr_eq(current, &arc) => roots.remove(&cfg.goal_id),
                _ => None,
            }
        }
        _ => None,
    };
    if let Some(arc) = removed {
        let mut live = arc
            .lock()
            .map_err(|_| E::Conflict("root lock poisoned".into()))?;
        inner
            .budgets
            .add_retired_ms(&cfg.goal_id, live.clock.elapsed_ms());
        live.kill_tree();
    }
    cfg.terminals
        .mark_process_channel_ended(proc_id.as_safe_id());
    inner.with_board(&cfg.db_path, |board| {
        super::control_events::cancel_open_asks(inner, board, &cfg.workspace_id, proc_id)?;
        reap_in_db(
            inner,
            board,
            &cfg.workspace_id,
            proc_id,
            (ProcessState::Failed, "Root monitor panicked".into()),
        )?;
        retain_crash_worktree(board, &cfg.workspace_id, proc_id, "root_panic")
    })?;
    inner.children.notify_changed();
    Ok(())
}
fn reviewer_has_verdict(
    db_path: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> std::result::Result<bool, lockbay_store::BoardError> {
    let board = lockbay_store::Blackboard::read_snapshot(db_path)?;
    Ok(board
        .list_verdicts(goal_id)?
        .iter()
        .any(|row| row.reviewer_process_id == *proc_id))
}
fn resolve_child_outcome(meta: &ChildMeta, disposition: ExitDisposition) -> (ProcessState, String) {
    match disposition {
        ExitDisposition::Cancelled => (ProcessState::Cancelled, format!("{} cancelled", meta.kind)),
        ExitDisposition::Completed => {
            let reviewer = meta.kind == ProcessKind::Reviewer;
            let verdict_present = !reviewer
                || match reviewer_has_verdict(&meta.db_path, &meta.goal_id, &meta.proc_id) {
                    Ok(found) => found,
                    Err(error) => {
                        tracing::error!(%error,"verdict unavailable");
                        return (ProcessState::Failed, "Reviewer verdict read failed".into());
                    }
                };
            if verdict_satisfied(reviewer, verdict_present) {
                (
                    ProcessState::Completed,
                    format!("{} completed cleanly", meta.kind),
                )
            } else {
                (
                    ProcessState::Failed,
                    "Reviewer exited without verdict".to_owned(),
                )
            }
        }
        ExitDisposition::Failed { summary } => {
            (ProcessState::Failed, format!("{} {summary}", meta.kind))
        }
        other => (ProcessState::Failed, format!("{} {other:?}", meta.kind)),
    }
}
pub(super) fn reap_exited_child(
    inner: &Arc<KernelInner>,
    meta: &ChildMeta,
    outcome: TerminalFrameOutcome,
    stderr_present: bool,
) -> Result<()> {
    let cancelled = meta.cancel.load(Ordering::Acquire);
    let removed = inner.children.remove(&meta.proc_id);
    let mut exited = false;
    let mut exit_ok = false;
    let mut exit_code: Option<i32> = None;
    if let Some(arc) = removed {
        let mut child = arc
            .lock()
            .map_err(|_| E::Conflict("child lock poisoned".into()))?;
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            match child.handle.try_wait() {
                Ok(Some(facts)) => {
                    exited = true;
                    exit_ok = facts.success;
                    exit_code = facts.exit_code;
                    break;
                }
                Ok(None) => thread::sleep(Duration::from_millis(20)),
                Err(error) => {
                    tracing::error!(%error, "child wait failed");
                    break;
                }
            }
        }
        inner
            .budgets
            .add_retired_ms(&meta.goal_id, child.clock.elapsed_ms());
        child.kill_tree();
    }
    inner.tokens.revoke_process(&meta.proc_id);
    inner.coord.forget_process(&meta.proc_id);
    flush_usage_state(&meta.db_path, &meta.goal_id, &meta.proc_id)?;
    let signals = ExitSignals {
        exited,
        exit_success: exit_ok,
        exit_code,
        protocol_terminal: outcome != TerminalFrameOutcome::None,
        stderr_present,
        cancelled,
    };
    let (next_state, summary) = resolve_child_outcome(
        meta,
        merge_exit_outcome(signals, ExitRole::DerivedChild, outcome),
    );
    let summary = super::redaction::redact_text(&summary);
    let reservation = (meta.kind == ProcessKind::Worker)
        .then(|| inner.lock_worktree_arbiter())
        .transpose()?;
    let snapshot_commit = if next_state == ProcessState::Completed
        && meta.kind == ProcessKind::Worker
    {
        match freeze_worker_snapshot(&meta.repo_root, &meta.proc_id) {
            Ok(sha) => Some(sha),
            Err(error) => {
                tracing::error!(%error,"worker snapshot failed");
                archive_child_worktree(meta, ProcessState::Failed, None, "Worker snapshot failed")?;
                drop(reservation);
                finish_child(
                    inner,
                    meta,
                    ProcessState::Failed,
                    "Worker snapshot failed".into(),
                    None,
                );
                return Ok(());
            }
        }
    } else {
        None
    };
    archive_child_worktree(meta, next_state, snapshot_commit.as_deref(), &summary)?;
    drop(reservation);
    finish_child(inner, meta, next_state, summary, snapshot_commit);
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .ok();
        let Some(out) = out else {
            panic!("git command failed to spawn");
        };
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    #[test]
    fn freeze_worker_snapshot_skips_git_hooks_and_excludes_protected_env_files() {
        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let repo = temp.path().join("repo");
        let _ = fs::create_dir_all(&repo);
        git(&repo, &["init", "-b", "main"]);
        git(&repo, &["config", "user.name", "Test"]);
        git(&repo, &["config", "user.email", "t@local"]);
        let _ = fs::write(repo.join("README.md"), "hello\n");
        let _ = fs::write(repo.join(".env"), "SECRET=123\n");
        git(&repo, &["add", "README.md"]);
        git(&repo, &["commit", "-m", "init"]);

        let marker = temp.path().join("hook_ran.txt");
        let hook_path = repo.join(".git/hooks/pre-commit");
        let _ = fs::write(
            &hook_path,
            format!(
                "#!/bin/sh\necho PWNED > \"{}\"\nexit 1\n",
                marker.to_string_lossy().replace('\\', "/")
            ),
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&hook_path, fs::Permissions::from_mode(0o755));
        }

        let proc_id: ProcessId = "proc-snaptest1".parse().unwrap_or_else(|_| unreachable!());
        let wt = Worktree::locate(&repo, proc_id.as_safe_id()).ok();
        let Some(wt) = wt else {
            panic!("locate worktree failed");
        };
        assert!(wt.create(None).is_ok());
        let wt_dir = repo.join(".lockbay/worktrees").join(proc_id.as_str());
        let _ = fs::write(wt_dir.join("work.txt"), "safe change\n");
        let _ = fs::write(wt_dir.join(".env"), "LEAK=should-not-commit\n");

        let sha = freeze_worker_snapshot(&repo, &proc_id);
        let Ok(sha) = sha else {
            panic!("freeze_worker_snapshot returned None");
        };
        assert_eq!(sha.len(), 40);
        assert!(!marker.exists(), "pre-commit hook must NEVER execute");
        let files = git(&repo, &["show", "--pretty=", "--name-only", &sha]);
        assert!(files.contains("work.txt"), "expected work.txt in {files}");
        assert!(
            !files.contains(".env"),
            "protected .env must NOT be committed: {files}"
        );
    }

    #[test]
    fn reviewer_without_recorded_verdict_is_never_treated_as_pass() {
        let temp = tempdir().ok();
        let Some(temp) = temp else {
            panic!("tempdir failed");
        };
        let gid: GoalId = "goal-rv1".parse().unwrap_or_else(|_| unreachable!());
        let pid: ProcessId = "proc-rv1".parse().unwrap_or_else(|_| unreachable!());
        let missing = temp.path().join("missing-review-db");
        assert!(reviewer_has_verdict(&missing, &gid, &pid).is_err());
        assert!(!missing.exists());
        assert!(!verdict_satisfied(true, false));
    }

    #[test]
    fn root_panic_archives_active_worktree_once_as_crash_retained()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use crate::kernel::{
            AgentOsKernel,
            paths::PathScope,
            policy_gate::{PolicyContext, PolicyGate},
            worktree_archive::{
                PreparedWorktreeSpec, WorktreeKey, mark_worktree_running, record_prepared_worktree,
            },
        };
        use lockbay_core::{CapMask, IsolationMode, PermissionMode, ProcessKind, ProcessState};
        use lockbay_store::{
            Blackboard, NewGoal, NewProcess, ProcessStatePatch, WorktreeRecordState,
        };
        let temp = tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        let data = root.join("data");
        fs::create_dir_all(&data)?;
        let db = root.join(".harness/blackboard.db");
        let ws = lockbay_core::WorkspaceId::for_resolved_root(&root.to_string_lossy()).to_string();
        let gid: GoalId = "goal-root-panic".parse()?;
        let pid: ProcessId = "proc-root1".parse()?;
        let wt_path = root.join(".lockbay/worktrees").join(pid.as_str());
        fs::create_dir_all(&wt_path)?;
        {
            let mut board = Blackboard::new(&db)?;
            board.create_goal(&NewGoal {
                goal_id: gid.clone(),
                workspace_id: ws.clone(),
                title: "Panic".into(),
                prompt: "p".into(),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::Worktree,
                model_name: None,
                reasoning_effort: None,
                reference_dirs: vec![],
                usage_limits: lockbay_store::usage::Limits::default(),
            })?;
            board.create_process(&NewProcess {
                process_id: pid.clone(),
                goal_id: gid.clone(),
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::Worktree,
                context_mode: lockbay_core::ContextMode::Persistent,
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
                    branch: Some("lockbay/proc-root1"),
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
        let gate = PolicyGate::new(PolicyContext {
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::Worktree,
            scope: PathScope::new(&root, vec![])?,
        })?;
        let cfg = RootConfig {
            workspace_id: ws.clone(),
            repo_root: root.clone(),
            db_path: db.clone(),
            goal_id: gid.clone(),
            prompt: "p".into(),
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
            policy_gate: gate,
            max_exec_ms: None,
        };
        let kernel = AgentOsKernel::new(data, 0, None);
        settle_root_panic(&kernel.inner, &cfg, &pid)?;
        let snapshot = Blackboard::read_snapshot(&db)?;
        let process = snapshot.get_process(&pid)?.ok_or("process missing")?;
        assert_eq!(process.state, ProcessState::Reaped);
        let record = snapshot
            .get_worktree_record(&ws, pid.as_str())?
            .ok_or("worktree record missing")?;
        assert_eq!(record.state, WorktreeRecordState::CrashRetained);
        assert_eq!(record.reason.as_deref(), Some("root_panic"));
        assert!(record.retained_at.is_some() && record.expires_at.is_some());
        let first_retained = record.retained_at.clone();
        let first_expires = record.expires_at.clone();
        drop(snapshot);
        settle_root_panic(&kernel.inner, &cfg, &pid)?;
        let snapshot = Blackboard::read_snapshot(&db)?;
        let record = snapshot
            .get_worktree_record(&ws, pid.as_str())?
            .ok_or("worktree record missing")?;
        assert_eq!(record.retained_at, first_retained);
        assert_eq!(record.expires_at, first_expires);
        Ok(())
    }
}
