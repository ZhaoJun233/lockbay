use super::{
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

/// 复用 `worktrees::Worktree::complete_snapshot` 安全冻结 Worker 提交（禁 hooks/fsmonitor、剥离受保护 env-link、带超时与 `CREATE_NO_WINDOW`）。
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
    let matches = match candidate {
        Some(arc) => {
            arc.lock()
                .map_err(|_| E::Conflict("root lock poisoned".into()))?
                .process_id
                == *proc_id
        }
        None => false,
    };
    let removed = if matches {
        let arc = inner
            .roots
            .lock()
            .map_err(|_| E::Conflict("root registry poisoned".into()))?
            .get(&cfg.goal_id)
            .cloned();
        match arc {
            Some(cur)
                if cur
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
                    Some(current) if Arc::ptr_eq(current, &cur) => roots.remove(&cfg.goal_id),
                    _ => None,
                }
            }
            _ => None,
        }
    } else {
        None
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
        board
            .cancel_open_asks(proc_id)
            .map_err(crate::tasks::map_board_err)?;
        reap_in_db(
            inner,
            board,
            &cfg.workspace_id,
            proc_id,
            (ProcessState::Failed, "Root monitor panicked".into()),
        )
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

/// 以真实退出码 + 协议终帧 + stderr + 取消标记合并子进程终态；Reviewer 无 verdict 绝不判 Completed。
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
    let snapshot_commit =
        if next_state == ProcessState::Completed && meta.kind == ProcessKind::Worker {
            match freeze_worker_snapshot(&meta.repo_root, &meta.proc_id) {
                Ok(sha) => Some(sha),
                Err(error) => {
                    tracing::error!(%error,"worker snapshot failed");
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
}
