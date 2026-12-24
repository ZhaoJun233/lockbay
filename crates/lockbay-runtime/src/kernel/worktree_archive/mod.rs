//! Worktree archive ledger: single-start TTL retention, lifecycle CAS, checked teardown.

mod goal;
mod prepared;
mod removal;
mod retention;
mod states;
mod transition;
mod types;

pub(crate) use goal::archive_goal_worktrees;
pub(crate) use prepared::{record_prepared_worktree, record_worker_spawned};
pub(crate) use removal::{mark_worktree_merged_removed, verify_teardown_ownership};
pub(crate) use retention::{
    RetainRequest, finish_spawn_rollback, retain_worktree_at, retain_worktree_once,
};
pub(crate) use states::{
    mark_worktree_running, mark_worktree_snapshot_ready, mark_worktree_unresolved,
};
pub(crate) use transition::{Step, TransitionFields, apply_step};
pub(crate) use types::{PreparedWorktreeSpec, UnresolvedSpec, WorktreeKey, branch_from_path};

use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use chrono::{DateTime, Datelike, SecondsFormat, Utc};
use std::{path::Path, time::Duration};

pub(crate) const DEFAULT_WORKTREE_TTL_MS: u64 = super::DEFAULT_WORKTREE_TTL_SECS * 1000;
const MAX_WORKTREE_TTL_MS: u64 = 7 * 24 * 3_600 * 1_000;

#[derive(Clone, Copy)]
pub(crate) struct ArchiveContext<'a> {
    pub repo_root: &'a Path,
    pub db_path: &'a Path,
    pub workspace_id: &'a str,
    pub now_rfc3339: &'a str,
    pub ttl_ms: u64,
}

pub(crate) fn now_utc_rfc3339() -> Result<String> {
    format_timestamp(Utc::now())
}

pub(crate) fn canonicalize_timestamp(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(E::Invalid("timestamp must be non-empty".into()));
    }
    let parsed = DateTime::parse_from_rfc3339(trimmed)
        .map_err(|err| E::Invalid(format!("invalid RFC3339 timestamp '{trimmed}': {err}")))?;
    format_timestamp(parsed.with_timezone(&Utc))
}

pub(crate) fn parse_timestamp(raw: &str) -> Result<DateTime<Utc>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(E::Invalid("timestamp must be non-empty".into()));
    }
    DateTime::parse_from_rfc3339(trimmed)
        .map(|ts| ts.with_timezone(&Utc))
        .map_err(|err| E::Invalid(format!("invalid RFC3339 timestamp '{trimmed}': {err}")))
}

fn format_timestamp(ts: DateTime<Utc>) -> Result<String> {
    if !(1..=9999).contains(&ts.year()) {
        return Err(E::Invalid(
            "timestamp year must stay within four-digit UTC range".into(),
        ));
    }
    Ok(ts.to_rfc3339_opts(SecondsFormat::Millis, true))
}

pub(crate) fn deadline_after(retained_at: &str, ttl_ms: u64) -> Result<String> {
    let base = parse_timestamp(retained_at)?;
    let millis = i64::try_from(ttl_ms).map_err(|_| E::Invalid("ttl_ms out of range".into()))?;
    let expires = base
        .checked_add_signed(chrono::Duration::milliseconds(millis))
        .ok_or_else(|| E::Invalid("expires_at overflow".into()))?;
    format_timestamp(expires)
}

pub(crate) fn duration_to_ms(ttl: Duration) -> Result<u64> {
    u64::try_from(ttl.as_millis()).map_err(|_| E::Invalid("ttl out of range".into()))
}

/// 生效归档 TTL：与 daemon 一致读取 `LOCKBAY_WORKTREE_TTL_MS`，非法值显式报错。
pub(crate) fn effective_ttl_ms() -> Result<u64> {
    match std::env::var("LOCKBAY_WORKTREE_TTL_MS") {
        Ok(raw) => {
            let parsed = raw
                .trim()
                .parse::<u64>()
                .map_err(|err| E::Invalid(format!("invalid LOCKBAY_WORKTREE_TTL_MS: {err}")))?;
            Ok(parsed.min(MAX_WORKTREE_TTL_MS))
        }
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_WORKTREE_TTL_MS),
        Err(err) => Err(E::Invalid(format!(
            "invalid LOCKBAY_WORKTREE_TTL_MS: {err}"
        ))),
    }
}

pub(crate) fn head_oid(repo_root: &Path) -> Result<Option<String>> {
    let mut cmd = std::process::Command::new("git");
    cmd.args(["rev-parse", "--verify", "--quiet", "HEAD"])
        .current_dir(repo_root)
        .env_clear()
        .envs(crate::child_env::inherited())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_REPLACE_OBJECTS", "1");
    let out = crate::git_exec::run(
        &mut cmd,
        crate::git_exec::GitPolicy {
            timeout: Duration::from_secs(10),
            stdout_limit: 1024,
            stderr_limit: 1024,
            truncate_stdout: false,
            cancel: Some(crate::git_exec::shutdown_flag()),
        },
    )
    .map_err(|err| E::Conflict(format!("git HEAD lookup failed: {err:?}")))?;
    if !out.status.success() {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let sha = text.trim();
    Ok((!sha.is_empty()).then(|| sha.to_owned()))
}

/// 记录 Worker 生命周期结果：成功冻结写 snapshot_ready，失败/取消落保留态。
pub(in crate::kernel) fn archive_child_worktree(
    meta: &super::child_monitor::ChildMeta,
    state: lockbay_core::ProcessState,
    snapshot_oid: Option<&str>,
    reason: &str,
) -> Result<()> {
    if meta.kind != lockbay_core::ProcessKind::Worker {
        return Ok(());
    }
    let now = now_utc_rfc3339()?;
    let board = crate::kernel::board_pool::checkout(&meta.db_path).map_err(map_board_err)?;
    let key = WorktreeKey {
        workspace_id: &meta.workspace_id,
        worktree_id: meta.proc_id.as_str(),
    };
    let state = match state {
        lockbay_core::ProcessState::Completed => {
            let oid = snapshot_oid
                .filter(|sha| super::review_bundle::is_valid_sha40(sha))
                .ok_or_else(|| E::Conflict("worker completed without valid snapshot".into()))?;
            mark_worktree_snapshot_ready(&board, key, oid, &now)?;
            return Ok(());
        }
        lockbay_core::ProcessState::Failed => lockbay_store::WorktreeRecordState::FailedRetained,
        lockbay_core::ProcessState::Cancelled => {
            lockbay_store::WorktreeRecordState::CancelledRetained
        }
        other => {
            return Err(E::Invalid(format!(
                "unsupported worker archive state: {}",
                other.as_str()
            )));
        }
    };
    retain_worktree_once(
        &board,
        &RetainRequest {
            workspace_id: key.workspace_id,
            worktree_id: key.worktree_id,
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
    use crate::worktrees::Worktree;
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

    fn init_repo(root: &Path) -> TestResult {
        fs::create_dir_all(root)?;
        git(root, &["init", "-b", "main"])?;
        git(root, &["config", "user.name", "Test"])?;
        git(root, &["config", "user.email", "t@local"])?;
        git(root, &["commit", "--allow-empty", "-m", "base"])
    }

    fn create_goal(board: &mut Blackboard, ws: &str, goal_id: &GoalId) -> TestResult {
        board.create_goal(&NewGoal {
            goal_id: goal_id.clone(),
            workspace_id: ws.to_owned(),
            title: "T".into(),
            prompt: "P".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: Limits::default(),
        })?;
        Ok(())
    }

    fn add_worker(
        board: &mut Blackboard,
        root: &Path,
        goal_id: &GoalId,
        raw_pid: &str,
    ) -> std::result::Result<ProcessId, Box<dyn std::error::Error>> {
        let pid: ProcessId = raw_pid.parse()?;
        let path = Worktree::locate(root, pid.as_safe_id())?
            .planned_path()
            .display()
            .to_string();
        board.create_process(&NewProcess {
            process_id: pid.clone(),
            goal_id: goal_id.clone(),
            parent_id: None,
            kind: ProcessKind::Root,
            isolation_mode: IsolationMode::Worktree,
            context_mode: ContextMode::Persistent,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            depth: 0,
            generation: 1,
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            worktree_path: Some(path),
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
        Ok(pid)
    }

    fn seed(
        root: &Path,
        raw_pid: &str,
    ) -> std::result::Result<(String, GoalId, ProcessId), Box<dyn std::error::Error>> {
        let ws = WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string();
        let goal_id: GoalId = "goal-1".parse()?;
        let db = root.join(".harness/blackboard.db");
        let mut board = Blackboard::new(&db)?;
        create_goal(&mut board, &ws, &goal_id)?;
        let pid = add_worker(&mut board, root, &goal_id, raw_pid)?;
        Ok((ws, goal_id, pid))
    }

    #[test]
    fn timestamps_canonicalize_to_fixed_utc_millis_lexical_order() -> TestResult {
        assert_eq!(
            canonicalize_timestamp("2026-01-01T00:00:00+00:00")?,
            "2026-01-01T00:00:00.000Z"
        );
        assert_eq!(
            canonicalize_timestamp("2026-01-01T08:00:00+08:00")?,
            "2026-01-01T00:00:00.000Z"
        );
        let early = canonicalize_timestamp("2026-01-01T00:00:00.999Z")?;
        let late = canonicalize_timestamp("2026-01-01T00:00:01.000Z")?;
        assert!(early < late);
        assert_eq!(deadline_after(&early, 2)?, "2026-01-01T00:00:01.001Z");
        assert_eq!(deadline_after(&early, 1)?, late);
        assert!(canonicalize_timestamp("not-a-timestamp").is_err());
        assert!(canonicalize_timestamp("  ").is_err());
        Ok(())
    }

    #[test]
    fn retain_worktree_once_is_single_start_and_never_refreshes_after_restart() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        let (ws, goal_id, pid) = seed(&root, "proc-r1")?;
        let db = root.join(".harness/blackboard.db");
        let now = "2026-01-01T00:00:00.000Z";
        let board = Blackboard::new(&db)?;
        let record = retain_worktree_once(
            &board,
            &RetainRequest {
                workspace_id: &ws,
                worktree_id: pid.as_str(),
                state: WorktreeRecordState::FailedRetained,
                now_rfc3339: now,
                ttl_ms: 5_000,
                reason: "initial",
                last_error: None,
            },
        )?;
        assert_eq!(record.state, WorktreeRecordState::FailedRetained);
        assert_eq!(record.retained_at.as_deref(), Some(now));
        assert_eq!(
            record.expires_at.as_deref(),
            Some("2026-01-01T00:00:05.000Z")
        );
        assert_eq!(record.process_id.as_deref(), Some(pid.as_str()));
        assert_eq!(record.goal_id.as_deref(), Some(goal_id.as_str()));
        assert_eq!(record.generation, Some(1));
        assert_eq!(record.branch, format!("lockbay/{}", pid.as_str()));
        drop(board);

        // Simulate daemon restart: new connection and later clock must not refresh TTL.
        let board = Blackboard::new(&db)?;
        let repeated = retain_worktree_once(
            &board,
            &RetainRequest {
                workspace_id: &ws,
                worktree_id: pid.as_str(),
                state: WorktreeRecordState::FailedRetained,
                now_rfc3339: "2026-01-01T00:00:30.000Z",
                ttl_ms: 60_000,
                reason: "retry",
                last_error: None,
            },
        )?;
        assert_eq!(repeated.retained_at.as_deref(), Some(now));
        assert_eq!(
            repeated.expires_at.as_deref(),
            Some("2026-01-01T00:00:05.000Z")
        );
        let switched = retain_worktree_once(
            &board,
            &RetainRequest {
                workspace_id: &ws,
                worktree_id: pid.as_str(),
                state: WorktreeRecordState::CrashRetained,
                now_rfc3339: "2026-01-01T00:00:40.000Z",
                ttl_ms: 90_000,
                reason: "crash",
                last_error: None,
            },
        )?;
        assert_eq!(switched.state, WorktreeRecordState::CrashRetained);
        assert_eq!(switched.retained_at.as_deref(), Some(now));
        assert_eq!(
            switched.expires_at.as_deref(),
            Some("2026-01-01T00:00:05.000Z")
        );

        let pid2 = add_worker(&mut Blackboard::new(&db)?, &root, &goal_id, "proc-r2")?;
        let zero = retain_worktree_once(
            &board,
            &RetainRequest {
                workspace_id: &ws,
                worktree_id: pid2.as_str(),
                state: WorktreeRecordState::CancelledRetained,
                now_rfc3339: "2026-01-01T00:00:10.000Z",
                ttl_ms: 0,
                reason: "zero",
                last_error: None,
            },
        )?;
        assert_eq!(
            zero.retained_at.as_deref(),
            Some("2026-01-01T00:00:10.000Z")
        );
        assert_eq!(zero.expires_at.as_deref(), Some("2026-01-01T00:00:10.000Z"));
        Ok(())
    }

    #[test]
    fn prepared_and_unresolved_records_keep_ownership_and_read_only_unresolved() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        let (ws, _goal, pid) = seed(&root, "proc-r1")?;
        let db = root.join(".harness/blackboard.db");
        let board = Blackboard::new(&db)?;
        let prepared = record_prepared_worktree(
            &board,
            &PreparedWorktreeSpec {
                workspace_id: &ws,
                worktree_id: pid.as_str(),
                process_id: Some(pid.as_str()),
                goal_id: Some("goal-1"),
                generation: Some(1),
                branch: Some("lockbay/proc-r1"),
                base_oid: Some("0123456789abcdef0123456789abcdef01234567"),
                now_rfc3339: "2026-01-01T00:00:00Z",
            },
        )?;
        assert_eq!(prepared.state, WorktreeRecordState::Prepared);
        assert_eq!(
            prepared.base_oid.as_deref(),
            Some("0123456789abcdef0123456789abcdef01234567")
        );
        assert_eq!(prepared.created_at, "2026-01-01T00:00:00.000Z");
        assert_eq!(
            mark_worktree_running(
                &board,
                WorktreeKey {
                    workspace_id: &ws,
                    worktree_id: pid.as_str()
                },
                "2026-01-01T00:00:01Z"
            )?
            .state,
            WorktreeRecordState::Running
        );
        let unresolved = mark_worktree_unresolved(
            &board,
            &UnresolvedSpec {
                workspace_id: &ws,
                worktree_id: "proc-orphan1",
                branch: "lockbay/proc-orphan1",
                reason: "unregistered worktree directory",
                now_rfc3339: "2026-01-01T00:00:02Z",
            },
        )?;
        assert_eq!(unresolved.state, WorktreeRecordState::Unresolved);
        assert_eq!(
            unresolved.reason.as_deref(),
            Some("unregistered worktree directory")
        );
        assert!(unresolved.retained_at.is_none() && unresolved.expires_at.is_none());
        let again = mark_worktree_unresolved(
            &board,
            &UnresolvedSpec {
                workspace_id: &ws,
                worktree_id: "proc-orphan1",
                branch: "lockbay/proc-orphan1",
                reason: "other",
                now_rfc3339: "2026-01-01T00:00:03Z",
            },
        )?;
        assert_eq!(again.revision, unresolved.revision);
        assert!(
            mark_worktree_unresolved(
                &board,
                &UnresolvedSpec {
                    workspace_id: &ws,
                    worktree_id: pid.as_str(),
                    branch: "lockbay/proc-r1",
                    reason: "conflict",
                    now_rfc3339: "2026-01-01T00:00:04Z",
                },
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn merged_removed_tears_down_only_after_confirmation_and_keeps_artifacts_on_check_failure()
    -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        init_repo(&root)?;
        let (ws, goal_id, pid) = seed(&root, "proc-r1")?;
        let db = root.join(".harness/blackboard.db");
        let wt = Worktree::locate(&root, pid.as_safe_id())?;
        wt.create(None)?;
        let path = wt.planned_path().to_path_buf();
        let oid = head_oid(&path)?.ok_or("missing worktree HEAD")?;
        let board = Blackboard::new(&db)?;
        let key = WorktreeKey {
            workspace_id: &ws,
            worktree_id: pid.as_str(),
        };
        mark_worktree_running(&board, key, "2026-01-01T00:00:01Z")?;
        let row = mark_worktree_snapshot_ready(&board, key, &oid, "2026-01-01T00:00:02Z")?;
        let reserved =
            board.reserve_worktree_merge(&row, "merge-1", "2026-01-01T00:00:03Z", |_| Ok(()))?;
        drop(board);
        let now = "2026-01-01T00:00:04.000Z";
        let ctx = ArchiveContext {
            repo_root: &root,
            db_path: &db,
            workspace_id: &ws,
            now_rfc3339: now,
            ttl_ms: 1_000,
        };
        assert!(mark_worktree_merged_removed(&ctx, &reserved, "merged")?);
        assert!(!path.exists());
        let branch = format!("refs/heads/lockbay/{}", pid.as_str());
        assert!(
            !std::process::Command::new("git")
                .current_dir(&root)
                .args(["show-ref", "--verify", "--quiet", &branch])
                .status()?
                .success()
        );
        let board = Blackboard::new(&db)?;
        let removed = board
            .get_worktree_record(&ws, pid.as_str())?
            .ok_or("missing removed record")?;
        assert_eq!(removed.state, WorktreeRecordState::Removed);
        assert!(removed.retained_at.is_none() && removed.expires_at.is_none());

        // Corrupt ownership before teardown: must fail and never mark removed.
        let pid2 = add_worker(&mut Blackboard::new(&db)?, &root, &goal_id, "proc-r2")?;
        let wt2 = Worktree::locate(&root, pid2.as_safe_id())?;
        wt2.create(None)?;
        let path2 = wt2.planned_path().to_path_buf();
        let board = Blackboard::new(&db)?;
        let key2 = WorktreeKey {
            workspace_id: &ws,
            worktree_id: pid2.as_str(),
        };
        mark_worktree_running(&board, key2, "2026-01-01T00:00:05Z")?;
        let row = mark_worktree_snapshot_ready(&board, key2, &oid, "2026-01-01T00:00:06Z")?;
        let reserved2 =
            board.reserve_worktree_merge(&row, "merge-2", "2026-01-01T00:00:07Z", |_| Ok(()))?;
        drop(board);
        fs::remove_file(path2.join(".git"))?;
        let error = mark_worktree_merged_removed(&ctx, &reserved2, "merged")
            .err()
            .ok_or("ownership failure must error")?;
        assert!(
            error.to_string().contains("ownership") || error.to_string().contains("Worktree"),
            "{error}"
        );
        assert!(path2.is_dir());
        let board = Blackboard::new(&db)?;
        let kept = board
            .get_worktree_record(&ws, pid2.as_str())?
            .ok_or("missing kept record")?;
        assert_eq!(kept.state, WorktreeRecordState::FailedRetained);
        assert!(kept.last_error.is_some());
        Ok(())
    }

    #[test]
    fn review_bundle_cleanup_and_worktree_retention_are_independent() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        init_repo(&root)?;
        let (ws, goal_id, pid) = seed(&root, "proc-r1")?;
        let wt = Worktree::locate(&root, pid.as_safe_id())?;
        wt.create(None)?;
        let marker = wt.planned_path().join("kept.txt");
        fs::write(&marker, "keep")?;
        let bundle = super::super::review_bundle::bundle_path(&root, &goal_id, &pid);
        if let Some(parent) = bundle.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&bundle, "{}")?;
        let db = root.join(".harness/blackboard.db");
        let board = Blackboard::new(&db)?;
        let key = WorktreeKey {
            workspace_id: &ws,
            worktree_id: pid.as_str(),
        };
        let _ = mark_worktree_running(&board, key, "2026-01-01T00:00:01Z")?;
        let _ = retain_worktree_once(
            &board,
            &RetainRequest {
                workspace_id: &ws,
                worktree_id: pid.as_str(),
                state: WorktreeRecordState::FailedRetained,
                now_rfc3339: "2026-01-01T00:00:02Z",
                ttl_ms: 1_000,
                reason: "failed",
                last_error: None,
            },
        )?;
        assert!(
            bundle.is_file(),
            "retaining worktree must not delete review bundle"
        );
        assert!(marker.is_file());
        super::super::review_bundle::cleanup_review_bundle(&root, &goal_id, &pid)?;
        assert!(
            !bundle.exists(),
            "review bundle cleanup must remove bundle only"
        );
        assert!(marker.is_file());
        let record = board
            .get_worktree_record(&ws, pid.as_str())?
            .ok_or("record missing")?;
        assert_eq!(record.state, WorktreeRecordState::FailedRetained);
        Ok(())
    }

    #[test]
    fn finish_spawn_rollback_tombstones_empty_prepared_and_retains_failed_delete() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = dunce::canonicalize(temp.path())?;
        let (ws, goal_id, pid) = seed(&root, "proc-r1")?;
        let db = root.join(".harness/blackboard.db");
        let board = Blackboard::new(&db)?;
        let key = WorktreeKey {
            workspace_id: &ws,
            worktree_id: pid.as_str(),
        };
        let _ = mark_worktree_running(&board, key, "2026-01-01T00:00:01Z")?;
        drop(board);
        finish_spawn_rollback(&db, &ws, pid.as_str(), Ok(()))?;
        let board = Blackboard::new(&db)?;
        let removed = board
            .get_worktree_record(&ws, pid.as_str())?
            .ok_or("record missing")?;
        assert_eq!(removed.state, WorktreeRecordState::Removed);
        assert!(removed.retained_at.is_none());

        let pid2 = add_worker(&mut Blackboard::new(&db)?, &root, &goal_id, "proc-r2")?;
        let board = Blackboard::new(&db)?;
        let _ = mark_worktree_running(
            &board,
            WorktreeKey {
                workspace_id: &ws,
                worktree_id: pid2.as_str(),
            },
            "2026-01-01T00:00:02Z",
        )?;
        drop(board);
        let original = crate::artifacts::ArtifactError::Conflict("delete failed".into());
        assert!(finish_spawn_rollback(&db, &ws, pid2.as_str(), Err(original)).is_err());
        let board = Blackboard::new(&db)?;
        let retained = board
            .get_worktree_record(&ws, pid2.as_str())?
            .ok_or("record missing")?;
        assert_eq!(retained.state, WorktreeRecordState::FailedRetained);
        assert_eq!(retained.last_error.as_deref(), Some("delete failed"));
        Ok(())
    }
}
