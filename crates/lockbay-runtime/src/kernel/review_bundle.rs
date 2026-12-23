use super::verify_cmd::{execute_verify_cmd, truncate_utf8};
use crate::{
    artifacts::{ArtifactError as E, Result},
    child_env,
    git_exec::{self, GitPolicy},
};
use lockbay_core::{GoalId, ProcessId, ProcessKind};
use lockbay_store::{GoalRecord, ProcessRecord};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

const MAX_DIFF_BYTES: usize = 64 * 1024;
const GIT_READ_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct ReviewBundle {
    pub goal_id: String,
    pub goal_prompt: String,
    pub target_process_id: Option<String>,
    pub snapshot_commit: Option<String>,
    pub base_commit: Option<String>,
    pub diff: String,
    pub diff_truncated: bool,
    pub verify_cmd: Option<String>,
    pub verify_exit_code: Option<i32>,
    pub verify_output: Option<String>,
    pub verify_truncated: bool,
}

pub(super) fn is_valid_sha40(sha: &str) -> bool {
    sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit())
}

fn run_git_bounded(
    dir: &Path,
    args: &[&str],
    stdout_limit: usize,
    truncate_stdout: bool,
) -> Option<(String, bool)> {
    let mut cmd = Command::new("git");
    cmd.args([
        "-c",
        "core.quotepath=false",
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "core.fsmonitor=false",
    ])
    .args(args)
    .current_dir(dir)
    .env_clear()
    .envs(child_env::inherited())
    .env("GIT_TERMINAL_PROMPT", "0")
    .env("GIT_NO_REPLACE_OBJECTS", "1");
    let out = git_exec::run(
        &mut cmd,
        GitPolicy {
            timeout: GIT_READ_TIMEOUT,
            stdout_limit,
            stderr_limit: 16 * 1024,
            truncate_stdout,
            cancel: Some(git_exec::shutdown_flag()),
        },
    )
    .ok()?;
    if !out.status.success() {
        return None;
    }
    let hit_cap = truncate_stdout && out.stdout.len() >= stdout_limit;
    Some((String::from_utf8_lossy(&out.stdout).into_owned(), hit_cap))
}

fn run_git_rev(dir: &Path, args: &[&str]) -> Option<String> {
    run_git_bounded(dir, args, 16 * 1024, false).map(|(s, _)| s.trim().to_owned())
}

fn compute_diff(repo_root: &Path, sha: &str) -> (Option<String>, String, bool) {
    let mut base = run_git_rev(repo_root, &["merge-base", "HEAD", sha]);
    if base.as_deref() == Some(sha) {
        let parent = format!("{sha}~1");
        base = run_git_rev(repo_root, &["rev-parse", "--verify", "--quiet", &parent]);
    }
    let stream_limit = MAX_DIFF_BYTES + 1;
    let (raw_diff, stream_trunc) = if let Some(ref b) = base {
        let range = format!("{b}..{sha}");
        run_git_bounded(
            repo_root,
            &["diff", "--no-ext-diff", &range],
            stream_limit,
            true,
        )
        .unwrap_or_default()
    } else {
        run_git_bounded(
            repo_root,
            &["show", "--format=", "--patch", sha],
            stream_limit,
            true,
        )
        .unwrap_or_default()
    };
    let (diff, post_trunc) = truncate_utf8(raw_diff, MAX_DIFF_BYTES);
    (base, diff, stream_trunc || post_trunc)
}

/// 构建全新零历史 Review Bundle：仅包含原始 Goal Prompt、冻结 commit Diff 与可选验证命令实际输出。
pub(super) fn build_review_bundle(
    repo_root: &Path,
    goal: &GoalRecord,
    target: Option<&ProcessRecord>,
    verify_cmd: Option<&str>,
) -> Result<ReviewBundle> {
    let snapshot_commit = if let Some(proc_rec) = target {
        if proc_rec.kind == ProcessKind::Worker {
            let sha = proc_rec
                .snapshot_commit
                .as_deref()
                .filter(|s| is_valid_sha40(s))
                .ok_or_else(|| {
                    E::Conflict(format!(
                        "Target worker {} has no valid frozen 40-hex snapshot_commit",
                        proc_rec.process_id
                    ))
                })?;
            let rev = format!("{sha}^{{commit}}");
            if run_git_rev(repo_root, &["rev-parse", "--verify", "--quiet", &rev]).is_none() {
                return Err(E::Conflict(format!(
                    "Snapshot commit '{sha}' not found in Git repository"
                )));
            }
            Some(sha.to_owned())
        } else {
            proc_rec.snapshot_commit.clone()
        }
    } else if repo_root.join(".git").exists() {
        run_git_rev(repo_root, &["rev-parse", "HEAD"])
    } else {
        None
    };

    let (base_commit, diff, diff_truncated) = match snapshot_commit.as_deref() {
        Some(sha) => compute_diff(repo_root, sha),
        None => (None, String::new(), false),
    };

    let verify_dir = target
        .and_then(|t| t.worktree_path.as_deref())
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
        .unwrap_or_else(|| repo_root.to_path_buf());
    let (verify_cmd_clean, verify_exit_code, verify_output, verify_truncated) =
        if let Some(cmd) = verify_cmd.map(str::trim).filter(|s| !s.is_empty()) {
            let (code, output, trunc) = execute_verify_cmd(repo_root, &verify_dir, goal, cmd)?;
            (Some(cmd.to_owned()), Some(code), Some(output), trunc)
        } else {
            (None, None, None, false)
        };

    let redact = super::redaction::redact_text;
    Ok(ReviewBundle {
        goal_id: goal.goal_id.to_string(),
        goal_prompt: redact(&goal.prompt),
        target_process_id: target.map(|t| t.process_id.to_string()),
        snapshot_commit,
        base_commit,
        diff: redact(&diff),
        diff_truncated,
        verify_cmd: verify_cmd_clean,
        verify_exit_code,
        verify_output: verify_output.as_deref().map(redact),
        verify_truncated,
    })
}

pub(super) fn bundle_path(repo_root: &Path, goal_id: &GoalId, proc_id: &ProcessId) -> PathBuf {
    repo_root
        .join(".lockbay/runtime")
        .join(goal_id.as_str())
        .join(format!("{proc_id}-review-bundle.json"))
}

pub(super) fn write_review_bundle(
    repo_root: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    bundle: &ReviewBundle,
) -> Result<PathBuf> {
    let path = bundle_path(repo_root, goal_id, proc_id);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let body = serde_json::to_vec_pretty(bundle)
        .map_err(|err| E::Invalid(format!("serialize review bundle: {err}")))?;
    fs::write(&path, body)?;
    Ok(path)
}

pub(super) fn read_review_bundle(
    repo_root: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> Option<ReviewBundle> {
    let raw = fs::read(bundle_path(repo_root, goal_id, proc_id)).ok()?;
    serde_json::from_slice(&raw).ok()
}

pub(super) fn remove_review_bundle(repo_root: &Path, goal_id: &GoalId, proc_id: &ProcessId) {
    let _ = fs::remove_file(bundle_path(repo_root, goal_id, proc_id));
}

/// 独立清理 Reviewer 临时审查包：仅删除审查包文件，绝不触碰 Worktree 或归档台账。
pub(super) fn cleanup_review_bundle(
    repo_root: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> Result<()> {
    let path = bundle_path(repo_root, goal_id, proc_id);
    match fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(E::Io(err)),
    }
}
