use super::error::PolicyError;
use crate::kernel::paths::{CanonicalReadOnlyPath, PathScope};
use lockbay_core::IsolationMode;
use lockbay_store::{GoalRecord, ProcessRecord};
use std::path::{Path, PathBuf};

pub(super) struct TrustedScope {
    pub scope: PathScope,
    pub canonical_cwd: PathBuf,
}

pub(super) enum ScopeOutcome {
    Ready(TrustedScope),
    Blocked(String),
}

/// 以已核验的 `repo_root`、进程工作树与 Goal 只读参考目录构造可信路径沙箱；
/// 规范化并校验客户端 `cwd`，阻断符号链接逃逸与越界。
pub(super) fn resolve(
    repo_root: &Path,
    goal: &GoalRecord,
    process: &ProcessRecord,
    raw_cwd: &str,
) -> Result<ScopeOutcome, PolicyError> {
    let canon_repo = dunce::canonicalize(repo_root)
        .map_err(|err| PolicyError::Conflict(format!("Workspace root unavailable: {err}")))?;
    if !canon_repo.is_dir() {
        return Err(PolicyError::Conflict(
            "Workspace root is not a directory".into(),
        ));
    }
    let mut refs = Vec::with_capacity(goal.reference_dirs.len());
    for raw in &goal.reference_dirs {
        let input = Path::new(raw);
        let candidate = if input.is_absolute() {
            input.to_path_buf()
        } else {
            canon_repo.join(input)
        };
        let resolved = CanonicalReadOnlyPath::resolve(&candidate, &canon_repo)
            .map_err(|err| PolicyError::Conflict(format!("Stored reference dir invalid: {err}")))?;
        refs.push(resolved);
    }
    let scope_root = if process.isolation_mode == IsolationMode::Worktree {
        let raw = process
            .worktree_path
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                PolicyError::Conflict("Worktree-isolated process lacks worktree_path".into())
            })?;
        let canon_wt = dunce::canonicalize(Path::new(raw))
            .map_err(|err| PolicyError::Conflict(format!("Process worktree unavailable: {err}")))?;
        if !canon_wt.is_dir() || canon_wt == canon_repo || !canon_wt.starts_with(&canon_repo) {
            return Err(PolicyError::Forbidden(
                "Process worktree escapes workspace root".into(),
            ));
        }
        canon_wt
    } else {
        canon_repo
    };
    let scope = PathScope::new(&scope_root, refs)
        .map_err(|err| PolicyError::Conflict(format!("Trusted path scope invalid: {err}")))?;
    let raw = raw_cwd.trim();
    if raw.is_empty() || raw.contains('\0') {
        return Ok(ScopeOutcome::Blocked(
            "Command cwd is empty or invalid".into(),
        ));
    }
    let path = Path::new(raw);
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        scope_root.join(path)
    };
    let Ok(canonical_cwd) = dunce::canonicalize(&candidate) else {
        return Ok(ScopeOutcome::Blocked(
            "Command cwd does not resolve to an existing directory".into(),
        ));
    };
    if !canonical_cwd.is_dir() {
        return Ok(ScopeOutcome::Blocked(
            "Command cwd is not a directory".into(),
        ));
    }
    if !scope.can_read(&canonical_cwd) {
        return Ok(ScopeOutcome::Blocked(
            "Command cwd escapes trusted workspace sandbox".into(),
        ));
    }
    Ok(ScopeOutcome::Ready(TrustedScope {
        scope,
        canonical_cwd,
    }))
}
