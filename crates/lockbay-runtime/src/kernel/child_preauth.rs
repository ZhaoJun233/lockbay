use super::{provider, token::ProcessClaims};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{ContextMode, ProcessKind};
use lockbay_store::{GoalRecord, ProcessRecord};
use std::path::Path;

pub(super) struct ChildSpawnInput {
    pub kind: ProcessKind,
    pub context_mode: ContextMode,
    pub prompt: String,
    pub preset_id: Option<String>,
    pub model_name: Option<String>,
    pub reasoning_effort: Option<String>,
    pub custom_cmd: Option<String>,
    pub summary_context: Option<String>,
    pub max_exec_ms: Option<u64>,
    pub snapshot_commit: Option<String>,
    pub extra_env: Vec<(String, String)>,
}

pub(super) struct PreauthRequest<'a> {
    pub kind: ProcessKind,
    pub preset_id: Option<&'a str>,
    pub custom_cmd: Option<&'a str>,
}

pub(super) fn load_goal_parent(
    claims: &ProcessClaims,
    repo_root: &Path,
) -> Result<(GoalRecord, ProcessRecord)> {
    let db = db_path(repo_root)?;
    let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
    let goal = board
        .get_goal(&claims.goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("Goal not found: {}", claims.goal_id)))?;
    if goal.state.is_terminal() {
        return Err(E::Conflict(format!("Goal {} is terminal", claims.goal_id)));
    }
    let parent = board
        .get_process(&claims.process_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("Parent process not found: {}", claims.process_id)))?;
    if !parent.state.is_live() {
        return Err(E::Conflict("Parent process is no longer live".into()));
    }
    Ok((goal, parent))
}

/// Pre-authorize a derived child; caller must hold the goal lock.
pub(super) fn precheck_child_spawn_locked(
    claims: &ProcessClaims,
    repo_root: &Path,
    req: PreauthRequest<'_>,
) -> Result<()> {
    let (goal, parent) = load_goal_parent(claims, repo_root)?;
    provider::authorize_spawn(req.kind, req.preset_id, req.custom_cmd, &parent, &goal)?;
    ensure_budget_allows_child(claims, repo_root)?;
    Ok(())
}

/// 派生准入统一门禁：复用 Goal 限额、缺报/未决与内存暂存 token 判断。
pub(super) fn ensure_budget_allows_child(claims: &ProcessClaims, repo_root: &Path) -> Result<()> {
    let db = db_path(repo_root)?;
    let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
    if super::budget_guard::budget_exhausted(&board, &db, &claims.goal_id, &claims.process_id)? {
        return Err(E::Conflict(format!(
            "Goal {} usage budget exhausted or settlement pending",
            claims.goal_id
        )));
    }
    Ok(())
}
