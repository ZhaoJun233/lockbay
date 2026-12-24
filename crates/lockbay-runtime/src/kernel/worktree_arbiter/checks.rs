use super::{Action, WorktreeProvisioner};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::{
        gc_worktree::{all_processes, retained_by_references, validate_owner},
        worktree_archive::{head_oid, parse_timestamp, verify_teardown_ownership},
    },
    tasks::map_board_err,
    worktrees::Worktree,
};
use lockbay_core::ProcessId;
use lockbay_store::{Blackboard, WorktreeRecord};
use std::path::Path;

pub(in crate::kernel) fn admitted(
    board: &Blackboard,
    root: &Path,
    row: &WorktreeRecord,
    action: Action,
) -> Result<bool> {
    let id = &row.worktree_id;
    let pid: ProcessId = id
        .parse()
        .map_err(|_| E::Conflict("invalid worktree process".into()))?;
    let proc = board
        .get_process(&pid)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Conflict(format!("worktree process missing: {id}")))?;
    if row.process_id.as_deref() != Some(id)
        || row.goal_id.as_deref() != Some(proc.goal_id.as_str())
        || row.generation != Some(proc.generation)
        || row.branch != format!("lockbay/{id}")
    {
        return Err(E::Conflict(format!("worktree binding mismatch: {id}")));
    }
    let goal = board
        .get_goal(&proc.goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Conflict("missing worktree goal".into()))?;
    let recovery = action == Action::Manual && row.state == super::State::TearingDown;
    if proc.state.is_live()
        || (!recovery && !action.admits(row.state, goal.state.is_terminal(), true))
        || board
            .list_unreconciled_process_execs()
            .map_err(map_board_err)?
            .iter()
            .any(|exec| exec.process_id == *id)
    {
        return Ok(false);
    }
    if row.state.is_retained() {
        for stamp in [&row.retained_at, &row.expires_at] {
            parse_timestamp(
                stamp
                    .as_deref()
                    .ok_or_else(|| E::Conflict("missing retention timestamp".into()))?,
            )?;
        }
    }
    validate_owner(root, board, &proc)?;
    Ok(!retained_by_references(
        board,
        &proc,
        &all_processes(board)?,
    )?)
}

pub(in crate::kernel) fn physical(root: &Path, row: &WorktreeRecord) -> Result<(Worktree, bool)> {
    let id = row
        .worktree_id
        .parse()
        .map_err(|_| E::Conflict("invalid worktree id".into()))?;
    let tree = Worktree::locate(root, &id)?;
    if !root.join(".git").try_exists()?
        || tree.planned_path()
            != dunce::canonicalize(root)?
                .join(".lockbay/worktrees")
                .join(&row.worktree_id)
    {
        return Err(E::Conflict("worktree layout mismatch".into()));
    }
    let present = Worktree::has_owned_artifact(root, &id)?;
    if present {
        verify_teardown_ownership(&tree)?;
        let head = head_oid(tree.planned_path())?
            .ok_or_else(|| E::Conflict("missing worktree HEAD".into()))?;
        super::proof::verify(root, tree.planned_path(), row, &head)?;
    }
    Ok((tree, present))
}
impl WorktreeProvisioner<'_> {
    pub(in crate::kernel) fn busy(&self, row: &WorktreeRecord) -> Result<bool> {
        let id = &row.worktree_id;
        Ok(self
            .kernel
            .inner
            .trusted_execs
            .list_workspace_records(&row.workspace_id)?
            .iter()
            .any(|rec| rec.process_id == *id)
            || self
                .kernel
                .live_process_ids()?
                .iter()
                .any(|pid| pid.as_str() == id)
            || self
                .kernel
                .live_exec_keys()?
                .iter()
                .any(|key| key.process_id == *id))
    }
}
