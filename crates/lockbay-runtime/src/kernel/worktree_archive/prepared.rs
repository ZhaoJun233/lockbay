use super::transition::{Step, TransitionFields, apply_step};
use super::types::{PreparedWorktreeSpec, WorktreeKey, branch_from_path};
use super::{canonicalize_timestamp, head_oid, now_utc_rfc3339};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_core::ProcessId;
use lockbay_store::{
    Blackboard, BoardError, NewWorktreeRecord, WorktreeRecord, WorktreeRecordState,
};

struct InsertPrepared<'a> {
    workspace_id: &'a str,
    worktree_id: &'a str,
    process_id: Option<&'a str>,
    goal_id: Option<&'a str>,
    generation: Option<u32>,
    branch: &'a str,
    base_oid: Option<&'a str>,
    now: &'a str,
}

fn insert_prepared(board: &Blackboard, new: &InsertPrepared<'_>) -> Result<WorktreeRecord> {
    let rec = NewWorktreeRecord {
        workspace_id: new.workspace_id.to_owned(),
        worktree_id: new.worktree_id.to_owned(),
        process_id: new.process_id.map(str::to_owned),
        goal_id: new.goal_id.map(str::to_owned),
        generation: new.generation,
        branch: new.branch.to_owned(),
        base_oid: new.base_oid.map(str::to_owned),
        snapshot_oid: None,
        state: WorktreeRecordState::Prepared,
        retained_at: None,
        expires_at: None,
        reason: None,
        operation_id: None,
        last_error: None,
        created_at: new.now.to_owned(),
        updated_at: new.now.to_owned(),
    };
    match board.insert_worktree_record(&rec) {
        Ok(record) => Ok(record),
        Err(BoardError::Conflict(_)) => board
            .get_worktree_record(new.workspace_id, new.worktree_id)
            .map_err(map_board_err)?
            .ok_or_else(|| {
                E::Conflict(format!(
                    "worktree record insert raced: {}/{}",
                    new.workspace_id, new.worktree_id
                ))
            }),
        Err(err) => Err(map_board_err(err)),
    }
}

pub(crate) fn ensure_record_for_key(
    board: &Blackboard,
    key: WorktreeKey<'_>,
    now: &str,
) -> Result<WorktreeRecord> {
    if let Some(record) = board
        .get_worktree_record(key.workspace_id, key.worktree_id)
        .map_err(map_board_err)?
    {
        return Ok(record);
    }
    let pid: ProcessId = key
        .worktree_id
        .parse()
        .map_err(|_| E::Invalid(format!("invalid worktree process id: {}", key.worktree_id)))?;
    let proc = board
        .get_process(&pid)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("worktree process not found: {}", key.worktree_id)))?;
    let raw = proc
        .worktree_path
        .as_deref()
        .ok_or_else(|| E::Missing(format!("process has no worktree: {}", key.worktree_id)))?;
    let goal = board
        .get_goal(&proc.goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("goal not found: {}", proc.goal_id)))?;
    if goal.workspace_id != key.workspace_id {
        return Err(E::Conflict(format!(
            "worktree ownership workspace mismatch: {}",
            key.worktree_id
        )));
    }
    let branch = branch_from_path(key.worktree_id, raw);
    insert_prepared(
        board,
        &InsertPrepared {
            workspace_id: key.workspace_id,
            worktree_id: key.worktree_id,
            process_id: Some(pid.as_str()),
            goal_id: Some(proc.goal_id.as_str()),
            generation: Some(proc.generation),
            branch: &branch,
            base_oid: None,
            now,
        },
    )
}

fn conflict_if_diff(existing: Option<&str>, incoming: Option<&str>, field: &str) -> Result<()> {
    if let (Some(old), Some(new)) = (existing, incoming)
        && old != new
    {
        return Err(E::Conflict(format!("worktree {field} mismatch")));
    }
    Ok(())
}

pub(crate) fn record_prepared_worktree(
    board: &Blackboard,
    spec: &PreparedWorktreeSpec<'_>,
) -> Result<WorktreeRecord> {
    let now = canonicalize_timestamp(spec.now_rfc3339)?;
    let derived = spec
        .branch
        .map(str::to_owned)
        .unwrap_or_else(|| format!("lockbay/{}", spec.worktree_id));
    let existing = board
        .get_worktree_record(spec.workspace_id, spec.worktree_id)
        .map_err(map_board_err)?;
    let Some(existing) = existing else {
        return insert_prepared(
            board,
            &InsertPrepared {
                workspace_id: spec.workspace_id,
                worktree_id: spec.worktree_id,
                process_id: spec.process_id,
                goal_id: spec.goal_id,
                generation: spec.generation,
                branch: &derived,
                base_oid: spec.base_oid,
                now: &now,
            },
        );
    };
    if existing.state == WorktreeRecordState::Removed {
        return Err(E::Conflict(format!(
            "worktree record already removed: {}",
            spec.worktree_id
        )));
    }
    if existing.state != WorktreeRecordState::Prepared {
        return Ok(existing);
    }
    conflict_if_diff(
        existing.process_id.as_deref(),
        spec.process_id,
        "process_id",
    )?;
    conflict_if_diff(existing.goal_id.as_deref(), spec.goal_id, "goal_id")?;
    conflict_if_diff(existing.base_oid.as_deref(), spec.base_oid, "base_oid")?;
    conflict_if_diff(Some(&existing.branch), Some(&derived), "branch")?;
    if existing.generation.is_some()
        && spec.generation.is_some()
        && existing.generation != spec.generation
    {
        return Err(E::Conflict("worktree generation mismatch".into()));
    }
    let fill_process = existing.process_id.is_none() && spec.process_id.is_some();
    let fill_goal = existing.goal_id.is_none() && spec.goal_id.is_some();
    let fill_generation = existing.generation.is_none() && spec.generation.is_some();
    let fill_base = existing.base_oid.is_none() && spec.base_oid.is_some();
    if !(fill_process || fill_goal || fill_generation || fill_base) {
        return Ok(existing);
    }
    apply_step(
        board,
        &existing,
        &Step {
            next: WorktreeRecordState::Prepared,
            allowed_from: &[WorktreeRecordState::Prepared],
            expected_revision: Some(existing.revision),
            fields: TransitionFields {
                process_id: if fill_process { spec.process_id } else { None },
                goal_id: if fill_goal { spec.goal_id } else { None },
                generation: if fill_generation {
                    spec.generation
                } else {
                    None
                },
                base_oid: if fill_base { spec.base_oid } else { None },
                ..TransitionFields::default()
            },
        },
        &now,
    )
}

pub(crate) fn record_worker_spawned(
    db_path: &std::path::Path,
    workspace_id: &str,
    goal_id: &str,
    proc_id: &str,
    worktree_path: &std::path::Path,
) -> Result<WorktreeRecord> {
    let now = now_utc_rfc3339()?;
    let base = head_oid(worktree_path)?
        .ok_or_else(|| E::Conflict("worker worktree HEAD missing".into()))?;
    let branch = format!("lockbay/{proc_id}");
    let board = crate::kernel::board_pool::checkout(db_path).map_err(map_board_err)?;
    record_prepared_worktree(
        &board,
        &PreparedWorktreeSpec {
            workspace_id,
            worktree_id: proc_id,
            process_id: Some(proc_id),
            goal_id: Some(goal_id),
            generation: Some(1),
            branch: Some(&branch),
            base_oid: Some(&base),
            now_rfc3339: &now,
        },
    )?;
    super::states::mark_worktree_running(
        &board,
        WorktreeKey {
            workspace_id,
            worktree_id: proc_id,
        },
        &now,
    )?;
    board
        .get_worktree_record(workspace_id, proc_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("worktree record missing: {proc_id}")))
}
