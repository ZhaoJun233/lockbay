use crate::{artifacts::Result, tasks::map_board_err};
use lockbay_store::{Blackboard, WorktreeRecord, WorktreeRecordState, WorktreeTransition};

#[derive(Clone, Copy, Default)]
pub(crate) struct TransitionFields<'a> {
    pub process_id: Option<&'a str>,
    pub goal_id: Option<&'a str>,
    pub generation: Option<u32>,
    pub branch: Option<&'a str>,
    pub base_oid: Option<&'a str>,
    pub snapshot_oid: Option<&'a str>,
    pub retained_at: Option<&'a str>,
    pub expires_at: Option<&'a str>,
    pub reason: Option<&'a str>,
    pub operation_id: Option<&'a str>,
    pub last_error: Option<&'a str>,
}

pub(crate) struct Step<'a> {
    pub next: WorktreeRecordState,
    pub allowed_from: &'a [WorktreeRecordState],
    pub expected_revision: Option<u64>,
    pub fields: TransitionFields<'a>,
}

pub(crate) fn apply_step(
    board: &Blackboard,
    existing: &WorktreeRecord,
    step: &Step<'_>,
    now: &str,
) -> Result<WorktreeRecord> {
    let change = WorktreeTransition {
        workspace_id: existing.workspace_id.clone(),
        worktree_id: existing.worktree_id.clone(),
        expected_revision: step.expected_revision,
        allowed_from: step.allowed_from.to_vec(),
        next_state: step.next,
        process_id: step.fields.process_id.map(str::to_owned),
        goal_id: step.fields.goal_id.map(str::to_owned),
        generation: step.fields.generation,
        branch: step.fields.branch.map(str::to_owned),
        base_oid: step.fields.base_oid.map(str::to_owned),
        snapshot_oid: step.fields.snapshot_oid.map(str::to_owned),
        retained_at: step.fields.retained_at.map(str::to_owned),
        expires_at: step.fields.expires_at.map(str::to_owned),
        reason: step.fields.reason.map(str::to_owned),
        operation_id: step.fields.operation_id.map(str::to_owned),
        last_error: step.fields.last_error.map(str::to_owned),
        updated_at: now.to_owned(),
    };
    board
        .transition_worktree_record(&change)
        .map_err(map_board_err)
}
