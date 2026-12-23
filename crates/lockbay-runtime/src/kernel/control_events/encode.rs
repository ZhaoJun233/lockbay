use super::super::{
    phase2_wire::ProcessAskView,
    phase2b_wire::ReviewVerdictView,
    wire::{GoalView, ProcessView},
};
use lockbay_core::WorkspaceEventKind;
use lockbay_store::{
    BoardError, GoalRecord, ProcessAskRecord, ProcessRecord, ProcessVerdictRecord,
    agent_sessions::AgentSessionMeta, workspace_events::BuiltWorkspaceEvent,
};
use serde::Serialize;

fn encode<T: Serialize>(
    kind: WorkspaceEventKind,
    view: &T,
) -> Result<BuiltWorkspaceEvent, BoardError> {
    let payload_json = serde_json::to_string(view).map_err(|err| {
        BoardError::Validation(format!("workspace event payload encode failed: {err}"))
    })?;
    Ok(BuiltWorkspaceEvent { kind, payload_json })
}

/// `goal_updated` 载荷与既有 `GoalView` 投影共用同一构造逻辑（含脱敏与衍生恢复字段）。
pub(crate) fn goal_updated_event(
    rec: &GoalRecord,
    root_process_id: Option<String>,
    meta: Option<&AgentSessionMeta>,
) -> Result<BuiltWorkspaceEvent, BoardError> {
    let view = GoalView::from_record_with_meta(rec.clone(), root_process_id, meta);
    encode(WorkspaceEventKind::GoalUpdated, &view)
}

pub(crate) fn process_updated_event(
    rec: &ProcessRecord,
) -> Result<BuiltWorkspaceEvent, BoardError> {
    encode(
        WorkspaceEventKind::ProcessUpdated,
        &ProcessView::from(rec.clone()),
    )
}

pub(crate) fn process_reaped_event(rec: &ProcessRecord) -> Result<BuiltWorkspaceEvent, BoardError> {
    encode(
        WorkspaceEventKind::ProcessReaped,
        &ProcessView::from(rec.clone()),
    )
}

pub(crate) fn ask_required_event(
    rec: &ProcessAskRecord,
) -> Result<BuiltWorkspaceEvent, BoardError> {
    encode(
        WorkspaceEventKind::ProcessAskRequired,
        &ProcessAskView::from(rec.clone()),
    )
}

pub(crate) fn verdict_completed_event(
    rec: &ProcessVerdictRecord,
) -> Result<BuiltWorkspaceEvent, BoardError> {
    encode(
        WorkspaceEventKind::ReviewCompleted,
        &ReviewVerdictView::from(rec.clone()),
    )
}
