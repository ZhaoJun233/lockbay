use super::write::{append_event_conn, validate_event};
use crate::BoardError;
use lockbay_core::{NewWorkspaceEvent, WorkspaceEventRecord};
use rusqlite::Connection;

/// 事务内仅允许为同一 workspace 追加事件；先整体校验再写入。
pub(crate) fn append_events_for_workspace(
    conn: &Connection,
    workspace_id: &str,
    events: &[NewWorkspaceEvent],
) -> Result<Vec<WorkspaceEventRecord>, BoardError> {
    for event in events {
        if event.workspace_id != workspace_id {
            return Err(BoardError::Validation(format!(
                "workspace event workspace_id '{}' does not match workspace '{workspace_id}'",
                event.workspace_id
            )));
        }
        validate_event(event)?;
    }
    events
        .iter()
        .map(|event| append_event_conn(conn, event))
        .collect()
}
