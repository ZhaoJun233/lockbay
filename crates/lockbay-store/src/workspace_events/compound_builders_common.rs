use super::{model::BuiltWorkspaceEvent, write::append_event_in_tx};
use crate::{BoardError, StoreError, agent_sessions::AgentSessionMeta};
use lockbay_core::{GoalId, NewWorkspaceEvent, WorkspaceEventRecord};
use rusqlite::{Connection, OptionalExtension, Transaction};

pub(crate) fn event_now_ms() -> Result<i64, BoardError> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| BoardError::Conflict("system clock before UNIX_EPOCH".into()))?;
    i64::try_from(elapsed.as_millis())
        .map_err(|_| BoardError::Conflict("workspace event clock overflow".into()))
}

/// 在调用方事务内把已构造载荷落入 `workspace_events`（workspace/版本/时间由存储层统一填充）。
pub(crate) fn append_built_events(
    tx: &Transaction<'_>,
    workspace_id: &str,
    built: Vec<BuiltWorkspaceEvent>,
) -> Result<Vec<WorkspaceEventRecord>, BoardError> {
    let created_at_ms = event_now_ms()?;
    built
        .into_iter()
        .map(|event| {
            let new = NewWorkspaceEvent {
                workspace_id: workspace_id.to_owned(),
                kind: event.kind,
                payload_version: 1,
                payload_json: event.payload_json,
                created_at_ms,
            };
            append_event_in_tx(tx, &new)
        })
        .collect()
}

/// 在同一事务内读取会话元数据，供 Goal 视图原子构造使用。
pub(crate) fn fetch_meta(
    conn: &Connection,
    goal_id: &GoalId,
) -> Result<Option<AgentSessionMeta>, BoardError> {
    let sql = format!(
        "SELECT {} FROM agent_session_meta WHERE goal_id = ?1;",
        crate::agent_sessions::COLS
    );
    match conn
        .query_row(&sql, [goal_id.as_str()], crate::agent_sessions::map_row)
        .optional()
        .map_err(StoreError::from)?
    {
        Some(parsed) => Ok(Some(parsed?)),
        None => Ok(None),
    }
}
