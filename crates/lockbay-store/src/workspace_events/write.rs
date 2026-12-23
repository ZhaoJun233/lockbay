use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{
    MAX_WORKSPACE_EVENT_PAYLOAD_BYTES, NewWorkspaceEvent, WorkspaceEventHead, WorkspaceEventRecord,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

pub(crate) const HEADS_TABLE: &str = "workspace_event_heads";
pub(crate) const EVENTS_TABLE: &str = "workspace_events";

pub(crate) fn validate_event(event: &NewWorkspaceEvent) -> Result<(), BoardError> {
    if event.workspace_id.trim().is_empty() {
        return Err(BoardError::Validation(
            "workspace event workspace_id must be non-empty".into(),
        ));
    }
    if event.payload_version < 1 {
        return Err(BoardError::Validation(
            "workspace event payload_version must be >= 1".into(),
        ));
    }
    if event.created_at_ms < 0 {
        return Err(BoardError::Validation(
            "workspace event created_at_ms must be >= 0".into(),
        ));
    }
    if event.payload_json.len() > MAX_WORKSPACE_EVENT_PAYLOAD_BYTES {
        return Err(BoardError::Validation(format!(
            "workspace event payload exceeds {MAX_WORKSPACE_EVENT_PAYLOAD_BYTES} bytes"
        )));
    }
    serde_json::from_str::<serde_json::Value>(&event.payload_json).map_err(|err| {
        BoardError::Validation(format!("invalid workspace event payload JSON: {err}"))
    })?;
    Ok(())
}

/// SQLite `randomblob(16)` 生成 RFC 4122 v4 形态的小写 UUID epoch。
fn new_epoch(conn: &Connection) -> Result<String, BoardError> {
    let raw: Vec<u8> = conn
        .query_row("SELECT randomblob(16);", [], |row| row.get(0))
        .map_err(StoreError::from)?;
    if raw.len() != 16 {
        return Err(BoardError::Conflict(
            "randomblob(16) returned unexpected length".into(),
        ));
    }
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&raw);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let mut hex = String::with_capacity(32);
    for byte in bytes {
        hex.push_str(&format!("{byte:02x}"));
    }
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    ))
}

pub(crate) fn fetch_head(
    conn: &Connection,
    workspace_id: &str,
) -> Result<Option<WorkspaceEventHead>, BoardError> {
    if !crate::migration_v4::v4_table_available(conn, HEADS_TABLE)? {
        return Ok(None);
    }
    let row = conn
        .query_row(
            "SELECT epoch, high_seq, pruned_through FROM workspace_event_heads \
             WHERE workspace_id = ?1;",
            [workspace_id],
            |row| {
                Ok(WorkspaceEventHead {
                    workspace_id: workspace_id.to_owned(),
                    epoch: row.get(0)?,
                    high_seq: row.get(1)?,
                    pruned_through: row.get(2)?,
                })
            },
        )
        .optional()
        .map_err(StoreError::from)?;
    Ok(row)
}

pub(crate) fn ensure_head_in_tx(
    conn: &Connection,
    workspace_id: &str,
) -> Result<WorkspaceEventHead, BoardError> {
    if workspace_id.trim().is_empty() {
        return Err(BoardError::Validation(
            "workspace_id must be non-empty".into(),
        ));
    }
    crate::migration_v4::require_v4_table(conn, HEADS_TABLE)?;
    if let Some(head) = fetch_head(conn, workspace_id)? {
        return Ok(head);
    }
    let epoch = new_epoch(conn)?;
    conn.execute(
        "INSERT INTO workspace_event_heads(workspace_id,epoch,high_seq,pruned_through) \
         VALUES (?1,?2,0,0);",
        params![workspace_id, epoch],
    )
    .map_err(StoreError::from)?;
    Ok(WorkspaceEventHead {
        workspace_id: workspace_id.to_owned(),
        epoch,
        high_seq: 0,
        pruned_through: 0,
    })
}

pub(crate) fn append_event_conn(
    conn: &Connection,
    event: &NewWorkspaceEvent,
) -> Result<WorkspaceEventRecord, BoardError> {
    validate_event(event)?;
    crate::migration_v4::require_v4_table(conn, HEADS_TABLE)?;
    crate::migration_v4::require_v4_table(conn, EVENTS_TABLE)?;
    let head = ensure_head_in_tx(conn, &event.workspace_id)?;
    let seq = head
        .high_seq
        .checked_add(1)
        .ok_or_else(|| BoardError::Conflict("workspace event high_seq overflow".into()))?;
    let changed = conn
        .execute(
            "UPDATE workspace_event_heads SET high_seq = ?1 WHERE workspace_id = ?2;",
            params![seq, event.workspace_id],
        )
        .map_err(StoreError::from)?;
    if changed != 1 {
        return Err(BoardError::Conflict(format!(
            "workspace event head update skipped: {}",
            event.workspace_id
        )));
    }
    conn.execute(
        "INSERT INTO workspace_events(workspace_id,seq,kind,payload_version,payload_json,created_at_ms) \
         VALUES (?1,?2,?3,?4,?5,?6);",
        params![
            event.workspace_id,
            seq,
            event.kind.as_str(),
            event.payload_version,
            event.payload_json,
            event.created_at_ms,
        ],
    )
    .map_err(StoreError::from)?;
    Ok(WorkspaceEventRecord {
        workspace_id: event.workspace_id.clone(),
        seq,
        kind: event.kind,
        payload_version: event.payload_version,
        payload_json: event.payload_json.clone(),
        created_at_ms: event.created_at_ms,
    })
}

/// 在调用方已开启的 `BEGIN IMMEDIATE` 事务内追加一条事件，不提交事务。
pub fn append_event_in_tx(
    tx: &Transaction<'_>,
    event: &NewWorkspaceEvent,
) -> Result<WorkspaceEventRecord, BoardError> {
    append_event_conn(tx, event)
}

pub(crate) fn is_query_only(conn: &Connection) -> Result<bool, BoardError> {
    let value: i64 = conn
        .query_row("PRAGMA query_only;", [], |row| row.get(0))
        .map_err(StoreError::from)?;
    Ok(value != 0)
}

pub(crate) fn synthetic_empty_head(workspace_id: &str, epoch: &str) -> WorkspaceEventHead {
    WorkspaceEventHead {
        workspace_id: workspace_id.to_owned(),
        epoch: epoch.to_owned(),
        high_seq: 0,
        pruned_through: 0,
    }
}

impl Blackboard {
    pub fn append_workspace_event(
        &mut self,
        event: &NewWorkspaceEvent,
    ) -> Result<WorkspaceEventRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let record = append_event_in_tx(&tx, event)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(record)
    }

    pub fn ensure_workspace_event_head(
        &self,
        workspace_id: &str,
    ) -> Result<WorkspaceEventHead, BoardError> {
        if workspace_id.trim().is_empty() {
            return Err(BoardError::Validation(
                "workspace_id must be non-empty".into(),
            ));
        }
        if let Some(head) = fetch_head(&self.conn, workspace_id)? {
            return Ok(head);
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let head = ensure_head_in_tx(&tx, workspace_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(head)
    }
}
