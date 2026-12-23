use super::{
    model::WorkspaceEventPage,
    write::{EVENTS_TABLE, fetch_head, is_query_only, synthetic_empty_head},
};
use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{ResyncReason, WorkspaceEventHead, WorkspaceEventKind, WorkspaceEventRecord};
use rusqlite::{Connection, Transaction, TransactionBehavior, params};

pub(crate) fn with_read_conn_tx<T>(
    conn: &Connection,
    work: impl FnOnce(&Connection) -> Result<T, BoardError>,
) -> Result<T, BoardError> {
    if !conn.is_autocommit() {
        return work(conn);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Deferred)
        .map_err(StoreError::from)?;
    let out = work(&tx)?;
    tx.commit().map_err(StoreError::from)?;
    Ok(out)
}

fn ensure_head_if_writable(conn: &Connection, workspace_id: &str) -> Result<(), BoardError> {
    if fetch_head(conn, workspace_id)?.is_some() || is_query_only(conn)? {
        return Ok(());
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(StoreError::from)?;
    super::write::ensure_head_in_tx(&tx, workspace_id)?;
    tx.commit().map_err(StoreError::from)?;
    Ok(())
}

fn map_event_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<WorkspaceEventRecord, StoreError>> {
    let kind_raw: String = row.get(2)?;
    let record = (|| -> Result<WorkspaceEventRecord, StoreError> {
        let kind = kind_raw
            .parse::<WorkspaceEventKind>()
            .map_err(|err| std::io::Error::other(err.to_string()))?;
        Ok(WorkspaceEventRecord {
            workspace_id: row.get(0)?,
            seq: row.get(1)?,
            kind,
            payload_version: row.get(3)?,
            payload_json: row.get(4)?,
            created_at_ms: row.get(5)?,
        })
    })();
    Ok(record)
}

fn load_events(
    conn: &Connection,
    workspace_id: &str,
    after_seq: i64,
    high_seq: i64,
    limit: i64,
) -> Result<Vec<WorkspaceEventRecord>, BoardError> {
    let sql = format!(
        "SELECT workspace_id,seq,kind,payload_version,payload_json,created_at_ms \
         FROM {EVENTS_TABLE} WHERE workspace_id = ?1 AND seq > ?2 AND seq <= ?3 \
         ORDER BY seq ASC LIMIT ?4;"
    );
    let mut stmt = conn.prepare(&sql).map_err(StoreError::from)?;
    let rows = stmt
        .query_map(
            params![workspace_id, after_seq, high_seq, limit],
            map_event_row,
        )
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    rows.into_iter()
        .map(|row| row.map_err(BoardError::from))
        .collect()
}

fn resync(head: WorkspaceEventHead, reason: ResyncReason) -> WorkspaceEventPage {
    WorkspaceEventPage::ResyncRequired { head, reason }
}

fn read_page_in(
    conn: &Connection,
    workspace_id: &str,
    cursor: (Option<&str>, Option<i64>),
    limit: usize,
) -> Result<WorkspaceEventPage, BoardError> {
    let head =
        fetch_head(conn, workspace_id)?.unwrap_or_else(|| synthetic_empty_head(workspace_id, ""));
    let Some(client_epoch) = cursor.0 else {
        return Ok(resync(head, ResyncReason::MissingCursor));
    };
    let Some(after_seq) = cursor.1 else {
        return Ok(resync(head, ResyncReason::MissingCursor));
    };
    if client_epoch != head.epoch {
        return Ok(resync(head, ResyncReason::EpochMismatch));
    }
    if after_seq < head.pruned_through {
        return Ok(resync(head, ResyncReason::Pruned));
    }
    if after_seq > head.high_seq {
        return Ok(resync(head, ResyncReason::AheadOfHead));
    }
    let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
    let remaining = head.high_seq - after_seq;
    let expected_count = usize::try_from(limit_i64.min(remaining)).unwrap_or(usize::MAX);
    let events = load_events(conn, workspace_id, after_seq, head.high_seq, limit_i64)?;
    if events.len() != expected_count {
        return Ok(resync(head, ResyncReason::GapDetected));
    }
    for (index, event) in events.iter().enumerate() {
        let expected_seq = after_seq + 1 + i64::try_from(index).unwrap_or(i64::MAX);
        if event.seq != expected_seq {
            return Ok(resync(head, ResyncReason::GapDetected));
        }
    }
    let reached = after_seq + i64::try_from(events.len()).unwrap_or(i64::MAX);
    let has_more = reached < head.high_seq;
    Ok(WorkspaceEventPage::Events {
        head,
        events,
        has_more,
    })
}

impl Blackboard {
    /// 单读事务分页回放；游标/epoch/剪枝/断洞任一异常返回显式 `ResyncRequired`。
    pub fn read_workspace_events_page(
        &self,
        workspace_id: &str,
        client_epoch: Option<&str>,
        after_seq: Option<i64>,
        limit: usize,
    ) -> Result<WorkspaceEventPage, BoardError> {
        if workspace_id.trim().is_empty() {
            return Err(BoardError::Validation(
                "workspace_id must be non-empty".into(),
            ));
        }
        ensure_head_if_writable(&self.conn, workspace_id)?;
        with_read_conn_tx(&self.conn, |conn| {
            read_page_in(conn, workspace_id, (client_epoch, after_seq), limit)
        })
    }
}
