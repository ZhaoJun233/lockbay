use super::{
    model::{EventPrunePolicy, EventPruneReport},
    prune_target::{compute_target_seq, load_rows},
    read::with_read_conn_tx,
    write::{EVENTS_TABLE, HEADS_TABLE, fetch_head, is_query_only},
};
use crate::{Blackboard, BoardError, StoreError};
use rusqlite::{Connection, Transaction, TransactionBehavior, params};

fn immediate(conn: &Connection) -> Result<Transaction<'_>, BoardError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(|err| BoardError::from(StoreError::from(err)))
}

struct PruneTotals {
    batches: usize,
    pruned_rows: usize,
    pruned_bytes: usize,
}

fn prune_batches(
    conn: &Connection,
    workspace_id: &str,
    target_seq: i64,
    batch_limit: usize,
) -> Result<PruneTotals, BoardError> {
    let mut totals = PruneTotals {
        batches: 0,
        pruned_rows: 0,
        pruned_bytes: 0,
    };
    let mut current = fetch_head(conn, workspace_id)?
        .ok_or_else(|| {
            BoardError::NotFound(format!("workspace event head not found: {workspace_id}"))
        })?
        .pruned_through;
    while current < target_seq {
        let tx = immediate(conn)?;
        let batch: Vec<(i64, i64)> = {
            let sql = format!(
                "SELECT seq, length(CAST(payload_json AS BLOB)) FROM {EVENTS_TABLE} \
                 WHERE workspace_id = ?1 AND seq > ?2 AND seq <= ?3 ORDER BY seq ASC LIMIT ?4;"
            );
            let mut stmt = tx.prepare(&sql).map_err(StoreError::from)?;
            let limit = i64::try_from(batch_limit).unwrap_or(i64::MAX);
            stmt.query_map(params![workspace_id, current, target_seq, limit], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?
        };
        if batch.is_empty() {
            let changed = tx
                .execute(
                    "UPDATE workspace_event_heads SET pruned_through = MAX(pruned_through, ?1) \
                     WHERE workspace_id = ?2;",
                    params![target_seq, workspace_id],
                )
                .map_err(StoreError::from)?;
            if changed != 1 {
                return Err(BoardError::Conflict(format!(
                    "workspace event head missing during prune: {workspace_id}"
                )));
            }
            tx.commit().map_err(StoreError::from)?;
            break;
        }
        let batch_last = batch[batch.len() - 1].0;
        let batch_bytes: i64 = batch.iter().map(|(_, bytes)| *bytes).sum();
        let deleted = tx
            .execute(
                &format!(
                    "DELETE FROM {EVENTS_TABLE} WHERE workspace_id = ?1 AND seq > ?2 AND seq <= ?3;"
                ),
                params![workspace_id, current, batch_last],
            )
            .map_err(StoreError::from)?;
        let changed = tx
            .execute(
                "UPDATE workspace_event_heads SET pruned_through = MAX(pruned_through, ?1) \
                 WHERE workspace_id = ?2;",
                params![batch_last, workspace_id],
            )
            .map_err(StoreError::from)?;
        if changed != 1 {
            return Err(BoardError::Conflict(format!(
                "workspace event head missing during prune: {workspace_id}"
            )));
        }
        tx.commit().map_err(StoreError::from)?;
        totals.batches += 1;
        totals.pruned_rows += deleted;
        totals.pruned_bytes += usize::try_from(batch_bytes).unwrap_or(usize::MAX);
        current = batch_last;
    }
    Ok(totals)
}

fn remaining_stats(
    conn: &Connection,
    workspace_id: &str,
) -> Result<(usize, usize, Option<i64>, i64, i64), BoardError> {
    let head = fetch_head(conn, workspace_id)?.ok_or_else(|| {
        BoardError::NotFound(format!("workspace event head not found: {workspace_id}"))
    })?;
    let sql = format!(
        "SELECT COUNT(*), COALESCE(SUM(length(CAST(payload_json AS BLOB))), 0), MIN(created_at_ms) \
         FROM {EVENTS_TABLE} WHERE workspace_id = ?1;"
    );
    let (rows, bytes, oldest): (i64, i64, Option<i64>) = conn
        .query_row(&sql, [workspace_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .map_err(StoreError::from)?;
    Ok((
        usize::try_from(rows).unwrap_or(usize::MAX),
        usize::try_from(bytes).unwrap_or(usize::MAX),
        oldest,
        head.pruned_through,
        head.high_seq,
    ))
}

impl Blackboard {
    /// 按 `seq` 升序连续前缀批剪枝；每批不超过 500 行并在同一短事务内推进 `pruned_through`。
    pub fn prune_workspace_events(
        &self,
        workspace_id: &str,
        policy: &EventPrunePolicy,
        now_ms: i64,
    ) -> Result<EventPruneReport, BoardError> {
        if workspace_id.trim().is_empty() {
            return Err(BoardError::Validation(
                "workspace_id must be non-empty".into(),
            ));
        }
        crate::migration_v4::require_v4_table(&self.conn, HEADS_TABLE)?;
        crate::migration_v4::require_v4_table(&self.conn, EVENTS_TABLE)?;
        if is_query_only(&self.conn)? {
            return Err(BoardError::Conflict(
                "cannot prune workspace events on a read-only connection".into(),
            ));
        }
        let Some(head) = fetch_head(&self.conn, workspace_id)? else {
            return Ok(EventPruneReport {
                batches: 0,
                pruned_rows: 0,
                pruned_bytes: 0,
                remaining_rows: 0,
                remaining_bytes: 0,
                oldest_created_at_ms: None,
                pruned_through: 0,
                high_seq: 0,
            });
        };
        let rows = load_rows(&self.conn, workspace_id, head.pruned_through)?;
        let target_seq = compute_target_seq(&rows, &head, policy, now_ms);
        let totals = if target_seq > head.pruned_through {
            prune_batches(
                &self.conn,
                workspace_id,
                target_seq,
                policy.clamped_batch_limit(),
            )?
        } else {
            PruneTotals {
                batches: 0,
                pruned_rows: 0,
                pruned_bytes: 0,
            }
        };
        let (remaining_rows, remaining_bytes, oldest, pruned_through, high_seq) =
            with_read_conn_tx(&self.conn, |conn| remaining_stats(conn, workspace_id))?;
        Ok(EventPruneReport {
            batches: totals.batches,
            pruned_rows: totals.pruned_rows,
            pruned_bytes: totals.pruned_bytes,
            remaining_rows,
            remaining_bytes,
            oldest_created_at_ms: oldest,
            pruned_through,
            high_seq,
        })
    }
}
