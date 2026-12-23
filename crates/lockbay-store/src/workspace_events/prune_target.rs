use super::{model::EventPrunePolicy, write::EVENTS_TABLE};
use crate::{BoardError, StoreError};
use lockbay_core::WorkspaceEventHead;
use rusqlite::{Connection, params};

pub(super) struct RowMeta {
    pub(super) seq: i64,
    pub(super) bytes: i64,
    pub(super) created_at_ms: i64,
}

pub(super) fn load_rows(
    conn: &Connection,
    workspace_id: &str,
    after_seq: i64,
) -> Result<Vec<RowMeta>, BoardError> {
    let sql = format!(
        "SELECT seq, length(CAST(payload_json AS BLOB)), created_at_ms FROM {EVENTS_TABLE} \
         WHERE workspace_id = ?1 AND seq > ?2 ORDER BY seq ASC;"
    );
    let mut stmt = conn.prepare(&sql).map_err(StoreError::from)?;
    let rows = stmt
        .query_map(params![workspace_id, after_seq], |row| {
            Ok(RowMeta {
                seq: row.get(0)?,
                bytes: row.get(1)?,
                created_at_ms: row.get(2)?,
            })
        })
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    Ok(rows)
}

/// 计算满足剩余行数/字节/最老事件年龄约束的连续前缀最大 `target_seq`。
pub(super) fn compute_target_seq(
    rows: &[RowMeta],
    head: &WorkspaceEventHead,
    policy: &EventPrunePolicy,
    now_ms: i64,
) -> i64 {
    let n = rows.len();
    if n == 0 {
        return head.high_seq;
    }
    let mut suffix_bytes = vec![0_i64; n + 1];
    let mut suffix_min_created = vec![i64::MAX; n + 1];
    for index in (0..n).rev() {
        suffix_bytes[index] = suffix_bytes[index + 1].saturating_add(rows[index].bytes);
        suffix_min_created[index] = suffix_min_created[index + 1].min(rows[index].created_at_ms);
    }
    let max_bytes = i64::try_from(policy.max_bytes).unwrap_or(i64::MAX);
    for k in 0..=n {
        if n - k > policy.max_rows {
            continue;
        }
        if suffix_bytes[k] > max_bytes {
            continue;
        }
        if k < n {
            let age = i128::from(now_ms) - i128::from(suffix_min_created[k]);
            if age > i128::from(policy.max_age_ms) {
                continue;
            }
        }
        if k == 0 {
            return head.pruned_through;
        }
        return if k == n {
            head.high_seq
        } else {
            rows[k - 1].seq
        };
    }
    head.high_seq
}
