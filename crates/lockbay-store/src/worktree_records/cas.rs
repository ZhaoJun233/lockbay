use super::{
    WorktreeTransition,
    model::WorktreeRecord,
    store::{immediate, list_by, require_record},
    timestamp::parse_utc_nanos,
    validate::{require_text, retention_values, validate_transition},
};
use crate::{Blackboard, BoardError, StoreError};
use rusqlite::params;

const TABLE: &str = "worktree_records";
const RETAINED_CLAUSE: &str = "workspace_id = ?1 AND state IN (\
    'failed_retained','crash_retained','conflict_retained','cancelled_retained') \
    AND expires_at IS NOT NULL";

pub(super) fn revision_i64(value: u64) -> Result<i64, BoardError> {
    i64::try_from(value).map_err(|_| BoardError::Conflict("worktree revision out of range".into()))
}

fn check_preconditions(
    existing: &WorktreeRecord,
    change: &WorktreeTransition,
) -> Result<(), BoardError> {
    if matches!(
        existing.state,
        super::WorktreeRecordState::Merging
            | super::WorktreeRecordState::Merged
            | super::WorktreeRecordState::TearingDown
    ) && change.operation_id.is_some()
        && change.operation_id != existing.operation_id
    {
        return Err(BoardError::Conflict("worktree operation changed".into()));
    }
    if !change.allowed_from.contains(&existing.state) {
        return Err(BoardError::Conflict(format!(
            "worktree transition to {} not allowed from {}",
            change.next_state.as_str(),
            existing.state.as_str()
        )));
    }
    if let Some(expected) = change.expected_revision
        && existing.revision != expected
    {
        return Err(BoardError::Conflict(format!(
            "worktree revision mismatch: expected {expected}, actual {}",
            existing.revision
        )));
    }
    Ok(())
}

impl Blackboard {
    /// 单事务 CAS 推进状态；首次进入保留态写死 TTL，之后严禁刷新。
    pub fn transition_worktree_record(
        &self,
        change: &WorktreeTransition,
    ) -> Result<WorktreeRecord, BoardError> {
        let stamps = validate_transition(change)?;
        let tx = immediate(&self.conn)?;
        crate::migration_v3::require_v3_table(&tx, TABLE)?;
        let existing = require_record(&tx, &change.workspace_id, &change.worktree_id)?;
        check_preconditions(&existing, change)?;
        let (retained_at, expires_at) = retention_values(
            &existing,
            change.next_state,
            stamps.retained_at.as_deref(),
            stamps.expires_at.as_deref(),
        )?;
        let next_revision = existing
            .revision
            .checked_add(1)
            .ok_or_else(|| BoardError::Conflict("worktree revision overflow".into()))?;
        let changed = tx
            .execute(
                "UPDATE worktree_records SET state=?1, revision=?2, \
                 process_id=COALESCE(?3,process_id), goal_id=COALESCE(?4,goal_id), \
                 generation=COALESCE(?5,generation), branch=COALESCE(?6,branch), \
                 base_oid=COALESCE(?7,base_oid), snapshot_oid=COALESCE(?8,snapshot_oid), \
                 retained_at=?9, expires_at=?10, reason=COALESCE(?11,reason), \
                 operation_id=COALESCE(?12,operation_id), last_error=CASE WHEN ?1='removed' THEN NULL ELSE COALESCE(?13,last_error) END, \
                 updated_at=?14 WHERE workspace_id=?15 AND worktree_id=?16 AND revision=?17;",
                params![
                    change.next_state.as_str(),
                    revision_i64(next_revision)?,
                    change.process_id,
                    change.goal_id,
                    change.generation.map(i64::from),
                    change.branch,
                    change.base_oid,
                    change.snapshot_oid,
                    retained_at,
                    expires_at,
                    change.reason,
                    change.operation_id,
                    change.last_error,
                    stamps.updated_at,
                    change.workspace_id,
                    change.worktree_id,
                    revision_i64(existing.revision)?,
                ],
            )
            .map_err(StoreError::from)?;
        if changed != 1 {
            return Err(BoardError::Conflict(format!(
                "worktree transition CAS failed: {}/{}",
                change.workspace_id, change.worktree_id
            )));
        }
        let updated = require_record(&tx, &change.workspace_id, &change.worktree_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }

    /// 返回到期保留记录：按解析后的真实 UTC 瞬间比较 `expires_at <= now` 含相等边界。
    pub fn list_expired_retained_worktrees(
        &self,
        workspace_id: &str,
        now_rfc3339: &str,
    ) -> Result<Vec<WorktreeRecord>, BoardError> {
        require_text(workspace_id, "workspace_id")?;
        require_text(now_rfc3339, "now_rfc3339")?;
        let now = parse_utc_nanos(now_rfc3339, "now_rfc3339")?;
        if !crate::migration_v3::v3_table_available(&self.conn, TABLE)? {
            return Ok(Vec::new());
        }
        let rows = list_by(&self.conn, RETAINED_CLAUSE, &[workspace_id])?;
        let mut expired: Vec<(i128, WorktreeRecord)> = Vec::new();
        for row in rows {
            let expires_raw = row.expires_at.as_deref().ok_or_else(|| {
                BoardError::Validation(format!(
                    "retained worktree missing expires_at: {}/{}",
                    row.workspace_id, row.worktree_id
                ))
            })?;
            let expires = parse_utc_nanos(expires_raw, "expires_at")?;
            if expires <= now {
                expired.push((expires, row));
            }
        }
        expired.sort_by(|(left_at, left), (right_at, right)| {
            left_at
                .cmp(right_at)
                .then_with(|| left.worktree_id.cmp(&right.worktree_id))
        });
        Ok(expired.into_iter().map(|(_, row)| row).collect())
    }
}
