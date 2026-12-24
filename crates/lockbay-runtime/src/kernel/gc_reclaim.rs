use super::{
    gc_records::GcScope,
    worktree_arbiter::{Action, WorktreeProvisioner},
    worktree_archive::parse_timestamp,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_store::WorktreeRecord;

pub(super) fn reclaim_expired(
    scope: &GcScope<'_>,
    provisioner: &WorktreeProvisioner<'_>,
) -> Result<usize> {
    let board = crate::kernel::board_pool::checkout(&scope.db_path).map_err(map_board_err)?;
    let records = board
        .list_worktree_records(&scope.workspace)
        .map_err(map_board_err)?;
    drop(board);
    let mut removed = 0usize;
    for record in records {
        if !Action::Gc.admits(record.state, false, is_due(scope, &record)?) {
            continue;
        }
        let operation = format!("gc-{}", uuid::Uuid::new_v4());
        if let Some((_, true)) = provisioner.remove(&record, Action::Gc, &operation, &scope.now)? {
            removed += 1;
        }
    }
    Ok(removed)
}

fn is_due(scope: &GcScope<'_>, record: &WorktreeRecord) -> Result<bool> {
    if record.state.is_retained() {
        let expires = record.expires_at.as_deref().ok_or_else(|| {
            E::Conflict(format!(
                "retained worktree missing expires_at: {}",
                record.worktree_id
            ))
        })?;
        return Ok(scope.now_dt >= parse_timestamp(expires)?);
    }
    Ok(true)
}
