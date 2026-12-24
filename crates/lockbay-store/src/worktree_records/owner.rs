use super::{WorktreeRecord, WorktreeRecordState};
use crate::{Blackboard, BoardError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorktreeOwner {
    KernelManaged,
    TaskManaged,
    Unresolved,
    Unknown,
}

fn matches_id(a: &str, b: &str) -> bool {
    if cfg!(any(windows, target_os = "macos")) {
        a.trim_end_matches([' ', '.'])
            .eq_ignore_ascii_case(b.trim_end_matches([' ', '.']))
    } else {
        a == b
    }
}

impl Blackboard {
    /// Return the canonical record alongside ownership. Ambiguous aliases are read-only.
    pub fn worktree_owner(
        &self,
        workspace_id: &str,
        id: &str,
    ) -> Result<(WorktreeOwner, Option<WorktreeRecord>), BoardError> {
        use WorktreeOwner::*;
        super::validate::require_text(workspace_id, "workspace_id")?;
        super::validate::require_text(id, "worktree_id")?;
        let mut rows = Vec::new();
        if crate::migration_v3::v3_table_available(&self.conn, "worktree_records")? {
            crate::migration_v3::require_v3_table(&self.conn, "tasks")?;
            if cfg!(any(windows, target_os = "macos")) {
                rows = super::store::list_by(
                    &self.conn,
                    "workspace_id=?1 AND rtrim(worktree_id,' .')=?2 COLLATE NOCASE",
                    &[workspace_id, id.trim_end_matches([' ', '.'])],
                )?;
            } else if let Some(row) = super::store::fetch_record(&self.conn, workspace_id, id)? {
                rows.push(row);
            }
        }
        let mut records = rows.into_iter();
        let record = records.next();
        let task = self.task_worktree_refs()?.iter().any(|t| {
            t.worktree_id
                .as_deref()
                .is_some_and(|key| matches_id(key, id))
                || t.worktree_path
                    .as_deref()
                    .and_then(|path| {
                        path.trim_end_matches(['/', '\\'])
                            .rsplit(['/', '\\'])
                            .next()
                    })
                    .is_some_and(|key| matches_id(key, id))
        });
        let owner = match &record {
            Some(r)
                if task
                    || records.next().is_some()
                    || r.state == WorktreeRecordState::Unresolved =>
            {
                Unresolved
            }
            Some(_) => KernelManaged,
            None if task => TaskManaged,
            None => Unknown,
        };
        Ok((owner, record))
    }
}
