use crate::{Blackboard, BoardError, StoreError};

pub struct TaskWorktreeRef {
    pub worktree_id: Option<String>,
    pub worktree_path: Option<String>,
}

impl Blackboard {
    /// 全量任务对工作树的占用绑定（含已 FAILED 等终态任务），用于清理前的归属排斥核验。
    pub fn task_worktree_refs(&self) -> Result<Vec<TaskWorktreeRef>, BoardError> {
        if !crate::migration::table_exists(&self.conn, "tasks")? {
            return Ok(Vec::new());
        }
        let mut stmt = self
            .conn
            .prepare(
                "SELECT worktree_id, worktree_path FROM tasks \
                 WHERE worktree_id IS NOT NULL OR worktree_path IS NOT NULL;",
            )
            .map_err(StoreError::from)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(TaskWorktreeRef {
                    worktree_id: row.get(0)?,
                    worktree_path: row.get(1)?,
                })
            })
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        Ok(rows)
    }
}
