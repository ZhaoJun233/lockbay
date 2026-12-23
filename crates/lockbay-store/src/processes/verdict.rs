use super::{
    record::{self, NewProcessVerdict, ProcessVerdictRecord},
    verdict_ops::{self, VERDICT_COLS},
};
use crate::{Blackboard, BoardError, StoreError, goals::require_goal};
use lockbay_core::GoalId;
use rusqlite::TransactionBehavior;

impl Blackboard {
    pub fn record_verdict(
        &mut self,
        input: &NewProcessVerdict,
    ) -> Result<ProcessVerdictRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = verdict_ops::record_verdict_tx(&tx, input)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(created)
    }

    pub fn list_verdicts(&self, goal_id: &GoalId) -> Result<Vec<ProcessVerdictRecord>, BoardError> {
        require_goal(&self.conn, goal_id)?;
        let sql = format!(
            "SELECT {VERDICT_COLS} FROM process_verdicts WHERE goal_id = ?1 \
             ORDER BY created_at ASC, rowid ASC;"
        );
        let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
        let rows = stmt
            .query_map([goal_id.as_str()], record::map_verdict_row)
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        rows.into_iter()
            .map(|r| r.map_err(BoardError::from))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NewGoal, NewProcess, ProcessStatePatch, usage::Limits};
    use lockbay_core::{
        CapMask, ContextMode, IsolationMode, PermissionMode, ProcessId, ProcessKind, ProcessState,
        ReviewVerdict, ReviewVerdictStatus,
    };
    use tempfile::tempdir;

    #[test]
    fn record_verdict_rejects_duplicate_and_non_live_reviewer() {
        let dir = tempdir().ok();
        let Some(dir) = dir else {
            panic!("tempdir failed");
        };
        let mut board = match Blackboard::new(&dir.path().join("board.db")) {
            Ok(b) => b,
            Err(e) => panic!("open board: {e}"),
        };
        let gid: GoalId = "goal-vdup1".parse().unwrap_or_else(|_| unreachable!());
        let root_id: ProcessId = "proc-rootv1".parse().unwrap_or_else(|_| unreachable!());
        let rev1_id: ProcessId = "proc-revv1".parse().unwrap_or_else(|_| unreachable!());
        let rev2_id: ProcessId = "proc-revv2".parse().unwrap_or_else(|_| unreachable!());
        assert!(
            board
                .create_goal(&NewGoal {
                    goal_id: gid.clone(),
                    workspace_id: "ws-1".into(),
                    title: "T".into(),
                    prompt: "P".into(),
                    permission_mode: PermissionMode::Auto,
                    isolation_mode: IsolationMode::SharedReadWrite,
                    model_name: None,
                    reasoning_effort: None,
                    reference_dirs: vec![],
                    usage_limits: Limits::default(),
                })
                .is_ok()
        );
        assert!(
            board
                .create_process(&NewProcess {
                    process_id: root_id.clone(),
                    goal_id: gid.clone(),
                    parent_id: None,
                    kind: ProcessKind::Root,
                    isolation_mode: IsolationMode::SharedReadWrite,
                    context_mode: ContextMode::Persistent,
                    cap_mask: CapMask::for_kind(ProcessKind::Root),
                    depth: 0,
                    generation: 1,
                    preset_id: "claude".into(),
                    model_name: None,
                    reasoning_effort: None,
                    worktree_path: None,
                })
                .is_ok()
        );
        for rid in [&rev1_id, &rev2_id] {
            assert!(
                board
                    .create_process(&NewProcess {
                        process_id: rid.clone(),
                        goal_id: gid.clone(),
                        parent_id: Some(root_id.clone()),
                        kind: ProcessKind::Reviewer,
                        isolation_mode: IsolationMode::SharedReadOnly,
                        context_mode: ContextMode::Fresh,
                        cap_mask: CapMask::for_kind(ProcessKind::Reviewer),
                        depth: 1,
                        generation: 1,
                        preset_id: "claude".into(),
                        model_name: None,
                        reasoning_effort: None,
                        worktree_path: None,
                    })
                    .is_ok()
            );
            assert!(
                board
                    .update_process_state(
                        rid,
                        &ProcessStatePatch {
                            next_state: ProcessState::Running,
                            worktree_path: None,
                            snapshot_commit: None,
                            exit_summary: None,
                        },
                    )
                    .is_ok()
            );
        }
        let pass = ReviewVerdict {
            status: ReviewVerdictStatus::Pass,
            summary: "Looks good".into(),
            findings: vec![],
        };
        assert!(
            board
                .record_verdict(&NewProcessVerdict {
                    verdict_id: "vrd-1".into(),
                    goal_id: gid.clone(),
                    reviewer_process_id: rev1_id.clone(),
                    target_process_id: None,
                    verdict: pass.clone(),
                    snapshot_commit: None,
                })
                .is_ok()
        );
        // 并发/重复提交必须返回 Conflict (409)。
        let dup = board.record_verdict(&NewProcessVerdict {
            verdict_id: "vrd-2".into(),
            goal_id: gid.clone(),
            reviewer_process_id: rev1_id,
            target_process_id: None,
            verdict: pass.clone(),
            snapshot_commit: None,
        });
        assert!(matches!(dup, Err(BoardError::Conflict(_))));

        // 非活跃 Reviewer 提交必须返回 Conflict (409)。
        assert!(
            board
                .update_process_state(
                    &rev2_id,
                    &ProcessStatePatch {
                        next_state: ProcessState::Completed,
                        worktree_path: None,
                        snapshot_commit: None,
                        exit_summary: Some("done".into()),
                    },
                )
                .is_ok()
        );
        let dead = board.record_verdict(&NewProcessVerdict {
            verdict_id: "vrd-3".into(),
            goal_id: gid,
            reviewer_process_id: rev2_id,
            target_process_id: None,
            verdict: pass,
            snapshot_commit: None,
        });
        assert!(matches!(dead, Err(BoardError::Conflict(_))));
    }
}
