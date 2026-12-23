use super::compound_common::append_events_for_workspace;
use crate::{
    Blackboard, BoardError, NewProcess, ProcessRecord, ProcessStatePatch, StoreError,
    goals::require_goal,
    processes::{create_process_tx, require_process, update_process_state_tx},
};
use lockbay_core::{NewWorkspaceEvent, ProcessId, ProcessState, WorkspaceEventRecord};
use rusqlite::TransactionBehavior;

type ProcessWithEvents = (ProcessRecord, Vec<WorkspaceEventRecord>);

impl Blackboard {
    /// 同事务原子创建 Process 并追加事件。
    pub fn create_process_with_events(
        &mut self,
        proc: &NewProcess,
        events: &[NewWorkspaceEvent],
    ) -> Result<ProcessWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = create_process_tx(&tx, proc)?;
        let workspace_id = require_goal(&tx, &created.goal_id)?.workspace_id;
        let appended = append_events_for_workspace(&tx, &workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }

    /// 同事务原子更新 Process 状态并追加事件。
    pub fn update_process_state_with_events(
        &mut self,
        process_id: &ProcessId,
        patch: &ProcessStatePatch,
        events: &[NewWorkspaceEvent],
    ) -> Result<ProcessWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = update_process_state_tx(&tx, process_id, patch)?;
        let workspace_id = require_goal(&tx, &updated.goal_id)?.workspace_id;
        let appended = append_events_for_workspace(&tx, &workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务原子回收（终态 -> REAPED）并追加事件。
    pub fn reap_process_with_events(
        &mut self,
        process_id: &ProcessId,
        exit_summary: Option<&str>,
        events: &[NewWorkspaceEvent],
    ) -> Result<ProcessWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        require_process(&tx, process_id)?;
        let patch = ProcessStatePatch {
            next_state: ProcessState::Reaped,
            worktree_path: None,
            snapshot_commit: None,
            exit_summary: exit_summary.map(str::to_owned),
        };
        let updated = update_process_state_tx(&tx, process_id, &patch)?;
        let workspace_id = require_goal(&tx, &updated.goal_id)?.workspace_id;
        let appended = append_events_for_workspace(&tx, &workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }
}
