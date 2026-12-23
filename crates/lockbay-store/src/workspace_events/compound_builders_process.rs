use super::{compound_builders_common::append_built_events, model::BuiltWorkspaceEvent};
use crate::{
    Blackboard, BoardError, NewProcess, ProcessRecord, ProcessStatePatch, StoreError,
    goals::require_goal,
    processes::{create_process_tx, update_process_state_tx},
};
use lockbay_core::{ProcessId, WorkspaceEventRecord};
use rusqlite::TransactionBehavior;

type ProcessEvents = (ProcessRecord, Vec<WorkspaceEventRecord>);

impl Blackboard {
    /// 同事务创建 Process 并由调用方闭包构造事件载荷。
    pub fn create_process_with_event_builder<F>(
        &mut self,
        proc: &NewProcess,
        build: F,
    ) -> Result<ProcessEvents, BoardError>
    where
        F: FnOnce(&ProcessRecord) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = create_process_tx(&tx, proc)?;
        let workspace_id = require_goal(&tx, &created.goal_id)?.workspace_id;
        let built = build(&created)?;
        let appended = append_built_events(&tx, &workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }

    /// 同事务更新 Process 状态并由调用方闭包构造事件载荷。
    pub fn update_process_state_with_event_builder<F>(
        &mut self,
        process_id: &ProcessId,
        patch: &ProcessStatePatch,
        build: F,
    ) -> Result<ProcessEvents, BoardError>
    where
        F: FnOnce(&ProcessRecord) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = update_process_state_tx(&tx, process_id, patch)?;
        let workspace_id = require_goal(&tx, &updated.goal_id)?.workspace_id;
        let built = build(&updated)?;
        let appended = append_built_events(&tx, &workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }
}
