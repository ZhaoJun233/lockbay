use super::{compound_builders_common::append_built_events, model::BuiltWorkspaceEvent};
use crate::{
    Blackboard, BoardError, NewProcessVerdict, ProcessVerdictRecord, StoreError,
    goals::require_goal, processes::record_verdict_tx,
};
use lockbay_core::WorkspaceEventRecord;
use rusqlite::TransactionBehavior;

impl Blackboard {
    /// 同事务落库 Review Verdict 并由调用方闭包构造事件载荷。
    pub fn record_verdict_with_event_builder<F>(
        &mut self,
        input: &NewProcessVerdict,
        build: F,
    ) -> Result<(ProcessVerdictRecord, Vec<WorkspaceEventRecord>), BoardError>
    where
        F: FnOnce(&ProcessVerdictRecord) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = record_verdict_tx(&tx, input)?;
        let workspace_id = require_goal(&tx, &created.goal_id)?.workspace_id;
        let built = build(&created)?;
        let appended = append_built_events(&tx, &workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }
}
