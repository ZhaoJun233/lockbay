use super::compound_common::append_events_for_workspace;
use crate::{
    Blackboard, BoardError, NewProcessVerdict, ProcessVerdictRecord, StoreError,
    goals::require_goal, processes::record_verdict_tx,
};
use lockbay_core::{NewWorkspaceEvent, WorkspaceEventRecord};
use rusqlite::TransactionBehavior;

impl Blackboard {
    /// 同事务原子落库 Review Verdict 并追加事件。
    pub fn record_verdict_with_events(
        &mut self,
        input: &NewProcessVerdict,
        events: &[NewWorkspaceEvent],
    ) -> Result<(ProcessVerdictRecord, Vec<WorkspaceEventRecord>), BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = record_verdict_tx(&tx, input)?;
        let workspace_id = require_goal(&tx, &created.goal_id)?.workspace_id;
        let appended = append_events_for_workspace(&tx, &workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }
}
