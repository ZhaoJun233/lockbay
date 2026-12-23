use super::write::{append_event_in_tx, validate_event};
use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{NewWorkspaceEvent, WorkspaceEventRecord};
use rusqlite::{Transaction, TransactionBehavior};

impl Blackboard {
    /// 通用原子入口：`work` 内的状态变更与 `events` 在同一 `BEGIN IMMEDIATE` 事务内提交。
    pub fn commit_with_events<T>(
        &mut self,
        events: &[NewWorkspaceEvent],
        work: impl FnOnce(&Transaction<'_>) -> Result<T, BoardError>,
    ) -> Result<(T, Vec<WorkspaceEventRecord>), BoardError> {
        for event in events {
            validate_event(event)?;
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let value = work(&tx)?;
        let appended = events
            .iter()
            .map(|event| append_event_in_tx(&tx, event))
            .collect::<Result<Vec<_>, _>>()?;
        tx.commit().map_err(StoreError::from)?;
        Ok((value, appended))
    }
}
