use super::{ops, record};
use crate::{Blackboard, BoardError, StoreError};
use lockbay_core::{GoalId, PermissionMode};
use rusqlite::TransactionBehavior;

impl Blackboard {
    /// Atomically update permission mode and optional reasoning_effort in one transaction.
    pub fn update_goal_permission_config(
        &mut self,
        goal_id: &GoalId,
        mode: PermissionMode,
        effort: Option<&str>,
    ) -> Result<record::GoalRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = ops::update_goal_permission_config_tx(&tx, goal_id, mode, effort)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}
