use super::compound_common::append_events_for_workspace;
use crate::{
    Blackboard, BoardError, GoalRecord, NewGoal, StoreError,
    goals::{
        create_goal_tx, update_goal_permission_config_tx, update_goal_permission_tx,
        update_goal_state_tx,
    },
};
use lockbay_core::{GoalId, GoalState, NewWorkspaceEvent, PermissionMode, WorkspaceEventRecord};
use rusqlite::TransactionBehavior;

type GoalWithEvents = (GoalRecord, Vec<WorkspaceEventRecord>);

impl Blackboard {
    /// 同事务原子创建 Goal 并追加事件。
    pub fn create_goal_with_events(
        &mut self,
        goal: &NewGoal,
        events: &[NewWorkspaceEvent],
    ) -> Result<GoalWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = create_goal_tx(&tx, goal)?;
        let appended = append_events_for_workspace(&tx, &created.workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }

    /// 同事务原子更新 Goal 状态并追加事件。
    pub fn update_goal_state_with_events(
        &mut self,
        goal_id: &GoalId,
        next: GoalState,
        events: &[NewWorkspaceEvent],
    ) -> Result<GoalWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = update_goal_state_tx(&tx, goal_id, next)?;
        let appended = append_events_for_workspace(&tx, &updated.workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务原子更新 Goal 权限模式并追加事件。
    pub fn update_goal_permission_with_events(
        &mut self,
        goal_id: &GoalId,
        mode: PermissionMode,
        events: &[NewWorkspaceEvent],
    ) -> Result<GoalWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = update_goal_permission_tx(&tx, goal_id, mode)?;
        let appended = append_events_for_workspace(&tx, &updated.workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务原子更新权限模式与可选 reasoning_effort 并追加事件。
    pub fn update_goal_permission_config_with_events(
        &mut self,
        goal_id: &GoalId,
        mode: PermissionMode,
        effort: Option<&str>,
        events: &[NewWorkspaceEvent],
    ) -> Result<GoalWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = update_goal_permission_config_tx(&tx, goal_id, mode, effort)?;
        let appended = append_events_for_workspace(&tx, &updated.workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }
}
