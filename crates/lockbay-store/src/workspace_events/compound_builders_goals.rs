use super::{
    compound_builders_common::{append_built_events, fetch_meta},
    compound_common::append_events_for_workspace,
    model::BuiltWorkspaceEvent,
};
use crate::{
    Blackboard, BoardError, GoalRecord, NewGoal, StoreError,
    agent_sessions::AgentSessionMeta,
    goals::{
        GoalHandoffRecord, NewGoalHandoff, cancel_goal_with_session_meta_tx, create_goal_tx,
        fail_goal_with_session_meta_tx, record_goal_handoff_tx, require_goal,
        update_goal_permission_config_tx, update_goal_permission_tx, update_goal_state_tx,
    },
};
use lockbay_core::{GoalId, GoalState, NewWorkspaceEvent, PermissionMode, WorkspaceEventRecord};
use rusqlite::TransactionBehavior;

type GoalEvents = (GoalRecord, Vec<WorkspaceEventRecord>);

impl Blackboard {
    /// 同事务创建 Goal 并由调用方事务内闭包构造 `goal_updated` 载荷。
    pub fn create_goal_with_event_builder<F>(
        &mut self,
        goal: &NewGoal,
        seed: Option<&crate::agent_sessions::NewAgentSessionMeta>,
        build: F,
    ) -> Result<GoalEvents, BoardError>
    where
        F: FnOnce(
            &GoalRecord,
            Option<&AgentSessionMeta>,
        ) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = create_goal_tx(&tx, goal)?;
        if seed.is_some_and(|meta| meta.goal_id != goal.goal_id) {
            return Err(BoardError::Validation("session goal mismatch".into()));
        }
        let meta = seed
            .map(|value| Self::upsert_meta_tx(&tx, value))
            .transpose()?;
        let built = build(&created, meta.as_ref())?;
        let appended = append_built_events(&tx, &created.workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }

    /// 同事务更新 Goal 状态并由调用方闭包构造事件载荷。
    pub fn update_goal_state_with_event_builder<F>(
        &mut self,
        goal_id: &GoalId,
        next: GoalState,
        build: F,
    ) -> Result<GoalEvents, BoardError>
    where
        F: FnOnce(
            &GoalRecord,
            Option<&AgentSessionMeta>,
        ) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = update_goal_state_tx(&tx, goal_id, next)?;
        let meta = fetch_meta(&tx, goal_id)?;
        let built = build(&updated, meta.as_ref())?;
        let appended = append_built_events(&tx, &updated.workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务更新 Goal 权限模式并由调用方闭包构造事件载荷。
    pub fn update_goal_permission_with_event_builder<F>(
        &mut self,
        goal_id: &GoalId,
        mode: PermissionMode,
        build: F,
    ) -> Result<GoalEvents, BoardError>
    where
        F: FnOnce(
            &GoalRecord,
            Option<&AgentSessionMeta>,
        ) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = update_goal_permission_tx(&tx, goal_id, mode)?;
        let meta = fetch_meta(&tx, goal_id)?;
        let built = build(&updated, meta.as_ref())?;
        let appended = append_built_events(&tx, &updated.workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务更新权限模式/可选 reasoning_effort 并由调用方闭包构造事件载荷。
    pub fn update_goal_permission_config_with_event_builder<F>(
        &mut self,
        goal_id: &GoalId,
        mode: PermissionMode,
        effort: Option<&str>,
        build: F,
    ) -> Result<GoalEvents, BoardError>
    where
        F: FnOnce(
            &GoalRecord,
            Option<&AgentSessionMeta>,
        ) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = update_goal_permission_config_tx(&tx, goal_id, mode, effort)?;
        let meta = fetch_meta(&tx, goal_id)?;
        let built = build(&updated, meta.as_ref())?;
        let appended = append_built_events(&tx, &updated.workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }
}

impl Blackboard {
    /// 同事务落库 Goal 取消态、会话失败元数据并构造事件载荷；终态 Goal 先拒绝且不写任何行。
    pub fn cancel_goal_with_session_meta_with_event_builder<F>(
        &mut self,
        goal_id: &GoalId,
        build: F,
    ) -> Result<GoalEvents, BoardError>
    where
        F: FnOnce(
            &GoalRecord,
            Option<&AgentSessionMeta>,
        ) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = cancel_goal_with_session_meta_tx(&tx, goal_id)?;
        let meta = fetch_meta(&tx, goal_id)?;
        let built = build(&updated, meta.as_ref())?;
        let appended = append_built_events(&tx, &updated.workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务落库 Goal 失败态、会话失败元数据并构造事件载荷，任一步失败整体回滚。
    pub fn fail_goal_with_session_meta_with_event_builder<F>(
        &mut self,
        goal_id: &GoalId,
        reason: &str,
        resumable: bool,
        build: F,
    ) -> Result<GoalEvents, BoardError>
    where
        F: FnOnce(
            &GoalRecord,
            Option<&AgentSessionMeta>,
        ) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = fail_goal_with_session_meta_tx(&tx, goal_id, reason, resumable)?;
        let meta = fetch_meta(&tx, goal_id)?;
        let built = build(&updated, meta.as_ref())?;
        let appended = append_built_events(&tx, &updated.workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 供显式事件调用方使用的同事务失败落库封装。
    pub fn fail_goal_with_session_meta_with_events(
        &mut self,
        goal_id: &GoalId,
        reason: &str,
        resumable: bool,
        events: &[NewWorkspaceEvent],
    ) -> Result<GoalEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = fail_goal_with_session_meta_tx(&tx, goal_id, reason, resumable)?;
        let appended = append_events_for_workspace(&tx, &updated.workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务写入交接记录、推进 Goal 代数并构造事件载荷。
    pub fn record_goal_handoff_with_event_builder<F>(
        &mut self,
        handoff: &NewGoalHandoff,
        build: F,
    ) -> Result<(GoalHandoffRecord, Vec<WorkspaceEventRecord>), BoardError>
    where
        F: FnOnce(
            &GoalRecord,
            Option<&AgentSessionMeta>,
        ) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = record_goal_handoff_tx(&tx, handoff)?;
        let updated = require_goal(&tx, &handoff.goal_id)?;
        let meta = fetch_meta(&tx, &handoff.goal_id)?;
        let built = build(&updated, meta.as_ref())?;
        let appended = append_built_events(&tx, &updated.workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }
}
