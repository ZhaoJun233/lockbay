use super::compound_common::append_events_for_workspace;
use crate::{
    Blackboard, BoardError, NewProcessAsk, ProcessAskRecord, StoreError,
    goals::require_goal,
    processes::{
        cancel_open_asks_tx, create_ask_tx, escalate_ask_tx, reply_ask_tx, require_process,
    },
};
use lockbay_core::{NewWorkspaceEvent, ProcessId, WorkspaceEventRecord};
use rusqlite::TransactionBehavior;

type AskWithEvents = (ProcessAskRecord, Vec<WorkspaceEventRecord>);

impl Blackboard {
    /// 同事务原子创建 Ask 并追加事件。
    pub fn create_ask_with_events(
        &mut self,
        ask: &NewProcessAsk,
        events: &[NewWorkspaceEvent],
    ) -> Result<AskWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = create_ask_tx(&tx, ask)?;
        let workspace_id = require_goal(&tx, &created.goal_id)?.workspace_id;
        let appended = append_events_for_workspace(&tx, &workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }

    /// 同事务原子答复 Ask 并追加事件。
    pub fn reply_ask_with_events(
        &mut self,
        ask_id: &str,
        answer: &str,
        events: &[NewWorkspaceEvent],
    ) -> Result<AskWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = reply_ask_tx(&tx, ask_id, answer)?;
        let workspace_id = require_goal(&tx, &updated.goal_id)?.workspace_id;
        let appended = append_events_for_workspace(&tx, &workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务原子升级 Ask 并追加事件。
    pub fn escalate_ask_with_events(
        &mut self,
        ask_id: &str,
        events: &[NewWorkspaceEvent],
    ) -> Result<AskWithEvents, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = escalate_ask_tx(&tx, ask_id)?;
        let workspace_id = require_goal(&tx, &updated.goal_id)?.workspace_id;
        let appended = append_events_for_workspace(&tx, &workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务原子取消进程全部 Open Ask 并追加事件。
    pub fn cancel_open_asks_with_events(
        &mut self,
        process_id: &ProcessId,
        events: &[NewWorkspaceEvent],
    ) -> Result<(usize, Vec<WorkspaceEventRecord>), BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let process = require_process(&tx, process_id)?;
        let workspace_id = require_goal(&tx, &process.goal_id)?.workspace_id;
        let count = cancel_open_asks_tx(&tx, process_id)?;
        let appended = append_events_for_workspace(&tx, &workspace_id, events)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((count, appended))
    }
}
