use super::{compound_builders_common::append_built_events, model::BuiltWorkspaceEvent};
use crate::{
    Blackboard, BoardError, NewProcessAsk, ProcessAskRecord, StoreError,
    goals::require_goal,
    processes::{
        ASK_COLS, cancel_open_asks_tx, create_ask_tx, escalate_ask_tx, map_ask_row, reply_ask_tx,
        require_ask, require_process,
    },
};
use lockbay_core::{ProcessId, WorkspaceEventRecord};
use rusqlite::{TransactionBehavior, params};

type AskEvents = (ProcessAskRecord, Vec<WorkspaceEventRecord>);

impl Blackboard {
    /// 同事务创建 Ask 并由调用方闭包构造事件载荷。
    pub fn create_ask_with_event_builder<F>(
        &mut self,
        ask: &NewProcessAsk,
        build: F,
    ) -> Result<AskEvents, BoardError>
    where
        F: FnOnce(&ProcessAskRecord) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = create_ask_tx(&tx, ask)?;
        let workspace_id = require_goal(&tx, &created.goal_id)?.workspace_id;
        let built = build(&created)?;
        let appended = append_built_events(&tx, &workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((created, appended))
    }

    /// 同事务答复 Ask 并由调用方闭包构造事件载荷。
    pub fn reply_ask_with_event_builder<F>(
        &mut self,
        ask_id: &str,
        answer: &str,
        build: F,
    ) -> Result<AskEvents, BoardError>
    where
        F: FnOnce(&ProcessAskRecord) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = reply_ask_tx(&tx, ask_id, answer)?;
        let workspace_id = require_goal(&tx, &updated.goal_id)?.workspace_id;
        let built = build(&updated)?;
        let appended = append_built_events(&tx, &workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }

    /// 同事务升级 Ask 并由调用方闭包构造事件载荷。
    pub fn escalate_ask_with_event_builder<F>(
        &mut self,
        ask_id: &str,
        build: F,
    ) -> Result<AskEvents, BoardError>
    where
        F: FnOnce(&ProcessAskRecord) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = escalate_ask_tx(&tx, ask_id)?;
        let workspace_id = require_goal(&tx, &updated.goal_id)?.workspace_id;
        let built = build(&updated)?;
        let appended = append_built_events(&tx, &workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((updated, appended))
    }
}

impl Blackboard {
    /// 同事务取消某进程全部 Open Ask，并把取消后的完整 Ask 记录交给闭包构造事件载荷。
    pub fn cancel_open_asks_with_event_builder<F>(
        &mut self,
        process_id: &ProcessId,
        build: F,
    ) -> Result<(usize, Vec<WorkspaceEventRecord>), BoardError>
    where
        F: FnOnce(&[ProcessAskRecord]) -> Result<Vec<BuiltWorkspaceEvent>, BoardError>,
    {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let process = require_process(&tx, process_id)?;
        let workspace_id = require_goal(&tx, &process.goal_id)?.workspace_id;
        let sql = format!(
            "SELECT {ASK_COLS} FROM process_asks WHERE from_process_id = ?1 \
             AND status = 'OPEN' ORDER BY created_at ASC, rowid ASC;"
        );
        let open_ids: Vec<String> = {
            let mut stmt = tx.prepare(&sql).map_err(StoreError::from)?;
            let rows = stmt
                .query_map(params![process_id.as_str()], map_ask_row)
                .map_err(StoreError::from)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(StoreError::from)?;
            rows.into_iter()
                .map(|row| row.map(|rec: ProcessAskRecord| rec.ask_id))
                .collect::<Result<Vec<_>, _>>()
                .map_err(BoardError::from)?
        };
        let count = cancel_open_asks_tx(&tx, process_id)?;
        let mut updated = Vec::with_capacity(open_ids.len());
        for ask_id in &open_ids {
            updated.push(require_ask(&tx, ask_id)?);
        }
        let built = build(&updated)?;
        let appended = append_built_events(&tx, &workspace_id, built)?;
        tx.commit().map_err(StoreError::from)?;
        Ok((count, appended))
    }
}
