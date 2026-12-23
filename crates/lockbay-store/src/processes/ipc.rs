use super::{
    ask_ops::{self, ASK_COLS},
    record,
};
use crate::{Blackboard, BoardError, StoreError, goals::require_goal};
use lockbay_core::{GoalId, ProcessId};
use record::{NewProcessAsk, ProcessAskRecord};
use rusqlite::TransactionBehavior;

impl Blackboard {
    pub fn create_ask(&mut self, ask: &NewProcessAsk) -> Result<ProcessAskRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let created = ask_ops::create_ask_tx(&tx, ask)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(created)
    }

    pub fn reply_ask(
        &mut self,
        ask_id: &str,
        answer: &str,
    ) -> Result<ProcessAskRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = ask_ops::reply_ask_tx(&tx, ask_id, answer)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }

    pub fn escalate_ask(&mut self, ask_id: &str) -> Result<ProcessAskRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let updated = ask_ops::escalate_ask_tx(&tx, ask_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }
}

impl Blackboard {
    pub fn get_ask(&self, ask_id: &str) -> Result<Option<ProcessAskRecord>, BoardError> {
        ask_ops::fetch_ask(&self.conn, ask_id)
    }

    pub fn list_asks(
        &self,
        goal_id: &GoalId,
        open_only: bool,
    ) -> Result<Vec<ProcessAskRecord>, BoardError> {
        require_goal(&self.conn, goal_id)?;
        let filter = if open_only {
            "AND status = 'OPEN' "
        } else {
            ""
        };
        let sql = format!(
            "SELECT {ASK_COLS} FROM process_asks WHERE goal_id = ?1 {filter}\
             ORDER BY created_at ASC, rowid ASC;"
        );
        let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
        let rows = stmt
            .query_map([goal_id.as_str()], record::map_ask_row)
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        rows.into_iter()
            .map(|r| r.map_err(BoardError::from))
            .collect()
    }

    pub fn cancel_open_asks(&mut self, process_id: &ProcessId) -> Result<usize, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let count = ask_ops::cancel_open_asks_tx(&tx, process_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(count)
    }
}
