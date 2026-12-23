use super::{record, require_process};
use crate::{BoardError, StoreError, goals::now_utc};
use lockbay_core::ProcessId;
use record::{AskStatus, NewProcessAsk, ProcessAskRecord};
use rusqlite::{Connection, OptionalExtension, params};

pub(crate) const ASK_COLS: &str = "ask_id,goal_id,from_process_id,to_process_id,question,answer,\
escalated_to_user,status,created_at,answered_at";

pub(crate) fn fetch_ask(
    conn: &Connection,
    ask_id: &str,
) -> Result<Option<ProcessAskRecord>, BoardError> {
    let sql = format!("SELECT {ASK_COLS} FROM process_asks WHERE ask_id = ?1;");
    match conn
        .query_row(&sql, [ask_id], record::map_ask_row)
        .optional()
        .map_err(StoreError::from)?
    {
        Some(parsed) => Ok(Some(parsed?)),
        None => Ok(None),
    }
}

pub(crate) fn require_ask(conn: &Connection, ask_id: &str) -> Result<ProcessAskRecord, BoardError> {
    fetch_ask(conn, ask_id)?.ok_or_else(|| BoardError::NotFound(format!("Ask not found: {ask_id}")))
}

/// 在调用方事务内创建 Ask，不提交事务。
pub(crate) fn create_ask_tx(
    conn: &Connection,
    ask: &NewProcessAsk,
) -> Result<ProcessAskRecord, BoardError> {
    if ask.ask_id.trim().is_empty() || ask.question.trim().is_empty() {
        return Err(BoardError::Validation(
            "Ask id and question must be non-empty".into(),
        ));
    }
    let from = require_process(conn, &ask.from_process_id)?;
    if from.goal_id != ask.goal_id {
        return Err(BoardError::Validation(
            "Asking process must belong to the target goal".into(),
        ));
    }
    if let Some(to_id) = &ask.to_process_id {
        let to = require_process(conn, to_id)?;
        if to.goal_id != ask.goal_id {
            return Err(BoardError::Validation(
                "Recipient process must belong to the target goal".into(),
            ));
        }
    }
    let now = now_utc(conn)?;
    conn.execute(
        "INSERT INTO process_asks (ask_id,goal_id,from_process_id,to_process_id,\
         question,escalated_to_user,status,created_at) VALUES (?1,?2,?3,?4,?5,0,'OPEN',?6);",
        params![
            ask.ask_id,
            ask.goal_id.as_str(),
            ask.from_process_id.as_str(),
            ask.to_process_id.as_ref().map(ProcessId::as_str),
            ask.question,
            now,
        ],
    )
    .map_err(StoreError::from)?;
    require_ask(conn, &ask.ask_id)
}

/// 在调用方事务内答复 Open Ask，不提交事务。
pub(crate) fn reply_ask_tx(
    conn: &Connection,
    ask_id: &str,
    answer: &str,
) -> Result<ProcessAskRecord, BoardError> {
    if answer.trim().is_empty() {
        return Err(BoardError::Validation(
            "Ask answer must be non-empty".into(),
        ));
    }
    let existing = require_ask(conn, ask_id)?;
    if existing.status != AskStatus::Open {
        return Err(BoardError::Conflict(format!(
            "Ask {ask_id} is already {}",
            existing.status.as_str()
        )));
    }
    let now = now_utc(conn)?;
    conn.execute(
        "UPDATE process_asks SET status = 'ANSWERED', answer = ?1, answered_at = ?2 \
         WHERE ask_id = ?3 AND status = 'OPEN';",
        params![answer, now, ask_id],
    )
    .map_err(StoreError::from)?;
    require_ask(conn, ask_id)
}

/// 在调用方事务内升级 Open Ask，不提交事务。
pub(crate) fn escalate_ask_tx(
    conn: &Connection,
    ask_id: &str,
) -> Result<ProcessAskRecord, BoardError> {
    let existing = require_ask(conn, ask_id)?;
    if existing.status != AskStatus::Open {
        return Err(BoardError::Conflict(format!(
            "Cannot escalate closed ask {ask_id}"
        )));
    }
    conn.execute(
        "UPDATE process_asks SET escalated_to_user = 1 WHERE ask_id = ?1 AND status = 'OPEN';",
        [ask_id],
    )
    .map_err(StoreError::from)?;
    require_ask(conn, ask_id)
}

/// 在调用方事务内取消某进程发起的全部 Open Ask，不提交事务。
pub(crate) fn cancel_open_asks_tx(
    conn: &Connection,
    process_id: &ProcessId,
) -> Result<usize, BoardError> {
    require_process(conn, process_id)?;
    let count = conn
        .execute(
            "UPDATE process_asks SET status = 'CANCELLED' \
             WHERE from_process_id = ?1 AND status = 'OPEN';",
            [process_id.as_str()],
        )
        .map_err(StoreError::from)?;
    Ok(count)
}
