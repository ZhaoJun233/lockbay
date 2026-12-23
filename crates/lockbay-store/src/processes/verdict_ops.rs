use super::{record, require_process};
use crate::{BoardError, StoreError, goals::now_utc};
use lockbay_core::{ProcessId, ProcessKind};
use record::{NewProcessVerdict, ProcessVerdictRecord};
use rusqlite::{Connection, params};

pub(crate) const VERDICT_COLS: &str = "verdict_id,goal_id,reviewer_process_id,target_process_id,status,\
summary,findings_json,snapshot_commit,created_at";

fn fetch_verdict(
    conn: &Connection,
    verdict_id: &str,
) -> Result<Option<ProcessVerdictRecord>, BoardError> {
    let sql = format!("SELECT {VERDICT_COLS} FROM process_verdicts WHERE verdict_id = ?1;");
    let row = conn
        .query_row(&sql, [verdict_id], record::map_verdict_row)
        .map(Some)
        .or_else(|err| match err {
            rusqlite::Error::QueryReturnedNoRows => Ok(None),
            other => Err(other),
        })
        .map_err(StoreError::from)?;
    Ok(row.transpose()?)
}

pub(crate) fn require_verdict(
    conn: &Connection,
    verdict_id: &str,
) -> Result<ProcessVerdictRecord, BoardError> {
    fetch_verdict(conn, verdict_id)?
        .ok_or_else(|| BoardError::NotFound(format!("Verdict not found: {verdict_id}")))
}

/// 在调用方事务内校验并落库 Review Verdict，不提交事务。
pub(crate) fn record_verdict_tx(
    conn: &Connection,
    input: &NewProcessVerdict,
) -> Result<ProcessVerdictRecord, BoardError> {
    if input.verdict_id.trim().is_empty() || !input.verdict.is_valid() {
        return Err(BoardError::Validation(
            "Verdict requires non-empty id, summary, and findings for NEEDS_FIX".into(),
        ));
    }
    let findings_json = serde_json::to_string(&input.verdict.findings).map_err(StoreError::from)?;
    let reviewer = require_process(conn, &input.reviewer_process_id)?;
    if reviewer.goal_id != input.goal_id || reviewer.kind != ProcessKind::Reviewer {
        return Err(BoardError::Validation(
            "Only a reviewer process in the same goal can submit a verdict".into(),
        ));
    }
    if !reviewer.state.is_live() {
        return Err(BoardError::Conflict(
            "Reviewer process is no longer live".into(),
        ));
    }
    let existing_count: i64 = conn
        .query_row(
            "SELECT COUNT(1) FROM process_verdicts WHERE reviewer_process_id = ?1;",
            [input.reviewer_process_id.as_str()],
            |row| row.get(0),
        )
        .map_err(StoreError::from)?;
    if existing_count > 0 {
        return Err(BoardError::Conflict(
            "Reviewer process has already submitted a verdict".into(),
        ));
    }
    if let Some(target_id) = &input.target_process_id {
        let target = require_process(conn, target_id)?;
        if target.goal_id != input.goal_id {
            return Err(BoardError::Validation(
                "Target process must belong to the same goal".into(),
            ));
        }
    }
    let now = now_utc(conn)?;
    conn.execute(
        "INSERT INTO process_verdicts (verdict_id,goal_id,reviewer_process_id,\
         target_process_id,status,summary,findings_json,snapshot_commit,created_at) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9);",
        params![
            input.verdict_id,
            input.goal_id.as_str(),
            input.reviewer_process_id.as_str(),
            input.target_process_id.as_ref().map(ProcessId::as_str),
            input.verdict.status.as_str(),
            input.verdict.summary,
            findings_json,
            input.snapshot_commit,
            now,
        ],
    )
    .map_err(StoreError::from)?;
    require_verdict(conn, &input.verdict_id)
}
