use super::{AgentSessionMeta, COLS, NewAgentSessionMeta, map_row};
use crate::{
    Blackboard, BoardError, StoreError,
    goals::{now_utc, require_goal},
};
use lockbay_core::GoalId;
use rusqlite::{OptionalExtension, TransactionBehavior, params};

fn normalize_key(raw: Option<&str>) -> Result<Option<String>, BoardError> {
    let Some(key) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if key.len() > 128 || key.chars().any(char::is_control) {
        return Err(BoardError::Validation(
            "idempotency_key must be 1-128 non-control characters".into(),
        ));
    }
    Ok(Some(key.to_owned()))
}

impl Blackboard {
    pub fn upsert_agent_session_meta(
        &mut self,
        meta: &NewAgentSessionMeta,
    ) -> Result<AgentSessionMeta, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let stored = Self::upsert_meta_tx(&tx, meta)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(stored)
    }

    pub(crate) fn upsert_meta_tx(
        tx: &rusqlite::Transaction<'_>,
        meta: &NewAgentSessionMeta,
    ) -> Result<AgentSessionMeta, BoardError> {
        if meta.confirmed_seq < 0 {
            return Err(BoardError::Validation("confirmed_seq must be >= 0".into()));
        }
        if meta.max_turns.is_some_and(|v| v < 1) {
            return Err(BoardError::Validation("max_turns must be >= 1".into()));
        }
        if meta
            .context_threshold_pct
            .is_some_and(|v| !(10..=100).contains(&v))
        {
            return Err(BoardError::Validation(
                "context_threshold_pct must be 10..=100".into(),
            ));
        }
        let idem = normalize_key(meta.idempotency_key.as_deref())?;
        require_goal(tx, &meta.goal_id)?;
        if let Some(source) = &meta.source_goal_id {
            require_goal(tx, source)?;
        }
        if let Some(key) = idem.as_deref() {
            let other: Option<String> = tx.query_row(
                "SELECT goal_id FROM agent_session_meta WHERE idempotency_key = ?1 AND goal_id != ?2;",
                params![key, meta.goal_id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(StoreError::from)?;
            if other.is_some() {
                return Err(BoardError::Conflict(
                    "idempotency_key already belongs to another goal".into(),
                ));
            }
        }
        let now = now_utc(tx)?;
        tx.execute(
            "INSERT INTO agent_session_meta (goal_id,process_id,source_goal_id,\
             provider_session_id,failure_reason,\
             confirmed_seq,idempotency_key,resumable,max_turns,\
             context_threshold_pct,max_exec_ms,created_at,updated_at) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) \
             ON CONFLICT(goal_id) DO UPDATE SET \
             process_id=excluded.process_id,\
             source_goal_id=excluded.source_goal_id,\
             provider_session_id=excluded.provider_session_id,\
             failure_reason=excluded.failure_reason,\
             confirmed_seq=excluded.confirmed_seq,\
             idempotency_key=excluded.idempotency_key,\
             resumable=excluded.resumable,\
             max_turns=excluded.max_turns,\
             context_threshold_pct=excluded.context_threshold_pct,\
             max_exec_ms=excluded.max_exec_ms,\
             updated_at=excluded.updated_at;",
            params![
                meta.goal_id.as_str(),
                meta.process_id,
                meta.source_goal_id.as_ref().map(GoalId::as_str),
                meta.provider_session_id,
                meta.failure_reason,
                meta.confirmed_seq,
                idem,
                i64::from(meta.resumable),
                meta.max_turns.map(i64::from),
                meta.context_threshold_pct.map(i64::from),
                meta.max_exec_ms
                    .map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
                now,
                now,
            ],
        )
        .map_err(StoreError::from)?;
        let sql = format!("SELECT {COLS} FROM agent_session_meta WHERE goal_id = ?1;");
        let stored = tx
            .query_row(&sql, [meta.goal_id.as_str()], map_row)
            .map_err(StoreError::from)??;
        Ok(stored)
    }

    fn session_row_exists(
        tx: &rusqlite::Transaction<'_>,
        goal_id: &GoalId,
    ) -> Result<bool, BoardError> {
        let exists: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM agent_session_meta WHERE goal_id = ?1;",
                [goal_id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(StoreError::from)?;
        Ok(exists.is_some())
    }

    /// 仅更新失败态字段，保留其余列（避免以解码失败误判为不存在后整行覆盖）。
    pub fn update_agent_session_failure(
        &mut self,
        goal_id: &GoalId,
        reason: &str,
        resumable: bool,
        latest_seq: i64,
    ) -> Result<bool, BoardError> {
        if latest_seq < 0 {
            return Err(BoardError::Validation("confirmed_seq must be >= 0".into()));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        if !Self::session_row_exists(&tx, goal_id)? {
            return Ok(false);
        }
        let now = now_utc(&tx)?;
        tx.execute(
            "UPDATE agent_session_meta SET failure_reason = ?2, resumable = ?3, \
             confirmed_seq = MAX(confirmed_seq, ?4), updated_at = ?5 WHERE goal_id = ?1;",
            params![
                goal_id.as_str(),
                reason,
                i64::from(resumable),
                latest_seq,
                now
            ],
        )
        .map_err(StoreError::from)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(true)
    }

    /// 仅推进确认游标，其他列保持不变。
    pub fn update_agent_session_confirmed_seq(
        &mut self,
        goal_id: &GoalId,
        latest_seq: i64,
    ) -> Result<bool, BoardError> {
        if latest_seq < 0 {
            return Err(BoardError::Validation("confirmed_seq must be >= 0".into()));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        if !Self::session_row_exists(&tx, goal_id)? {
            return Ok(false);
        }
        let now = now_utc(&tx)?;
        tx.execute(
            "UPDATE agent_session_meta SET confirmed_seq = MAX(confirmed_seq, ?2), \
             updated_at = ?3 WHERE goal_id = ?1;",
            params![goal_id.as_str(), latest_seq, now],
        )
        .map_err(StoreError::from)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(true)
    }

    /// 仅更新 Provider 会话标识并推进确认游标，保留其余会话元数据。
    pub fn update_agent_session_provider_session(
        &mut self,
        goal_id: &GoalId,
        session_id: &str,
        latest_seq: i64,
    ) -> Result<bool, BoardError> {
        if latest_seq < 0 {
            return Err(BoardError::Validation("confirmed_seq must be >= 0".into()));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        if !Self::session_row_exists(&tx, goal_id)? {
            return Ok(false);
        }
        let now = now_utc(&tx)?;
        tx.execute(
            "UPDATE agent_session_meta SET provider_session_id = ?2, \
             confirmed_seq = MAX(confirmed_seq, ?3), updated_at = ?4 WHERE goal_id = ?1;",
            params![goal_id.as_str(), session_id, latest_seq, now],
        )
        .map_err(StoreError::from)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(true)
    }
}
