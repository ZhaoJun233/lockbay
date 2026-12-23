use crate::{
    Blackboard, BoardError, StoreError,
    goals::{now_utc, parse_col, require_goal},
};
use lockbay_core::GoalId;
use rusqlite::{OptionalExtension, Row, TransactionBehavior, params};

/// 独立会话元数据表（STRICT），不触碰既有 `goals`/`processes` 列序。
pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS agent_session_meta (
    goal_id TEXT PRIMARY KEY REFERENCES goals(goal_id) ON DELETE CASCADE,
    process_id TEXT,
    source_goal_id TEXT REFERENCES goals(goal_id) ON DELETE SET NULL,
    provider_session_id TEXT,
    failure_reason TEXT,
    confirmed_seq INTEGER NOT NULL DEFAULT 0 CHECK(confirmed_seq >= 0),
    idempotency_key TEXT UNIQUE,
    resumable INTEGER NOT NULL DEFAULT 0 CHECK(resumable IN (0, 1)),
    max_turns INTEGER CHECK(max_turns IS NULL OR max_turns >= 1),
    context_threshold_pct INTEGER CHECK(context_threshold_pct IS NULL OR (context_threshold_pct >= 10 AND context_threshold_pct <= 100)),
    max_exec_ms INTEGER CHECK(max_exec_ms IS NULL OR max_exec_ms >= 0),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_agent_session_source ON agent_session_meta(source_goal_id);
CREATE INDEX IF NOT EXISTS idx_agent_session_idem ON agent_session_meta(idempotency_key);";

#[rustfmt::skip]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentSessionMeta {
    pub goal_id: GoalId, pub process_id: Option<String>, pub source_goal_id: Option<GoalId>,
    pub provider_session_id: Option<String>, pub failure_reason: Option<String>,
    pub confirmed_seq: i64, pub idempotency_key: Option<String>, pub resumable: bool,
    pub max_turns: Option<u32>, pub context_threshold_pct: Option<u8>, pub max_exec_ms: Option<u64>,
    pub created_at: String, pub updated_at: String,
}

#[rustfmt::skip]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewAgentSessionMeta {
    pub goal_id: GoalId, pub process_id: Option<String>, pub source_goal_id: Option<GoalId>,
    pub provider_session_id: Option<String>, pub failure_reason: Option<String>,
    pub confirmed_seq: i64, pub idempotency_key: Option<String>, pub resumable: bool,
    pub max_turns: Option<u32>, pub context_threshold_pct: Option<u8>, pub max_exec_ms: Option<u64>,
}

#[rustfmt::skip]
pub(crate) const COLS: &str = "goal_id,process_id,source_goal_id,provider_session_id,failure_reason,confirmed_seq,idempotency_key,resumable,max_turns,context_threshold_pct,max_exec_ms,created_at,updated_at";

#[rustfmt::skip]
pub(crate) fn map_row(row: &Row<'_>) -> rusqlite::Result<Result<AgentSessionMeta, StoreError>> {
    let goal_raw: String = row.get(0)?;
    let source_raw: Option<String> = row.get(2)?;
    let confirmed: i64 = row.get(5)?;
    let resumable: i64 = row.get(7)?;
    let max_turns: Option<i64> = row.get(8)?;
    let threshold: Option<i64> = row.get(9)?;
    let max_exec: Option<i64> = row.get(10)?;
    let record = (|| -> Result<AgentSessionMeta, StoreError> {
        let source_goal_id = match source_raw.filter(|s| !s.is_empty()) {
            Some(raw) => Some(parse_col(&raw, "source_goal_id")?),
            None => None,
        };
        let max_turns = max_turns.map(|v| u32::try_from(v).map_err(|_| StoreError::Io(std::io::Error::other("invalid max_turns")))).transpose()?;
        let threshold = threshold.map(|v| u8::try_from(v).map_err(|_| StoreError::Io(std::io::Error::other("invalid context_threshold_pct")))).transpose()?;
        let max_exec_ms = max_exec.map(|v| u64::try_from(v).map_err(|_| StoreError::Io(std::io::Error::other("invalid max_exec_ms")))).transpose()?;
        Ok(AgentSessionMeta {
            goal_id: parse_col(&goal_raw, "goal_id")?, process_id: row.get(1)?, source_goal_id,
            provider_session_id: row.get(3)?, failure_reason: row.get(4)?, confirmed_seq: confirmed,
            idempotency_key: row.get(6)?, resumable: resumable != 0, max_turns,
            context_threshold_pct: threshold, max_exec_ms, created_at: row.get(11)?, updated_at: row.get(12)?,
        })
    })();
    Ok(record)
}

#[rustfmt::skip]
fn normalize_key(raw: Option<&str>) -> Result<Option<String>, BoardError> {
    let Some(key) = raw.map(str::trim).filter(|s| !s.is_empty()) else { return Ok(None); };
    if key.len() > 128 || key.chars().any(char::is_control) {
        return Err(BoardError::Validation("idempotency_key must be 1-128 non-control characters".into()));
    }
    Ok(Some(key.to_owned()))
}

#[rustfmt::skip]
impl Blackboard {
    pub fn get_agent_session_meta(&self, goal_id: &GoalId) -> Result<Option<AgentSessionMeta>, BoardError> {
        let sql = format!("SELECT {COLS} FROM agent_session_meta WHERE goal_id = ?1;");
        match self.conn.query_row(&sql, [goal_id.as_str()], map_row).optional().map_err(StoreError::from)? {
            Some(parsed) => Ok(Some(parsed?)),
            None => Ok(None),
        }
    }
    pub fn find_agent_session_by_idempotency_key(&self, key: &str) -> Result<Option<AgentSessionMeta>, BoardError> {
        let trimmed = key.trim();
        if trimmed.is_empty() { return Ok(None); }
        let sql = format!("SELECT {COLS} FROM agent_session_meta WHERE idempotency_key = ?1;");
        match self.conn.query_row(&sql, [trimmed], map_row).optional().map_err(StoreError::from)? {
            Some(parsed) => Ok(Some(parsed?)),
            None => Ok(None),
        }
    }
    pub fn upsert_agent_session_meta(&mut self, meta: &NewAgentSessionMeta) -> Result<AgentSessionMeta, BoardError> {
        let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(StoreError::from)?;
        let stored = Self::upsert_meta_tx(&tx, meta)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(stored)
    }
    pub(crate) fn upsert_meta_tx(tx: &rusqlite::Transaction<'_>, meta: &NewAgentSessionMeta) -> Result<AgentSessionMeta, BoardError> {
        if meta.confirmed_seq < 0 { return Err(BoardError::Validation("confirmed_seq must be >= 0".into())); }
        if meta.max_turns.is_some_and(|v| v < 1) { return Err(BoardError::Validation("max_turns must be >= 1".into())); }
        if meta.context_threshold_pct.is_some_and(|v| !(10..=100).contains(&v)) {
            return Err(BoardError::Validation("context_threshold_pct must be 10..=100".into()));
        }
        let idem = normalize_key(meta.idempotency_key.as_deref())?;
        require_goal(tx, &meta.goal_id)?;
        if let Some(source) = &meta.source_goal_id { require_goal(tx, source)?; }
        if let Some(key) = idem.as_deref() {
            let other: Option<String> = tx.query_row(
                "SELECT goal_id FROM agent_session_meta WHERE idempotency_key = ?1 AND goal_id != ?2;",
                params![key, meta.goal_id.as_str()], |row| row.get(0),
            ).optional().map_err(StoreError::from)?;
            if other.is_some() { return Err(BoardError::Conflict("idempotency_key already belongs to another goal".into())); }
        }
        let now = now_utc(tx)?;
        tx.execute(
            "INSERT INTO agent_session_meta (goal_id,process_id,source_goal_id,provider_session_id,failure_reason,confirmed_seq,idempotency_key,resumable,max_turns,context_threshold_pct,max_exec_ms,created_at,updated_at) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) \
             ON CONFLICT(goal_id) DO UPDATE SET process_id=excluded.process_id,source_goal_id=excluded.source_goal_id,provider_session_id=excluded.provider_session_id,failure_reason=excluded.failure_reason,confirmed_seq=excluded.confirmed_seq,idempotency_key=excluded.idempotency_key,resumable=excluded.resumable,max_turns=excluded.max_turns,context_threshold_pct=excluded.context_threshold_pct,max_exec_ms=excluded.max_exec_ms,updated_at=excluded.updated_at;",
            params![
                meta.goal_id.as_str(), meta.process_id, meta.source_goal_id.as_ref().map(GoalId::as_str),
                meta.provider_session_id, meta.failure_reason, meta.confirmed_seq, idem,
                i64::from(meta.resumable), meta.max_turns.map(i64::from), meta.context_threshold_pct.map(i64::from),
                meta.max_exec_ms.map(|v| i64::try_from(v).unwrap_or(i64::MAX)), now, now,
            ],
        ).map_err(StoreError::from)?;
        let sql = format!("SELECT {COLS} FROM agent_session_meta WHERE goal_id = ?1;");
        let stored = tx.query_row(&sql, [meta.goal_id.as_str()], map_row).map_err(StoreError::from)??;
        Ok(stored)
    }
}

impl Blackboard {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::Limits;
    use lockbay_core::{IsolationMode, PermissionMode};
    use std::{fs, io};
    use tempfile::tempdir;

    fn fixture() -> Result<(tempfile::TempDir, Blackboard, GoalId), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        fs::create_dir_all(dir.path())?;
        let db = dir.path().join("board.db");
        let mut board = Blackboard::new(&db)?;
        let gid: GoalId = "goal-session001".parse().map_err(io::Error::other)?;
        board.create_goal(&crate::NewGoal {
            goal_id: gid.clone(),
            workspace_id: "ws-0123456789ab".into(),
            title: "t".into(),
            prompt: "p".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: Vec::new(),
            usage_limits: Limits::default(),
        })?;
        Ok((dir, board, gid))
    }

    #[test]
    fn table_is_strict_and_round_trips_metadata() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, mut board, gid) = fixture()?;
        let source: GoalId = "goal-source001".parse().map_err(io::Error::other)?;
        board.create_goal(&crate::NewGoal {
            goal_id: source.clone(),
            workspace_id: "ws-0123456789ab".into(),
            title: "old".into(),
            prompt: "old".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: Vec::new(),
            usage_limits: Limits::default(),
        })?;
        let stored = board.upsert_agent_session_meta(&NewAgentSessionMeta {
            goal_id: gid.clone(),
            process_id: Some("proc-session01".into()),
            source_goal_id: Some(source.clone()),
            provider_session_id: Some("provider-internal".into()),
            failure_reason: Some("transient_process_crash".into()),
            confirmed_seq: 7,
            idempotency_key: Some(" idem-1 ".into()),
            resumable: true,
            max_turns: Some(4),
            context_threshold_pct: Some(80),
            max_exec_ms: Some(5000),
        })?;
        assert_eq!(stored.goal_id, gid);
        assert_eq!(stored.source_goal_id.as_ref(), Some(&source));
        assert_eq!(stored.idempotency_key.as_deref(), Some("idem-1"));
        assert_eq!(stored.confirmed_seq, 7);
        assert!(stored.resumable);
        assert_eq!(stored.max_turns, Some(4));
        assert_eq!(stored.max_exec_ms, Some(5000));
        assert_eq!(board.get_agent_session_meta(&gid)?.as_ref(), Some(&stored));
        assert_eq!(
            board.find_agent_session_by_idempotency_key("idem-1")?,
            Some(stored.clone())
        );
        // STRICT + independent columns: existing goals table rows remain readable.
        let db_path = _dir.path().join("board.db");
        let snapshot = Blackboard::read_snapshot(&db_path)?;
        assert_eq!(
            snapshot.get_goal(&gid)?.map(|g| g.state),
            Some(lockbay_core::GoalState::Active)
        );
        let _ = snapshot;
        Ok(())
    }

    #[test]
    fn idempotency_keys_are_unique_and_updates_keep_created_at()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, mut board, gid) = fixture()?;
        let first = board.upsert_agent_session_meta(&NewAgentSessionMeta {
            goal_id: gid.clone(),
            process_id: None,
            source_goal_id: None,
            provider_session_id: None,
            failure_reason: None,
            confirmed_seq: 0,
            idempotency_key: Some("key-a".into()),
            resumable: false,
            max_turns: None,
            context_threshold_pct: None,
            max_exec_ms: None,
        })?;
        let updated = board.upsert_agent_session_meta(&NewAgentSessionMeta {
            goal_id: gid.clone(),
            process_id: Some("proc-2".into()),
            source_goal_id: None,
            provider_session_id: Some("sess".into()),
            failure_reason: Some("cancelled".into()),
            confirmed_seq: 3,
            idempotency_key: Some("key-a".into()),
            resumable: false,
            max_turns: Some(1),
            context_threshold_pct: Some(10),
            max_exec_ms: None,
        })?;
        assert_eq!(updated.created_at, first.created_at);
        assert_eq!(updated.confirmed_seq, 3);
        let other: GoalId = "goal-other0001".parse().map_err(io::Error::other)?;
        board.create_goal(&crate::NewGoal {
            goal_id: other.clone(),
            workspace_id: "ws-0123456789ab".into(),
            title: "o".into(),
            prompt: "o".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: Vec::new(),
            usage_limits: Limits::default(),
        })?;
        let conflict = board.upsert_agent_session_meta(&NewAgentSessionMeta {
            goal_id: other,
            process_id: None,
            source_goal_id: None,
            provider_session_id: None,
            failure_reason: None,
            confirmed_seq: 0,
            idempotency_key: Some("key-a".into()),
            resumable: false,
            max_turns: None,
            context_threshold_pct: None,
            max_exec_ms: None,
        });
        assert!(matches!(conflict, Err(BoardError::Conflict(_))));
        Ok(())
    }

    #[test]
    fn fail_goal_with_session_meta_is_atomic_and_preserves_damaged_fields()
    -> Result<(), Box<dyn std::error::Error>> {
        let (dir, board, gid) = fixture()?;
        let db = dir.path().join("board.db");
        drop(board);
        let conn = rusqlite::Connection::open(&db)?;
        conn.execute_batch(
            "INSERT INTO agent_session_meta(goal_id,process_id,provider_session_id,\
             confirmed_seq,idempotency_key,resumable,max_turns,max_exec_ms,created_at,updated_at) \
             VALUES('goal-session001','proc-old','original',97,'key-before',0,4294967296,500,'x','y');",
        )?;
        drop(conn);
        let mut board = Blackboard::new(&db)?;
        let goal = board.fail_goal_with_session_meta(&gid, "atomic_failure", true)?;
        assert_eq!(goal.state, lockbay_core::GoalState::Failed);
        let conn = rusqlite::Connection::open(&db)?;
        let row = conn.query_row(
            "SELECT process_id,provider_session_id,confirmed_seq,idempotency_key,resumable,\
             max_turns,max_exec_ms,failure_reason FROM agent_session_meta WHERE goal_id='goal-session001';",
            [],
            |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, Option<i64>>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                ))
            },
        )?;
        assert_eq!(row.0.as_deref(), Some("proc-old"));
        assert_eq!(row.1.as_deref(), Some("original"));
        assert_eq!(row.2, 97);
        assert_eq!(row.3.as_deref(), Some("key-before"));
        assert_eq!(row.4, 1);
        assert_eq!(row.5, Some(4294967296));
        assert_eq!(row.6, Some(500));
        assert_eq!(row.7.as_deref(), Some("atomic_failure"));
        drop(conn);

        let (dir2, board2, gid2) = fixture()?;
        let db2 = dir2.path().join("board.db");
        drop(board2);
        let conn2 = rusqlite::Connection::open(&db2)?;
        conn2.execute_batch(
            "CREATE TRIGGER stop BEFORE INSERT ON agent_session_meta \
             BEGIN SELECT RAISE(ABORT,'meta blocked'); END;",
        )?;
        drop(conn2);
        let mut board2 = Blackboard::new(&db2)?;
        assert!(
            board2
                .fail_goal_with_session_meta(&gid2, "blocked", false)
                .is_err()
        );
        let conn2 = rusqlite::Connection::open(&db2)?;
        let state: String = conn2.query_row(
            "SELECT state FROM goals WHERE goal_id='goal-session001';",
            [],
            |r| r.get(0),
        )?;
        let metas: i64 =
            conn2.query_row("SELECT count(*) FROM agent_session_meta;", [], |r| r.get(0))?;
        assert_eq!(state, "ACTIVE");
        assert_eq!(metas, 0);
        conn2.execute_batch("DROP TRIGGER stop;")?;
        drop(conn2);
        let goal = board2.fail_goal_with_session_meta(&gid2, "unblocked", true)?;
        assert_eq!(goal.state, lockbay_core::GoalState::Failed);
        let metas: i64 = rusqlite::Connection::open(&db2)?.query_row(
            "SELECT count(*) FROM agent_session_meta;",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(metas, 1);
        Ok(())
    }
}
