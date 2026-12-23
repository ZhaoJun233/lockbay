use super::{
    model::WorkspaceAgentOsSnapshotData,
    read::with_read_conn_tx,
    write::{fetch_head, is_query_only, synthetic_empty_head},
};
use crate::{
    Blackboard, BoardError, GoalRecord, ProcessAskRecord, ProcessRecord, ProcessVerdictRecord,
    StoreError,
    agent_sessions::{AgentSessionMeta, COLS as META_COLS, map_row as map_meta_row},
    goals::{GOAL_COLS, map_goal_row},
    processes::{ASK_COLS, PROC_COLS, VERDICT_COLS, map_ask_row, map_process_row, map_verdict_row},
};

/// 单读事务一致性快照 + 同事务读取的会话元数据（供构建 GoalView 衍生字段）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceAgentOsSnapshotMeta {
    pub data: WorkspaceAgentOsSnapshotData,
    pub metas: Vec<AgentSessionMeta>,
}
use rusqlite::Connection;

fn collect_rows<T, E>(
    conn: &Connection,
    sql: &str,
    workspace_id: &str,
    map: fn(&rusqlite::Row<'_>) -> rusqlite::Result<Result<T, E>>,
) -> Result<Vec<T>, BoardError>
where
    E: Into<BoardError>,
{
    let mut stmt = conn.prepare(sql).map_err(StoreError::from)?;
    let rows = stmt
        .query_map([workspace_id], map)
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    rows.into_iter()
        .map(|row| row.map_err(Into::into))
        .collect()
}

fn read_snapshot_in(
    conn: &Connection,
    workspace_id: &str,
) -> Result<(WorkspaceAgentOsSnapshotData, Vec<AgentSessionMeta>), BoardError> {
    let head =
        fetch_head(conn, workspace_id)?.unwrap_or_else(|| synthetic_empty_head(workspace_id, ""));
    let goals_sql = format!(
        "SELECT {GOAL_COLS} FROM goals WHERE workspace_id = ?1 ORDER BY created_at ASC, rowid ASC;"
    );
    let processes_sql = format!(
        "SELECT {PROC_COLS} FROM processes \
         WHERE goal_id IN (SELECT goal_id FROM goals WHERE workspace_id = ?1) \
         ORDER BY created_at ASC, rowid ASC;"
    );
    let asks_sql = format!(
        "SELECT {ASK_COLS} FROM process_asks \
         WHERE goal_id IN (SELECT goal_id FROM goals WHERE workspace_id = ?1) \
         AND status = 'OPEN' ORDER BY created_at ASC, rowid ASC;"
    );
    let verdicts_sql = format!(
        "SELECT {VERDICT_COLS} FROM process_verdicts \
         WHERE goal_id IN (SELECT goal_id FROM goals WHERE workspace_id = ?1) \
         ORDER BY created_at ASC, rowid ASC;"
    );
    let metas_sql = format!(
        "SELECT {META_COLS} FROM agent_session_meta \
         WHERE goal_id IN (SELECT goal_id FROM goals WHERE workspace_id = ?1) \
         ORDER BY created_at ASC, rowid ASC;"
    );
    let goals: Vec<GoalRecord> = collect_rows(conn, &goals_sql, workspace_id, map_goal_row)?;
    let processes: Vec<ProcessRecord> =
        collect_rows(conn, &processes_sql, workspace_id, map_process_row)?;
    let open_asks: Vec<ProcessAskRecord> =
        collect_rows(conn, &asks_sql, workspace_id, map_ask_row)?;
    let verdicts: Vec<ProcessVerdictRecord> =
        collect_rows(conn, &verdicts_sql, workspace_id, map_verdict_row)?;
    let metas: Vec<AgentSessionMeta> = collect_rows(conn, &metas_sql, workspace_id, map_meta_row)?;
    let data = WorkspaceAgentOsSnapshotData {
        workspace_id: workspace_id.to_owned(),
        head,
        goals,
        processes,
        open_asks,
        verdicts,
    };
    Ok((data, metas))
}

impl Blackboard {
    /// 单读事务一致性快照：`head` 与全部记录来自同一 SQLite MVCC 快照点。
    pub fn read_workspace_agent_os_snapshot(
        &self,
        workspace_id: &str,
    ) -> Result<WorkspaceAgentOsSnapshotData, BoardError> {
        self.read_workspace_agent_os_snapshot_with_meta(workspace_id)
            .map(|snapshot| snapshot.data)
    }

    /// 单读事务一致性快照 + 会话元数据：同一事务内读出 `head`、记录与元数据。
    pub fn read_workspace_agent_os_snapshot_with_meta(
        &self,
        workspace_id: &str,
    ) -> Result<WorkspaceAgentOsSnapshotMeta, BoardError> {
        if workspace_id.trim().is_empty() {
            return Err(BoardError::Validation(
                "workspace_id must be non-empty".into(),
            ));
        }
        if fetch_head(&self.conn, workspace_id)?.is_none() && !is_query_only(&self.conn)? {
            self.ensure_workspace_event_head(workspace_id)?;
        }
        let (data, metas) =
            with_read_conn_tx(&self.conn, |conn| read_snapshot_in(conn, workspace_id))?;
        Ok(WorkspaceAgentOsSnapshotMeta { data, metas })
    }
}
