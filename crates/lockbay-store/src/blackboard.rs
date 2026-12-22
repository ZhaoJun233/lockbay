use crate::{
    StoreError,
    task_record::{BoardError, NewTask, RetryPatch, TaskRecord, TaskStatus, map_row},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{collections::HashSet, path::Path};

const SELECT_COLS: &str = "task_id,title,prompt,design_assets,verify_cmd,depends_on,status,\
assigned_agent_id,worktree_id,worktree_path,base_commit,snapshot_commit,attempt_count,\
summary_result,created_at,updated_at";

const LEGACY_NULL_COLUMNS: &[&str] = &["design_assets", "snapshot_commit"];

const DEPENDENT_CHECK_SQL: &str = "SELECT c.task_id FROM tasks AS c WHERE c.status != 'COMPLETED' \
AND EXISTS (SELECT 1 FROM json_each(c.depends_on) AS dep WHERE dep.value = ?1) LIMIT 1;";

pub struct Blackboard {
    pub(crate) conn: Connection,
    pub(crate) _temp_dir: Option<tempfile::TempDir>,
}

/// 生成只读兼容投影：旧 v0 tasks 缺历史升级列时以 NULL 补位，不迁移数据库。
fn task_select(conn: &Connection) -> Result<Option<String>, BoardError> {
    let Some(cols) = crate::migration::table_columns(conn, "tasks")? else {
        return Ok(None);
    };
    let mut select = Vec::with_capacity(16);
    for name in SELECT_COLS.split(',') {
        if cols.iter().any(|col| col == name) {
            select.push(name.to_owned());
        } else if LEGACY_NULL_COLUMNS.contains(&name) {
            select.push(format!("NULL AS {name}"));
        } else {
            return Err(StoreError::Io(std::io::Error::other(format!(
                "unsupported legacy tasks schema: missing {name}"
            )))
            .into());
        }
    }
    Ok(Some(select.join(",")))
}

impl Blackboard {
    pub fn new(path: &Path) -> Result<Self, BoardError> {
        Ok(Self {
            conn: crate::migration::open(path, true)?,
            _temp_dir: None,
        })
    }

    pub fn list(&self) -> Result<Vec<TaskRecord>, BoardError> {
        let Some(select) = task_select(&self.conn)? else {
            return Ok(Vec::new());
        };
        let sql = format!("SELECT {select} FROM tasks ORDER BY created_at ASC, rowid ASC;");
        let mut stmt = self.conn.prepare(&sql).map_err(StoreError::from)?;
        let rows = stmt
            .query_map([], map_row)
            .map_err(StoreError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)?;
        rows.into_iter()
            .map(|r| r.map_err(BoardError::from))
            .collect()
    }

    pub fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, BoardError> {
        fetch_task(&self.conn, task_id)
    }

    pub fn create(&mut self, task: &NewTask) -> Result<TaskRecord, BoardError> {
        self.create_metered(task, &Default::default())
    }
}

impl Blackboard {
    pub fn create_metered(
        &mut self,
        task: &NewTask,
        limits: &crate::usage::Limits,
    ) -> Result<TaskRecord, BoardError> {
        let mut seen = HashSet::new();
        let deps: Vec<String> = task
            .depends_on
            .iter()
            .filter(|id| seen.insert((*id).clone()))
            .cloned()
            .collect();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        for dep_id in &deps {
            if fetch_task(&tx, dep_id)?.is_none() {
                return Err(BoardError::Validation(format!(
                    "Dependency task not found: {dep_id}"
                )));
            }
        }
        let now: String = tx
            .query_row(
                "SELECT strftime('%Y-%m-%dT%H:%M:%f+00:00','now');",
                [],
                |r| r.get(0),
            )
            .map_err(StoreError::from)?;
        let deps_json = serde_json::to_string(&deps).map_err(StoreError::from)?;
        let assets_json = task
            .design_assets
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(StoreError::from)?;
        tx.execute(
            "INSERT INTO tasks (task_id,title,prompt,verify_cmd,depends_on,status,created_at,updated_at,design_assets) \
             VALUES (?1,?2,?3,?4,?5,'PENDING',?6,?7,?8);",
            params![
                task.task_id,
                task.title,
                task.prompt,
                task.verify_cmd,
                deps_json,
                now,
                now,
                assets_json
            ],
        )
        .map_err(StoreError::from)?;
        limits.insert(&tx, &task.task_id)?;
        let created = require_task(&tx, &task.task_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(created)
    }

    pub fn retry(&mut self, task_id: &str, patch: &RetryPatch) -> Result<TaskRecord, BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let existing = require_task(&tx, task_id)?;
        if existing.status != TaskStatus::Failed {
            return Err(BoardError::Conflict(format!(
                "Only FAILED tasks can be retried (current: {})",
                existing.status.as_str()
            )));
        }
        tx.execute(
            "UPDATE tasks SET status='PENDING',prompt=?1,verify_cmd=?2,assigned_agent_id=NULL,\
             worktree_id=NULL,worktree_path=NULL,base_commit=NULL,snapshot_commit=NULL,\
             summary_result=NULL,updated_at=strftime('%Y-%m-%dT%H:%M:%f+00:00','now') WHERE task_id=?3;",
            params![patch.prompt, patch.verify_cmd, task_id],
        )
        .map_err(StoreError::from)?;
        let updated = require_task(&tx, task_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(updated)
    }

    pub fn delete(&mut self, task_id: &str) -> Result<(), BoardError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let existing = require_task(&tx, task_id)?;
        if existing.status.is_active() {
            return Err(BoardError::Conflict(format!(
                "Cannot delete active task {task_id}"
            )));
        }
        let dependent: Option<String> = tx
            .query_row(DEPENDENT_CHECK_SQL, [task_id], |r| r.get(0))
            .optional()
            .map_err(StoreError::from)?;
        if let Some(child_id) = dependent {
            return Err(BoardError::Conflict(format!(
                "Task {task_id} is required by unfinished task {child_id}"
            )));
        }
        crate::usage::remove(&tx, task_id)?;
        tx.execute("DELETE FROM tasks WHERE task_id=?1;", [task_id])
            .map_err(StoreError::from)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(())
    }
}

fn fetch_task(conn: &Connection, task_id: &str) -> Result<Option<TaskRecord>, BoardError> {
    let Some(select) = task_select(conn)? else {
        return Ok(None);
    };
    let sql = format!("SELECT {select} FROM tasks WHERE task_id = ?1;");
    match conn
        .query_row(&sql, [task_id], map_row)
        .optional()
        .map_err(StoreError::from)?
    {
        Some(parsed) => Ok(Some(parsed?)),
        None => Ok(None),
    }
}

pub(crate) fn require_task(conn: &Connection, task_id: &str) -> Result<TaskRecord, BoardError> {
    fetch_task(conn, task_id)?
        .ok_or_else(|| BoardError::NotFound(format!("Task not found: {task_id}")))
}
