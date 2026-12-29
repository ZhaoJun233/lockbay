use super::{
    AgentOsKernel, DEFAULT_WORKTREE_TTL_SECS, WorktreeOwner,
    gc_worktree::repo_workspace,
    worktree_arbiter::{Action, admitted, physical},
};
use crate::{
    artifacts::{ArtifactError, Result},
    tasks::{logs::existing_db_path, map_board_err},
    worktrees::inventory,
};
use chrono::{DateTime, Utc};
use lockbay_core::{ProcessId, ProcessKind};
use lockbay_store::{Blackboard, ProcessRecord};
use schemars::JsonSchema;
use serde::Serialize;
use std::{collections::HashSet, path::Path, time::Duration};

pub(super) fn warn_snapshot(
    stage: &'static str,
    s: lockbay_store::StoreErrorSummary,
) -> &'static str {
    tracing::warn!(
        stage,
        kind = s.kind,
        io_kind = s.io_kind,
        os_error = s.os_error,
        sqlite_code = s.sqlite_code,
        sqlite_extended = s.sqlite_extended,
        "worktree snapshot unavailable"
    );
    s.kind
}

#[derive(Serialize, JsonSchema)]
pub struct WorktreeLedger {
    as_of: String,
    effective_ttl_ms: u64,
    startup_ttl_ms: u64,
    items: Vec<Item>,
}
#[derive(Serialize, JsonSchema)]
struct Item {
    worktree_id: String,
    branch: String,
    ownership: &'static str,
    goal_id: Option<String>,
    process_id: Option<String>,
    revision: Option<u64>,
    state: Option<&'static str>,
    reason: Option<String>,
    status: &'static str,
    expires_at: Option<String>,
    retention_reason: &'static str,
    can_merge: bool,
    can_teardown: bool,
    disabled_reason: &'static str,
}
impl Item {
    fn new(worktree_id: String, branch: String) -> Self {
        Self {
            worktree_id,
            branch,
            ownership: "unknown",
            goal_id: None,
            process_id: None,
            revision: None,
            state: None,
            reason: None,
            status: "unknown",
            expires_at: None,
            retention_reason: "unknown",
            can_merge: false,
            can_teardown: false,
            disabled_reason: "当前工作树不可拆解。",
        }
    }
    fn classify(
        &mut self,
        board: &Blackboard,
        proc: ProcessRecord,
        live: bool,
        ttl: Duration,
    ) -> Result<()> {
        self.ownership = "process";
        self.goal_id = Some(proc.goal_id.to_string());
        self.process_id = Some(proc.process_id.to_string());
        if live || proc.state.is_live() {
            self.status = "live";
            self.retention_reason = "live";
            return Ok(());
        }
        let goal = board
            .get_goal(&proc.goal_id)
            .map_err(map_board_err)?
            .ok_or_else(|| ArtifactError::Missing(proc.goal_id.to_string()))?;
        self.status = proc.state.as_str();
        if goal.state.is_terminal() {
            self.retention_reason = "terminal_goal";
        } else if proc.kind != ProcessKind::Worker {
            self.retention_reason = "non_worker";
        } else {
            let updated = DateTime::parse_from_rfc3339(&proc.updated_at)
                .map_err(|e| ArtifactError::Conflict(e.to_string()))?;
            let delta = chrono::Duration::from_std(ttl)
                .map_err(|e| ArtifactError::Invalid(e.to_string()))?;
            let expiry = updated
                .with_timezone(&Utc)
                .checked_add_signed(delta)
                .ok_or_else(|| ArtifactError::Conflict("expiry overflow".into()))?;
            self.expires_at = Some(expiry.to_rfc3339());
            self.retention_reason = "worker_ttl";
        }
        Ok(())
    }
}
impl AgentOsKernel {
    pub fn worktree_ledger(&self, root: &Path, ttl: Duration) -> Result<WorktreeLedger> {
        let _guard = self.inner.lock_worktree_arbiter()?;
        let mut ids = inventory(root)?;
        let ws = repo_workspace(root)?;
        let reconciled = self
            .inner
            .workspace_leases
            .lock()
            .map_err(|_| ArtifactError::Conflict("workspace lease table poisoned".into()))?
            .get(&ws)
            .is_some_and(|entry| self.inner.reconcile_gate.is_reconciled(&ws, entry.0));
        let trusted = self.inner.trusted_execs.list_workspace_records(&ws)?;
        let execs = self.live_exec_keys()?;
        let live = self.live_process_ids()?;
        let board = if let Some(path) = existing_db_path(root)? {
            Some(Blackboard::read_snapshot(&path).map_err(|err| {
                warn_snapshot("ledger_snapshot", err.safe_summary());
                ArtifactError::Conflict("Worktree snapshot unavailable".into())
            })?)
        } else {
            None
        };
        if let Some(b) = &board {
            for row in b.list_worktree_records(&ws).map_err(map_board_err)? {
                ids.entry(row.worktree_id).or_insert(row.branch);
            }
        }
        let mut checks = Vec::new();
        let mut items = Vec::with_capacity(ids.len());
        for (id, branch) in ids {
            let mut item = Item::new(id, branch);
            if let Some(b) = &board {
                let (owner, row) = b
                    .worktree_owner(&ws, &item.worktree_id)
                    .map_err(map_board_err)?;
                if let Some(row) = row {
                    item.worktree_id = row.worktree_id.clone();
                    item.branch = row.branch.clone();
                    item.revision = Some(row.revision);
                    item.state = Some(row.state.as_str());
                    item.reason = row.reason.clone();
                    item.status = row.state.as_str();
                    item.retention_reason = row.state.as_str();
                    item.goal_id = row.goal_id.clone();
                    item.process_id = row.process_id.clone();
                    item.expires_at = row.expires_at.clone();
                    if owner == WorktreeOwner::KernelManaged {
                        item.ownership = "process";
                        if reconciled
                            && !self.inner.is_shutting_down()
                            && Action::Manual.admits(row.state, true, false)
                            && !live.iter().any(|pid| pid.as_str() == row.worktree_id)
                            && !trusted.iter().any(|rec| rec.process_id == row.worktree_id)
                            && !execs.iter().any(|key| key.process_id == row.worktree_id)
                            && admitted(b, root, &row, Action::Manual)?
                        {
                            checks.push((items.len(), row));
                        }
                    }
                } else if owner == WorktreeOwner::TaskManaged {
                    item.ownership = "task";
                    item.retention_reason = "task";
                    item.disabled_reason = "请在任务工作区管理任务工作树。";
                } else {
                    identify(&mut item, Some(b), &live, ttl)?;
                }
            } else {
                identify(&mut item, None, &live, ttl)?;
            }
            items.push(item);
        }
        drop(board);
        for (index, row) in checks {
            match physical(root, &row) {
                Ok((_, true)) => {
                    items[index].can_teardown = true;
                    items[index].disabled_reason = "";
                }
                Ok((_, false)) => items[index].disabled_reason = "工作树已不存在。",
                Err(error) => {
                    let error_kind = match error {
                        ArtifactError::Io(e) => crate::tasks::logs::io_kind_str(e.kind()),
                        ArtifactError::Invalid(_) => "invalid",
                        ArtifactError::Forbidden(_) => "forbidden",
                        ArtifactError::Missing(_) => "missing",
                        ArtifactError::Conflict(_) => "conflict",
                        ArtifactError::Git(_) => "git",
                        ArtifactError::Cancelled => "cancelled",
                    };
                    tracing::warn!(error_kind, "worktree ownership unverified");
                    items[index].disabled_reason = "无法验证 Git 归属。";
                }
            }
        }
        items.sort_by(|a, b| a.worktree_id.cmp(&b.worktree_id));
        items.dedup_by(|a, b| a.worktree_id == b.worktree_id);
        Ok(WorktreeLedger {
            as_of: Utc::now().to_rfc3339(),
            effective_ttl_ms: u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX),
            startup_ttl_ms: DEFAULT_WORKTREE_TTL_SECS * 1000,
            items,
        })
    }
}
fn identify(
    item: &mut Item,
    board: Option<&Blackboard>,
    live: &HashSet<ProcessId>,
    ttl: Duration,
) -> Result<()> {
    let id = &item.worktree_id;
    let Ok(pid) = id.parse::<ProcessId>() else {
        return Ok(());
    };
    let active = live.contains(&pid);
    if let Some(b) = board
        && let Some(proc) = b.get_process(&pid).map_err(map_board_err)?
    {
        item.classify(b, proc, active, ttl)?;
    } else if active {
        item.ownership = "process";
        item.process_id = Some(pid.to_string());
        item.status = "live";
        item.retention_reason = "live";
    }
    Ok(())
}
