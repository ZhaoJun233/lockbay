use super::{redaction::project_payload_json, runner::ExecIdentityKey, service::KernelInner};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_store::{Blackboard, NewTranscriptEvent};
use std::{collections::HashSet, path::Path};

use super::rpc_wire::TranscriptEventView;
use tokio::sync::broadcast;

impl KernelInner {
    pub(super) fn emit(&self, notice: super::rpc_wire::KernelNotice) {
        let callback = self
            .notify
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(cb) = callback {
            cb(notice);
        }
    }

    pub(super) fn transcript_tx(
        &self,
        goal_id: &lockbay_core::GoalId,
    ) -> broadcast::Sender<TranscriptEventView> {
        let mut guard = self.transcripts.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(goal_id.clone())
            .or_insert_with(|| broadcast::channel(512).0)
            .clone()
    }

    /// 复用每个 DB 的常驻连接：既避免逐行开关连接的开销，也防止最后一个连接关闭时 Windows 删除 WAL/SHM 引发瞬时 os error 5。
    pub(super) fn with_board<T>(
        &self,
        db_path: &Path,
        f: impl FnOnce(&mut Blackboard) -> Result<T>,
    ) -> Result<T> {
        let mut board = self.boards.checkout(db_path).map_err(map_board_err)?;
        f(&mut board)
    }

    /// 串行化 SQLite 落盘与广播发布，杜绝多线程并发写库时 `seq` 乱序广播。
    pub(super) fn append_and_publish_transcript(
        &self,
        db_path: &Path,
        ev: &NewTranscriptEvent,
    ) -> Result<TranscriptEventView> {
        let _guard = self.transcript_io.lock().unwrap_or_else(|e| e.into_inner());
        let safe = NewTranscriptEvent {
            goal_id: ev.goal_id.clone(),
            process_id: ev.process_id.clone(),
            kind: ev.kind,
            payload_json: project_payload_json(ev.kind, &ev.payload_json),
        };
        let stored = self.with_board(db_path, |board| {
            board.append_transcript(&safe).map_err(map_board_err)
        })?;
        let view = TranscriptEventView::from(stored);
        let _ = self.transcript_tx(&ev.goal_id).send(view.clone());
        Ok(view)
    }

    pub(super) fn prune_transcript_if_idle(&self, goal_id: &lockbay_core::GoalId) {
        let mut guard = self.transcripts.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .get(goal_id)
            .is_some_and(|tx| tx.receiver_count() == 0)
        {
            guard.remove(goal_id);
        }
    }

    /// 记录某工作区当前生效的租约代次；严禁回退到更旧代次。
    pub(super) fn bind_workspace_lease(
        &self,
        workspace_id: &str,
        lease_gen: u64,
        root: &Path,
    ) -> Result<()> {
        if workspace_id.trim().is_empty() {
            return Err(E::Invalid("workspace lease requires non-empty id".into()));
        }
        let mut leases = self
            .workspace_leases
            .lock()
            .map_err(|_| E::Conflict("workspace lease table poisoned".into()))?;
        if let Some((current, _)) = leases.get(workspace_id)
            && *current > lease_gen
        {
            return Err(E::Conflict(format!(
                "stale workspace lease generation {lease_gen} < {current} for {workspace_id}"
            )));
        }
        leases.insert(workspace_id.to_owned(), (lease_gen, root.to_owned()));
        Ok(())
    }

    pub(super) fn lease_for(&self, workspace_id: &str) -> Result<u64> {
        let leases = self
            .workspace_leases
            .lock()
            .map_err(|_| E::Conflict("workspace lease table poisoned".into()))?;
        leases
            .get(workspace_id)
            .map(|entry| entry.0)
            .ok_or_else(|| {
                E::Conflict(format!(
                    "workspace {workspace_id} has no active reconciled lease"
                ))
            })
    }

    pub(super) fn clear_workspace_lease(&self, workspace_id: &str) {
        if let Ok(mut leases) = self.workspace_leases.lock() {
            leases.remove(workspace_id);
        }
    }

    /// 新 spawn/GC/Teardown 前置门禁：必须等待当前租约的对账完成，未对账/失败显式阻塞。
    pub(super) fn ensure_reconciled(&self, workspace_id: &str) -> Result<()> {
        let lease = self.lease_for(workspace_id)?;
        self.reconcile_gate.wait_until_ready(workspace_id, lease)
    }

    pub(super) fn ensure_reconciled_for_repo(&self, repo_root: &Path) -> Result<()> {
        let workspace = super::gc_worktree::repo_workspace(repo_root)?;
        self.ensure_reconciled(&workspace)
    }

    pub(super) fn live_exec_keys(&self) -> Result<HashSet<ExecIdentityKey>> {
        let keys = self
            .active_exec_keys
            .lock()
            .map_err(|_| E::Conflict("active exec key table poisoned".into()))?;
        Ok(keys.clone())
    }

    pub(super) fn add_live_exec_key(&self, key: ExecIdentityKey) -> Result<()> {
        self.active_exec_keys
            .lock()
            .map_err(|_| E::Conflict("active exec key table poisoned".into()))?
            .insert(key);
        Ok(())
    }

    pub(super) fn remove_live_exec_key(&self, key: &ExecIdentityKey) -> Result<()> {
        self.active_exec_keys
            .lock()
            .map_err(|_| E::Conflict("active exec key table poisoned".into()))?
            .remove(key);
        Ok(())
    }
}

#[cfg(test)]
impl KernelInner {
    pub(super) fn set_workspace_lease(&self, ws: &str, generation: u64) -> Result<()> {
        self.bind_workspace_lease(ws, generation, Path::new("."))
    }
    /// 单测入口：不执行扫盘直接把工作区标记为当前租约已对账。
    pub(super) fn force_reconciled_for_test(&self, workspace_id: &str, lease_gen: u64) {
        let _ = self.set_workspace_lease(workspace_id, lease_gen);
        let _ = self
            .reconcile_gate
            .reconcile_once(workspace_id, lease_gen, || Ok(()));
    }
}
