use crate::kernel::{exec_handle::LiveRoot, service::AgentOsKernel};
use lockbay_core::GoalId;
use std::sync::{Arc, Mutex};

impl AgentOsKernel {
    /// 关闭单个工作区时停止所属活跃 Root 进程树、吊销令牌并回收对应 Transcript 通道。
    pub fn close_workspace(&self, workspace_id: &str) {
        self.invalidate_workspace_reconcile(workspace_id);
        self.inner.policy_approvals.cancel_workspace(workspace_id);
        self.inner
            .children
            .kill_workspace_children(&self.inner.tokens, workspace_id);
        let snapshot: Vec<(GoalId, Arc<Mutex<LiveRoot>>)> = {
            let roots = self.inner.roots.lock().unwrap_or_else(|e| e.into_inner());
            roots
                .iter()
                .map(|(gid, arc)| (gid.clone(), Arc::clone(arc)))
                .collect()
        };
        let mut victims = Vec::new();
        for (gid, arc) in snapshot {
            let matches = arc
                .lock()
                .ok()
                .is_some_and(|live| live.config.workspace_id == workspace_id);
            if !matches {
                continue;
            }
            let removed = {
                let mut roots = self.inner.roots.lock().unwrap_or_else(|e| e.into_inner());
                match roots.get(&gid) {
                    Some(cur) if Arc::ptr_eq(cur, &arc) => roots.remove(&gid),
                    _ => None,
                }
            };
            if let Some(removed_arc) = removed {
                victims.push((gid, removed_arc));
            }
        }
        self.inner.boards.evict(workspace_id);
        let mut tx_guard = self
            .inner
            .transcripts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for (gid, arc) in victims {
            tx_guard.remove(&gid);
            if let Ok(mut live) = arc.lock() {
                self.inner.tokens.revoke_process(&live.process_id);
                live.kill_tree();
                live.config
                    .terminals
                    .mark_process_channel_ended(live.process_id.as_safe_id());
            }
        }
    }
}
