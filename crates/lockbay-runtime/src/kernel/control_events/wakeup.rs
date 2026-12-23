use super::super::service::KernelInner;
use lockbay_core::WorkspaceEventRecord;
use lockbay_store::Blackboard;
use serde::{Deserialize, Serialize};

/// 轻量唤醒信号：仅作提示（真实数据来自事件流/快照），绝不作为持久化真源。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceEventWakeup {
    pub workspace_id: String,
    pub epoch: String,
    pub high_seq: i64,
}

impl KernelInner {
    /// 在事务提交后读取 head 并广播轻量唤醒；失败仅记录错误（唤醒不是真源）。
    pub(in crate::kernel) fn publish_committed(
        &self,
        board: &Blackboard,
        workspace_id: &str,
        records: &[WorkspaceEventRecord],
    ) {
        if records.is_empty() {
            return;
        }
        match board.ensure_workspace_event_head(workspace_id) {
            Ok(head) => self.broadcast_wakeup(WorkspaceEventWakeup {
                workspace_id: workspace_id.to_owned(),
                epoch: head.epoch,
                high_seq: head.high_seq,
            }),
            Err(err) => {
                tracing::error!(%err, workspace_id, "workspace wakeup head read failed");
            }
        }
    }

    pub(in crate::kernel) fn broadcast_wakeup(&self, wakeup: WorkspaceEventWakeup) {
        let _ = self.wakeups.send(wakeup);
    }
}
