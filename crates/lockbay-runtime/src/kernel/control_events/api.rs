use super::{
    snapshot::{build_snapshot_view, empty_snapshot},
    types::{
        AgentOsSnapshotView, ResyncRequiredFrameView, WorkspaceControlPage,
        WorkspaceEventFrameView, WorkspaceEventsQuery,
    },
    wakeup::WorkspaceEventWakeup,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::service::AgentOsKernel,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{ResyncReason, WorkspaceEventHead, WorkspaceEventRecord};
use lockbay_store::{Blackboard, EventPrunePolicy, EventPruneReport, WorkspaceEventPage};
use serde_json::Value;
use std::path::Path;
use tokio::sync::broadcast;

const DEFAULT_PAGE_LIMIT: usize = 200;
const MAX_PAGE_LIMIT: usize = 500;

fn effective_limit(limit: usize) -> usize {
    if limit == 0 {
        DEFAULT_PAGE_LIMIT
    } else {
        limit.min(MAX_PAGE_LIMIT)
    }
}

fn event_payload(rec: &WorkspaceEventRecord) -> Result<Value> {
    serde_json::from_str::<Value>(&rec.payload_json).map_err(|err| {
        E::Invalid(format!(
            "invalid workspace event payload_json at seq {}: {err}",
            rec.seq
        ))
    })
}

fn event_frame(
    head: &WorkspaceEventHead,
    rec: &WorkspaceEventRecord,
) -> Result<WorkspaceEventFrameView> {
    Ok(WorkspaceEventFrameView {
        workspace_id: rec.workspace_id.clone(),
        epoch: head.epoch.clone(),
        seq: rec.seq_decimal(),
        kind: rec.kind,
        payload_version: rec.payload_version,
        created_at_ms: rec.created_at_ms,
        payload: event_payload(rec)?,
    })
}

fn resync_frame(head: &WorkspaceEventHead, reason: ResyncReason) -> ResyncRequiredFrameView {
    ResyncRequiredFrameView {
        workspace_id: head.workspace_id.clone(),
        epoch: head.epoch.clone(),
        pruned_through: head.pruned_through_decimal(),
        high_seq: head.high_seq_decimal(),
        reason,
    }
}

fn empty_head(workspace_id: &str) -> WorkspaceEventHead {
    WorkspaceEventHead {
        workspace_id: workspace_id.to_owned(),
        epoch: String::new(),
        high_seq: 0,
        pruned_through: 0,
    }
}

/// 缺库时模拟空事件流头部的游标校验顺序（不创建数据库文件）。
fn page_without_db(workspace_id: &str, query: WorkspaceEventsQuery<'_>) -> WorkspaceEventPage {
    let head = empty_head(workspace_id);
    let reason = match (query.client_epoch, query.after_seq) {
        (None, _) | (_, None) => Some(ResyncReason::MissingCursor),
        (Some(epoch), Some(_)) if epoch != head.epoch => Some(ResyncReason::EpochMismatch),
        (Some(_), Some(after)) if after < head.pruned_through => Some(ResyncReason::Pruned),
        (Some(_), Some(after)) if after > head.high_seq => Some(ResyncReason::AheadOfHead),
        _ => None,
    };
    match reason {
        Some(reason) => WorkspaceEventPage::ResyncRequired { head, reason },
        None => WorkspaceEventPage::Events {
            head,
            events: Vec::new(),
            has_more: false,
        },
    }
}

impl AgentOsKernel {
    /// 订阅工作区事件轻量唤醒广播（仅作唤醒提示）。
    pub fn subscribe_workspace_wakeups(&self) -> broadcast::Receiver<WorkspaceEventWakeup> {
        self.inner.wakeups.subscribe()
    }

    /// 单读事务分页回放控制面事件流；异常游标返回显式 `ResyncRequired`。
    pub fn read_workspace_events_page(
        &self,
        repo_root: &Path,
        workspace_id: &str,
        query: WorkspaceEventsQuery<'_>,
    ) -> Result<WorkspaceControlPage> {
        if workspace_id.trim().is_empty() {
            return Err(E::Invalid("workspace_id must be non-empty".into()));
        }
        let db = db_path(repo_root)?;
        let limit = effective_limit(query.limit);
        let page = if db.try_exists()? {
            let board =
                Blackboard::read_snapshot(&db).map_err(|e| E::Io(std::io::Error::other(e)))?;
            board
                .read_workspace_events_page(
                    workspace_id,
                    query.client_epoch,
                    query.after_seq,
                    limit,
                )
                .map_err(map_board_err)?
        } else {
            page_without_db(workspace_id, query)
        };
        match page {
            WorkspaceEventPage::Events {
                head,
                events,
                has_more,
            } => {
                self.inner.metrics.record_replay();
                let frames = events
                    .iter()
                    .map(|rec| event_frame(&head, rec))
                    .collect::<Result<Vec<_>>>()?;
                Ok(WorkspaceControlPage::Events { frames, has_more })
            }
            WorkspaceEventPage::ResyncRequired { head, reason } => {
                self.inner.metrics.record_resync();
                Ok(WorkspaceControlPage::ResyncRequired(resync_frame(
                    &head, reason,
                )))
            }
        }
    }

    /// 单读事务一致性快照：`watermark` 与全部视图来自同一 SQLite MVCC 快照点。
    pub fn read_workspace_agent_os_snapshot(
        &self,
        repo_root: &Path,
        workspace_id: &str,
    ) -> Result<AgentOsSnapshotView> {
        if workspace_id.trim().is_empty() {
            return Err(E::Invalid("workspace_id must be non-empty".into()));
        }
        let db = db_path(repo_root)?;
        if !db.try_exists()? {
            return Ok(empty_snapshot(workspace_id));
        }
        let board = Blackboard::read_snapshot(&db).map_err(|e| E::Io(std::io::Error::other(e)))?;
        let data = board
            .read_workspace_agent_os_snapshot_with_meta(workspace_id)
            .map_err(map_board_err)?;
        Ok(build_snapshot_view(data))
    }

    /// 连续前缀批剪枝事件流并更新监控指标。
    pub fn prune_workspace_events(
        &self,
        repo_root: &Path,
        workspace_id: &str,
        policy: &EventPrunePolicy,
        now_ms: i64,
    ) -> Result<EventPruneReport> {
        if workspace_id.trim().is_empty() {
            return Err(E::Invalid("workspace_id must be non-empty".into()));
        }
        let db = db_path(repo_root)?;
        let report = if db.try_exists()? {
            let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
            board
                .prune_workspace_events(workspace_id, policy, now_ms)
                .map_err(map_board_err)?
        } else {
            EventPruneReport {
                batches: 0,
                pruned_rows: 0,
                pruned_bytes: 0,
                remaining_rows: 0,
                remaining_bytes: 0,
                oldest_created_at_ms: None,
                pruned_through: 0,
                high_seq: 0,
            }
        };
        self.inner
            .metrics
            .record_prune(report.pruned_rows, report.pruned_bytes);
        Ok(report)
    }
}
