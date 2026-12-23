use super::super::{
    phase2_wire::ProcessAskView,
    phase2b_wire::ReviewVerdictView,
    wire::{GoalView, ProcessView},
};
use lockbay_core::{ResyncReason, WorkspaceEventKind};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `type: "event"` 控制面事件帧（序号为十进制字符串，payload 按 kind 精确绑定）。
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkspaceEventFrameView {
    pub workspace_id: String,
    pub epoch: String,
    pub seq: String,
    #[schemars(with = "String")]
    pub kind: WorkspaceEventKind,
    pub payload_version: i64,
    pub created_at_ms: i64,
    pub payload: Value,
}

/// `type: "resync_required"` 控制面帧：客户端必须重建快照而非跳号。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ResyncRequiredFrameView {
    pub workspace_id: String,
    pub epoch: String,
    pub pruned_through: String,
    pub high_seq: String,
    #[schemars(with = "String")]
    pub reason: ResyncReason,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkspaceControlWsFrame {
    Event(WorkspaceEventFrameView),
    ResyncRequired(ResyncRequiredFrameView),
}

/// 单读事务一致性快照（`watermark` 恒等于同一快照点 `head.high_seq`）。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentOsSnapshotView {
    pub workspace_id: String,
    pub epoch: String,
    pub watermark: String,
    pub pruned_through: String,
    pub goals: Vec<GoalView>,
    pub processes: Vec<ProcessView>,
    pub open_asks: Vec<ProcessAskView>,
    pub verdicts: Vec<ReviewVerdictView>,
}

/// 分页回放结果：已组装事件帧页或需快照重同步的显式帧。
#[derive(Clone, Debug, PartialEq)]
pub enum WorkspaceControlPage {
    Events {
        frames: Vec<WorkspaceEventFrameView>,
        has_more: bool,
    },
    ResyncRequired(ResyncRequiredFrameView),
}

/// 分页回放查询：游标 epoch/序号与页大小（0 或超限由服务端夹取）。
#[derive(Clone, Copy, Debug)]
pub struct WorkspaceEventsQuery<'a> {
    pub client_epoch: Option<&'a str>,
    pub after_seq: Option<i64>,
    pub limit: usize,
}
