//! Agent OS 控制面事件流：同事务事件落库封装、唤醒广播、分页回放、快照组装、剪枝与指标。

mod api;
mod api_metrics;
mod encode;
mod metrics;
mod ops_asks;
mod ops_goals;
mod ops_process;
mod ops_verdicts;
mod reap_flow;
mod snapshot;
mod tests;
mod types;
mod wakeup;

pub use metrics::EventStreamMetricsSnapshot;
pub use types::{
    AgentOsSnapshotView, ResyncRequiredFrameView, WorkspaceControlPage, WorkspaceControlWsFrame,
    WorkspaceEventFrameView, WorkspaceEventsQuery,
};
pub use wakeup::WorkspaceEventWakeup;

pub(in crate::kernel) use ops_asks::{cancel_open_asks, create_ask, escalate_ask, reply_ask};
pub(in crate::kernel) use ops_goals::{
    cancel_goal_with_session_meta, create_goal, fail_goal_rollback, fail_goal_with_session_meta,
    record_goal_handoff, update_goal_permission_config,
};
pub(in crate::kernel) use ops_process::{create_process, reap_process_state, update_process_state};
pub(in crate::kernel) use ops_verdicts::record_verdict;
pub(in crate::kernel) use reap_flow::reap_process;

pub use lockbay_store::{EventPrunePolicy, EventPruneReport};

pub(crate) use metrics::EventStreamMetrics;
