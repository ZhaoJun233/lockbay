//! 控制面事件流：同事务落库、连续前缀批剪枝、分页回放与单读事务一致性快照。

mod commit;
mod compound_asks;
mod compound_builders_asks;
mod compound_builders_common;
mod compound_builders_goals;
mod compound_builders_process;
mod compound_builders_verdict;
mod compound_common;
mod compound_goals;
mod compound_processes;
mod compound_verdicts;
mod model;
mod prune;
mod prune_target;
mod read;
mod snapshot;
mod write;

pub use model::BuiltWorkspaceEvent;
pub use model::{
    DEFAULT_EVENT_BATCH_LIMIT, DEFAULT_EVENT_MAX_AGE_MS, DEFAULT_EVENT_MAX_BYTES,
    DEFAULT_EVENT_MAX_ROWS, EventPrunePolicy, EventPruneReport, MAX_EVENT_BATCH_LIMIT,
    WorkspaceAgentOsSnapshotData, WorkspaceEventPage,
};
pub use snapshot::WorkspaceAgentOsSnapshotMeta;
pub use write::append_event_in_tx;
