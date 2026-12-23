use crate::{GoalRecord, ProcessAskRecord, ProcessRecord, ProcessVerdictRecord};
use lockbay_core::{ResyncReason, WorkspaceEventHead, WorkspaceEventKind, WorkspaceEventRecord};

pub const DEFAULT_EVENT_MAX_AGE_MS: i64 = 7 * 86_400_000;
pub const DEFAULT_EVENT_MAX_ROWS: usize = 50_000;
pub const DEFAULT_EVENT_MAX_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_EVENT_BATCH_LIMIT: usize = 500;
pub const MAX_EVENT_BATCH_LIMIT: usize = 500;

/// 事件流保留与连续前缀批剪枝策略。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventPrunePolicy {
    pub max_age_ms: i64,
    pub max_rows: usize,
    pub max_bytes: usize,
    pub batch_limit: usize,
}

impl Default for EventPrunePolicy {
    fn default() -> Self {
        Self {
            max_age_ms: DEFAULT_EVENT_MAX_AGE_MS,
            max_rows: DEFAULT_EVENT_MAX_ROWS,
            max_bytes: DEFAULT_EVENT_MAX_BYTES,
            batch_limit: DEFAULT_EVENT_BATCH_LIMIT,
        }
    }
}

impl EventPrunePolicy {
    /// `batch_limit` 硬夹取到 `1..=500`，单批删除绝不超过 500 行。
    pub fn clamped_batch_limit(&self) -> usize {
        self.batch_limit.clamp(1, MAX_EVENT_BATCH_LIMIT)
    }
}

/// 一次剪枝运行结束后的可观测统计。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventPruneReport {
    pub batches: usize,
    pub pruned_rows: usize,
    pub pruned_bytes: usize,
    pub remaining_rows: usize,
    pub remaining_bytes: usize,
    pub oldest_created_at_ms: Option<i64>,
    pub pruned_through: i64,
    pub high_seq: i64,
}

/// 分页回放结果：正常事件页或要求客户端重建快照的显式原因。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkspaceEventPage {
    Events {
        head: WorkspaceEventHead,
        events: Vec<WorkspaceEventRecord>,
        has_more: bool,
    },
    ResyncRequired {
        head: WorkspaceEventHead,
        reason: ResyncReason,
    },
}

/// 单读事务一致性快照：所有记录与 `head` 处于同一 SQLite MVCC 快照点。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceAgentOsSnapshotData {
    pub workspace_id: String,
    pub head: WorkspaceEventHead,
    pub goals: Vec<GoalRecord>,
    pub processes: Vec<ProcessRecord>,
    pub open_asks: Vec<ProcessAskRecord>,
    pub verdicts: Vec<ProcessVerdictRecord>,
}

impl WorkspaceAgentOsSnapshotData {
    pub fn watermark(&self) -> i64 {
        self.head.high_seq
    }

    /// 线格式十进制字符串，避免 JSON 数值精度截断。
    pub fn watermark_decimal(&self) -> String {
        self.head.high_seq.to_string()
    }
}

/// 由调用方在同一事务内构造的事件载荷规格；workspace 与时间戳由存储层统一填充。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuiltWorkspaceEvent {
    pub kind: WorkspaceEventKind,
    pub payload_json: String,
}
