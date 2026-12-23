use crate::{BoardError, StoreError};
use serde::{Deserialize, Serialize};
use std::io;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeRecordState {
    Prepared,
    Running,
    SnapshotReady,
    Merging,
    Merged,
    FailedRetained,
    CrashRetained,
    ConflictRetained,
    CancelledRetained,
    GcEligible,
    TearingDown,
    Removed,
    Unresolved,
}

impl WorktreeRecordState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Running => "running",
            Self::SnapshotReady => "snapshot_ready",
            Self::Merging => "merging",
            Self::Merged => "merged",
            Self::FailedRetained => "failed_retained",
            Self::CrashRetained => "crash_retained",
            Self::ConflictRetained => "conflict_retained",
            Self::CancelledRetained => "cancelled_retained",
            Self::GcEligible => "gc_eligible",
            Self::TearingDown => "tearing_down",
            Self::Removed => "removed",
            Self::Unresolved => "unresolved",
        }
    }

    /// 解析数据库/线上的小写状态值；不兼容大小写别名。
    pub fn parse(raw: &str) -> Result<Self, BoardError> {
        Self::from_raw(raw)
            .ok_or_else(|| BoardError::Validation(format!("invalid worktree record state: {raw}")))
    }

    /// 仅四类保留态受不可刷新 TTL 约束。
    pub const fn is_retained(self) -> bool {
        matches!(
            self,
            Self::FailedRetained
                | Self::CrashRetained
                | Self::ConflictRetained
                | Self::CancelledRetained
        )
    }

    fn from_raw(raw: &str) -> Option<Self> {
        match raw {
            "prepared" => Some(Self::Prepared),
            "running" => Some(Self::Running),
            "snapshot_ready" => Some(Self::SnapshotReady),
            "merging" => Some(Self::Merging),
            "merged" => Some(Self::Merged),
            "failed_retained" => Some(Self::FailedRetained),
            "crash_retained" => Some(Self::CrashRetained),
            "conflict_retained" => Some(Self::ConflictRetained),
            "cancelled_retained" => Some(Self::CancelledRetained),
            "gc_eligible" => Some(Self::GcEligible),
            "tearing_down" => Some(Self::TearingDown),
            "removed" => Some(Self::Removed),
            "unresolved" => Some(Self::Unresolved),
            _ => None,
        }
    }

    pub(super) fn parse_col(raw: &str) -> Result<Self, StoreError> {
        Self::from_raw(raw).ok_or_else(|| {
            StoreError::Io(io::Error::other(format!(
                "invalid worktree record state: {raw}"
            )))
        })
    }
}
