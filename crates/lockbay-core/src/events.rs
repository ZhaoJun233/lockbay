use alloc::string::{String, ToString};
use core::{fmt, str::FromStr};
use serde::{Deserialize, Serialize};

use crate::InvalidAgentOsValue;

/// 单帧 `payload_json` 字节上限硬限制：256 KiB，超限必须由存储层显式拒绝。
pub const MAX_WORKSPACE_EVENT_PAYLOAD_BYTES: usize = 256 * 1024;

/// Agent OS 控制面 5 类不可变事件（纯值定义，不依赖 runtime）。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceEventKind {
    GoalUpdated,
    ProcessUpdated,
    ProcessReaped,
    ProcessAskRequired,
    ReviewCompleted,
}

impl WorkspaceEventKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::GoalUpdated => "goal_updated",
            Self::ProcessUpdated => "process_updated",
            Self::ProcessReaped => "process_reaped",
            Self::ProcessAskRequired => "process_ask_required",
            Self::ReviewCompleted => "review_completed",
        }
    }
}

impl fmt::Display for WorkspaceEventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WorkspaceEventKind {
    type Err = InvalidAgentOsValue;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "goal_updated" => Ok(Self::GoalUpdated),
            "process_updated" => Ok(Self::ProcessUpdated),
            "process_reaped" => Ok(Self::ProcessReaped),
            "process_ask_required" => Ok(Self::ProcessAskRequired),
            "review_completed" => Ok(Self::ReviewCompleted),
            _ => Err(InvalidAgentOsValue::new("workspace_event_kind", raw)),
        }
    }
}

/// 客户端需要重建快照而非续传游标的显式原因。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResyncReason {
    MissingCursor,
    EpochMismatch,
    Pruned,
    AheadOfHead,
    GapDetected,
    Lagged,
}

impl ResyncReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MissingCursor => "missing_cursor",
            Self::EpochMismatch => "epoch_mismatch",
            Self::Pruned => "pruned",
            Self::AheadOfHead => "ahead_of_head",
            Self::GapDetected => "gap_detected",
            Self::Lagged => "lagged",
        }
    }
}

impl fmt::Display for ResyncReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceEventHead {
    pub workspace_id: String,
    pub epoch: String,
    pub high_seq: i64,
    pub pruned_through: i64,
}

impl WorkspaceEventHead {
    /// 线格式十进制字符串，避免 JSON 数值精度截断。
    pub fn high_seq_decimal(&self) -> String {
        self.high_seq.to_string()
    }

    pub fn pruned_through_decimal(&self) -> String {
        self.pruned_through.to_string()
    }

    pub fn watermark_decimal(&self) -> String {
        self.high_seq.to_string()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceEventRecord {
    pub workspace_id: String,
    pub seq: i64,
    pub kind: WorkspaceEventKind,
    pub payload_version: i64,
    pub payload_json: String,
    pub created_at_ms: i64,
}

impl WorkspaceEventRecord {
    pub fn seq_decimal(&self) -> String {
        self.seq.to_string()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewWorkspaceEvent {
    pub workspace_id: String,
    pub kind: WorkspaceEventKind,
    pub payload_version: i64,
    pub payload_json: String,
    pub created_at_ms: i64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::roundtrip;
    use alloc::vec;
    use alloc::vec::Vec;

    #[test]
    fn event_kinds_roundtrip_and_parse_strictly() {
        let all = [
            WorkspaceEventKind::GoalUpdated,
            WorkspaceEventKind::ProcessUpdated,
            WorkspaceEventKind::ProcessReaped,
            WorkspaceEventKind::ProcessAskRequired,
            WorkspaceEventKind::ReviewCompleted,
        ];
        for kind in all {
            assert_eq!(kind.as_str().parse::<WorkspaceEventKind>(), Ok(kind));
            assert_eq!(roundtrip(&kind).ok(), Some(kind));
        }
        assert!("unknown".parse::<WorkspaceEventKind>().is_err());
        assert!("GoalUpdated".parse::<WorkspaceEventKind>().is_err());
    }

    #[test]
    fn resync_reasons_roundtrip_and_expose_wire_strings() {
        let all = [
            (ResyncReason::MissingCursor, "missing_cursor"),
            (ResyncReason::EpochMismatch, "epoch_mismatch"),
            (ResyncReason::Pruned, "pruned"),
            (ResyncReason::AheadOfHead, "ahead_of_head"),
            (ResyncReason::GapDetected, "gap_detected"),
            (ResyncReason::Lagged, "lagged"),
        ];
        for (reason, wire) in all {
            assert_eq!(reason.as_str(), wire);
            assert_eq!(roundtrip(&reason).ok(), Some(reason));
        }
    }

    #[test]
    fn records_and_heads_roundtrip_at_integer_boundaries() {
        let head = WorkspaceEventHead {
            workspace_id: "ws-1".into(),
            epoch: "0f8fad5b-d9cb-469f-a165-70867728950e".into(),
            high_seq: i64::MAX,
            pruned_through: 0,
        };
        assert_eq!(roundtrip(&head).ok(), Some(head.clone()));
        assert_eq!(head.high_seq_decimal(), i64::MAX.to_string());
        assert_eq!(head.pruned_through_decimal(), "0");
        assert_eq!(head.watermark_decimal(), i64::MAX.to_string());

        let record = WorkspaceEventRecord {
            workspace_id: "ws-1".into(),
            seq: i64::MAX,
            kind: WorkspaceEventKind::ReviewCompleted,
            payload_version: 1,
            payload_json: "{\"verdict\":\"PASS\"}".into(),
            created_at_ms: 0,
        };
        assert_eq!(roundtrip(&record).ok(), Some(record.clone()));
        assert_eq!(record.seq_decimal(), i64::MAX.to_string());

        let new = NewWorkspaceEvent {
            workspace_id: "ws-1".into(),
            kind: WorkspaceEventKind::GoalUpdated,
            payload_version: 1,
            payload_json: "{\"state\":\"ACTIVE\"}".into(),
            created_at_ms: 1_700_000_000_000,
        };
        assert_eq!(roundtrip(&new).ok(), Some(new));
    }

    #[test]
    fn payload_cap_is_exactly_256_kib_and_types_stay_plain_values() {
        assert_eq!(MAX_WORKSPACE_EVENT_PAYLOAD_BYTES, 262_144);
        let kinds: Vec<WorkspaceEventKind> = vec![
            WorkspaceEventKind::GoalUpdated,
            WorkspaceEventKind::ProcessUpdated,
            WorkspaceEventKind::ProcessReaped,
            WorkspaceEventKind::ProcessAskRequired,
            WorkspaceEventKind::ReviewCompleted,
        ];
        assert_eq!(kinds.len(), 5);
    }
}
