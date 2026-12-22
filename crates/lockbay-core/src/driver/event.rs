use crate::TranscriptKind;
use crate::driver::DriverUsage;
use alloc::string::String;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriverNoticeLevel {
    Info,
    Warning,
}

/// 解码器纯值输出：展示事件仅携带脱敏文本，私有事件仅限编排器内部消费。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriverEvent {
    /// 脱敏后的流式文本增量。
    TextDelta { kind: TranscriptKind, text: String },
    /// 脱敏后的完整安全展示文本，可写入 transcript/WS/日志镜像。
    SafeDisplay { kind: TranscriptKind, text: String },
    /// 协议终帧：完成。
    Completed { summary: Option<String> },
    /// 协议终帧：失败。
    Failed { reason: String },
    /// 私有：provider 会话捕获候选，禁止直通展示通道。
    SessionCaptured { session_id: String },
    /// 私有：已校验的用量结算与原始十进制费用，禁止直通展示通道。
    Usage(DriverUsage),
    /// 可观测提示/警告。
    Notice {
        level: DriverNoticeLevel,
        message: String,
    },
}

impl DriverEvent {
    /// 是否可安全进入展示链路（transcript / WS / 日志镜像）。
    pub const fn is_display_safe(&self) -> bool {
        !self.is_private()
    }

    /// 是否为仅限编排器内部消费的私有事件。
    pub const fn is_private(&self) -> bool {
        matches!(self, Self::SessionCaptured { .. } | Self::Usage(_))
    }
}

#[cfg(test)]
mod tests {
    use super::{DriverEvent, DriverNoticeLevel};
    use crate::TranscriptKind;
    use crate::driver::DriverUsage;
    use crate::test_support::roundtrip;
    use crate::usage::{UsageCharge, UsageReport, UsageSettlement};
    use alloc::string::String;

    fn sample_events() -> alloc::vec::Vec<DriverEvent> {
        alloc::vec![
            DriverEvent::TextDelta {
                kind: TranscriptKind::Text,
                text: String::from("hello"),
            },
            DriverEvent::SafeDisplay {
                kind: TranscriptKind::Status,
                text: String::from("ready"),
            },
            DriverEvent::Completed { summary: None },
            DriverEvent::Completed {
                summary: Some(String::from("done")),
            },
            DriverEvent::Failed {
                reason: String::from("protocol error"),
            },
            DriverEvent::SessionCaptured {
                session_id: String::from("sess-123"),
            },
            DriverEvent::Usage(DriverUsage::from(UsageSettlement {
                request_id: String::from("req-1"),
                tokens: UsageReport::Estimated(15),
                cost: UsageReport::Exact(UsageCharge {
                    currency: String::from("USD"),
                    minor: 0,
                }),
            })),
            DriverEvent::Notice {
                level: DriverNoticeLevel::Warning,
                message: String::from("stderr present"),
            },
        ]
    }

    #[test]
    fn driver_events_separate_private_and_display_safe_variants() {
        for event in sample_events() {
            let expected_private = matches!(
                event,
                DriverEvent::SessionCaptured { .. } | DriverEvent::Usage(_)
            );
            assert_eq!(event.is_private(), expected_private);
            assert_eq!(event.is_display_safe(), !expected_private);
            assert_eq!(roundtrip(&event).ok(), Some(event));
        }
    }
}
