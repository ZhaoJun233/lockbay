use alloc::string::String;

/// 用量纯值校验失败原因。
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidUsageValue {
    #[error("invalid {kind} value: '{value}'")]
    Format { kind: &'static str, value: String },
    #[error("{kind} must not be empty")]
    Empty { kind: &'static str },
    #[error("{kind} must not be negative: {value}")]
    Negative { kind: &'static str, value: i64 },
    #[error("currency must be 3 uppercase ASCII letters: '{0}'")]
    Currency(String),
    #[error("{kind} counts are inconsistent")]
    Inconsistent { kind: &'static str },
}
