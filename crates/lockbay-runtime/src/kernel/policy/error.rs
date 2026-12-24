/// 策略引擎显式错误：身份/状态冲突与动作拒绝由调用方映射为对应 HTTP 状态码。
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PolicyError {
    #[error("Daemon is shutting down")]
    ShuttingDown,
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Forbidden(String),
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Internal(String),
}
