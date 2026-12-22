use serde::{Deserialize, Serialize};

/// 解码器结束原因：流 EOF、进程真实退出、取消或强制终止。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndReason {
    Eof,
    ProcessExited { exit_code: Option<i32> },
    Cancelled,
    Terminated,
}

#[cfg(test)]
mod tests {
    use super::EndReason;
    use crate::test_support::roundtrip;

    #[test]
    fn end_reason_serde_roundtrips_all_variants() {
        for reason in [
            EndReason::Eof,
            EndReason::ProcessExited { exit_code: Some(0) },
            EndReason::ProcessExited { exit_code: Some(2) },
            EndReason::ProcessExited { exit_code: None },
            EndReason::Cancelled,
            EndReason::Terminated,
        ] {
            assert_eq!(roundtrip(&reason).ok(), Some(reason));
        }
    }
}
