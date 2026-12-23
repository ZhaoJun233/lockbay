use crate::artifacts::Result;
use serde::{Deserialize, Serialize};

/// 权威平台进程指纹：仅由 OS 元数据构成，供可信执行记录与进程对账复算。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "os", rename_all = "lowercase")]
pub enum PlatformFingerprint {
    Windows {
        creation_time_ticks: String,
    },
    Linux {
        boot_id: String,
        pid_ns: String,
        start_time_ticks: String,
    },
}

impl PlatformFingerprint {
    /// 返回平台标签，用于跨平台指纹匹配与诊断。
    pub fn os_name(&self) -> &'static str {
        match self {
            Self::Windows { .. } => "windows",
            Self::Linux { .. } => "linux",
        }
    }

    /// 由平台指纹稳定派生 `pid_start_token`，避免记录内两字段漂移。
    pub fn derived_start_token(&self) -> String {
        match self {
            Self::Windows {
                creation_time_ticks,
            } => creation_time_ticks.clone(),
            Self::Linux {
                boot_id,
                pid_ns,
                start_time_ticks,
            } => format!("{boot_id}:{pid_ns}:{start_time_ticks}"),
        }
    }

    pub(crate) fn well_formed(&self) -> bool {
        let digits = |value: &str| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit());
        let token = |value: &str| !value.is_empty() && !value.chars().any(char::is_whitespace);
        match self {
            Self::Windows {
                creation_time_ticks,
            } => digits(creation_time_ticks),
            Self::Linux {
                boot_id,
                pid_ns,
                start_time_ticks,
            } => token(boot_id) && token(pid_ns) && digits(start_time_ticks),
        }
    }
}

/// 单次执行的 OS 身份：PID、稳定起始令牌与权威平台指纹。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OsIdentityToken {
    pub os_pid: u32,
    pub pid_start_token: String,
    pub platform_fingerprint: PlatformFingerprint,
}

impl OsIdentityToken {
    pub fn new(os_pid: u32, platform_fingerprint: PlatformFingerprint) -> Self {
        let pid_start_token = platform_fingerprint.derived_start_token();
        Self {
            os_pid,
            pid_start_token,
            platform_fingerprint,
        }
    }
}

/// 身份核验后终止的结果：拒绝未决时调用方必须保守保留 Worktree。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifyTerminateOutcome {
    AlreadyExited,
    Terminated {
        partial_cleanup: bool,
        detail: Option<String>,
    },
    RefusedUnresolved {
        reason: String,
    },
}

/// 可注入的进程身份采集与核验终止端口。
pub trait ProcessIdentityVerifier: Send + Sync {
    fn capture(&self, pid: u32) -> Result<OsIdentityToken>;
    fn verify_and_terminate(&self, expected: &OsIdentityToken) -> VerifyTerminateOutcome;
}

/// 生产实现：Windows 走 `OwnedHandle` + `GetProcessTimes`，Linux 走 `pidfd` + `/proc`。
#[derive(Clone, Copy, Debug)]
pub struct OsProcessIdentityVerifier {
    #[cfg(target_os = "linux")]
    pidfd_available: bool,
}

impl Default for OsProcessIdentityVerifier {
    fn default() -> Self {
        Self::new()
    }
}

impl OsProcessIdentityVerifier {
    pub fn new() -> Self {
        Self {
            #[cfg(target_os = "linux")]
            pidfd_available: true,
        }
    }

    /// 测试钩子：模拟 `SYS_pidfd_open` 返回 `ENOSYS`，必须拒绝且绝不回退数字信号。
    #[cfg(target_os = "linux")]
    pub fn with_pidfd_unavailable() -> Self {
        Self {
            pidfd_available: false,
        }
    }
}

impl ProcessIdentityVerifier for OsProcessIdentityVerifier {
    fn capture(&self, pid: u32) -> Result<OsIdentityToken> {
        #[cfg(windows)]
        {
            super::os_identity_win::capture_token(pid)
        }
        #[cfg(target_os = "linux")]
        {
            super::os_identity_linux::capture_token(pid)
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = pid;
            Err(crate::artifacts::ArtifactError::Invalid(
                "unsupported platform for process identity capture".into(),
            ))
        }
    }

    fn verify_and_terminate(&self, expected: &OsIdentityToken) -> VerifyTerminateOutcome {
        #[cfg(windows)]
        {
            let _ = self;
            super::os_identity_win::verify_and_terminate(expected)
        }
        #[cfg(target_os = "linux")]
        {
            super::os_identity_linux::verify_and_terminate(expected, self.pidfd_available)
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = expected;
            VerifyTerminateOutcome::RefusedUnresolved {
                reason: "unsupported_platform".into(),
            }
        }
    }
}

/// 解析 `/proc/<pid>/stat` 第 22 字段 `starttime`：严格以最后一个 `')'` 为 comm 边界。
pub fn parse_proc_stat_starttime(stat: &str) -> std::result::Result<String, String> {
    let (_, rest) = stat
        .rsplit_once(')')
        .ok_or_else(|| "proc_stat_missing_comm_close".to_owned())?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let field = fields
        .get(19)
        .ok_or_else(|| "proc_stat_missing_starttime_field".to_owned())?;
    if field.is_empty() || !field.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("proc_stat_invalid_starttime:{field}"));
    }
    Ok((*field).to_owned())
}

#[cfg(test)]
pub(crate) mod mock {
    use super::{
        OsIdentityToken, PlatformFingerprint, ProcessIdentityVerifier, VerifyTerminateOutcome,
    };
    use crate::artifacts::{ArtifactError as E, Result};
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::Mutex,
    };

    pub(crate) fn mock_identity_token(pid: u32) -> Option<OsIdentityToken> {
        #[cfg(windows)]
        {
            Some(OsIdentityToken::new(
                pid,
                PlatformFingerprint::Windows {
                    creation_time_ticks: format!("{pid:020}"),
                },
            ))
        }
        #[cfg(target_os = "linux")]
        {
            Some(OsIdentityToken::new(
                pid,
                PlatformFingerprint::Linux {
                    boot_id: "mockboot".into(),
                    pid_ns: "pid:[0]".into(),
                    start_time_ticks: pid.to_string(),
                },
            ))
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = pid;
            None
        }
    }

    #[derive(Default)]
    struct MockState {
        tokens: BTreeMap<u32, OsIdentityToken>,
        alive: BTreeSet<u32>,
        terminated: Vec<u32>,
        verify_calls: usize,
    }

    /// 内存身份替身：支持 PID 复用、缺失记录与未退出语义注入。
    #[derive(Default)]
    pub(crate) struct MockIdentityVerifier {
        state: Mutex<MockState>,
    }

    impl MockIdentityVerifier {
        pub(crate) fn new() -> Self {
            Self::default()
        }

        pub(crate) fn register(&self, token: OsIdentityToken) {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.alive.insert(token.os_pid);
            state.tokens.insert(token.os_pid, token);
        }

        pub(crate) fn mark_exited(&self, pid: u32) {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.alive.remove(&pid);
        }

        pub(crate) fn terminated_pids(&self) -> Vec<u32> {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.terminated.clone()
        }

        pub(crate) fn verify_calls(&self) -> usize {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.verify_calls
        }
    }

    impl ProcessIdentityVerifier for MockIdentityVerifier {
        fn capture(&self, pid: u32) -> Result<OsIdentityToken> {
            let state = self
                .state
                .lock()
                .map_err(|_| E::Conflict("mock identity lock poisoned".into()))?;
            state
                .tokens
                .get(&pid)
                .cloned()
                .ok_or_else(|| E::Missing(format!("mock pid {pid} not registered")))
        }

        fn verify_and_terminate(&self, expected: &OsIdentityToken) -> VerifyTerminateOutcome {
            let mut state = match self.state.lock() {
                Ok(guard) => guard,
                Err(_) => return refused("mock_lock_poisoned"),
            };
            state.verify_calls += 1;
            let Some(actual) = state.tokens.get(&expected.os_pid).cloned() else {
                return refused("pid_not_found");
            };
            if actual != *expected {
                return refused("fingerprint_mismatch");
            }
            if !state.alive.contains(&expected.os_pid) {
                return VerifyTerminateOutcome::AlreadyExited;
            }
            state.alive.remove(&expected.os_pid);
            state.terminated.push(expected.os_pid);
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: false,
                detail: None,
            }
        }
    }

    fn refused(reason: &str) -> VerifyTerminateOutcome {
        VerifyTerminateOutcome::RefusedUnresolved {
            reason: reason.to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        OsIdentityToken, OsProcessIdentityVerifier, PlatformFingerprint, ProcessIdentityVerifier,
        VerifyTerminateOutcome, mock::MockIdentityVerifier, parse_proc_stat_starttime,
    };

    fn proc_stat_with_comm(comm: &str, state: &str, starttime: &str) -> String {
        let mut fields = vec![state.to_owned()];
        for idx in 0..18 {
            fields.push(format!("{idx}"));
        }
        fields.push(starttime.to_owned());
        fields.push("tail".to_owned());
        format!("4242 ({comm}) {}", fields.join(" "))
    }

    #[test]
    fn proc_stat_parser_uses_last_close_paren_for_hostile_comm() {
        for comm in ["worker", "has space", "weird ) name ) with )) parens", ")"] {
            let stat = proc_stat_with_comm(comm, "S", "987654321012345");
            assert_eq!(
                parse_proc_stat_starttime(&stat).unwrap_or_else(|e| panic!("{e}")),
                "987654321012345"
            );
        }
    }

    #[test]
    fn proc_stat_parser_rejects_malformed_input() {
        assert!(parse_proc_stat_starttime("4242 (no-close S 1").is_err());
        assert!(parse_proc_stat_starttime("4242 (short) S 1 2").is_err());
        let non_digit = proc_stat_with_comm("ok", "S", "12ab");
        assert!(parse_proc_stat_starttime(&non_digit).is_err());
    }

    #[test]
    fn fingerprint_derives_stable_tokens_and_validates_shape() {
        let win = PlatformFingerprint::Windows {
            creation_time_ticks: "133000000000000000".into(),
        };
        assert_eq!(win.os_name(), "windows");
        assert_eq!(win.derived_start_token(), "133000000000000000");
        assert!(win.well_formed());
        let linux = PlatformFingerprint::Linux {
            boot_id: "boot-1".into(),
            pid_ns: "pid:[4026531836]".into(),
            start_time_ticks: "42".into(),
        };
        assert_eq!(linux.os_name(), "linux");
        assert_eq!(linux.derived_start_token(), "boot-1:pid:[4026531836]:42");
        assert!(linux.well_formed());
        let bad = PlatformFingerprint::Windows {
            creation_time_ticks: "12x".into(),
        };
        assert!(!bad.well_formed());
        let token = OsIdentityToken::new(7, win);
        assert_eq!(token.pid_start_token, "133000000000000000");
        let json = serde_json::to_string(&token).unwrap_or_else(|e| panic!("{e}"));
        let back: OsIdentityToken = serde_json::from_str(&json).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(back, token);
        assert!(json.contains("\"os\":\"windows\""));
    }

    #[test]
    fn mock_verifier_refuses_reused_pid_and_missing_tokens_without_terminating() {
        let verifier = MockIdentityVerifier::new();
        let original = OsIdentityToken::new(
            42,
            PlatformFingerprint::Windows {
                creation_time_ticks: "100".into(),
            },
        );
        verifier.register(original.clone());
        let reused = OsIdentityToken::new(
            42,
            PlatformFingerprint::Windows {
                creation_time_ticks: "200".into(),
            },
        );
        assert!(matches!(
            verifier.verify_and_terminate(&reused),
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        assert!(verifier.terminated_pids().is_empty());

        let missing = OsIdentityToken::new(
            99,
            PlatformFingerprint::Windows {
                creation_time_ticks: "300".into(),
            },
        );
        assert!(matches!(
            verifier.verify_and_terminate(&missing),
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        assert!(verifier.terminated_pids().is_empty());
        assert!(verifier.capture(99).is_err());

        assert_eq!(
            verifier.verify_and_terminate(&original),
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: false,
                detail: None
            }
        );
        assert_eq!(verifier.terminated_pids(), vec![42]);
    }

    #[test]
    fn mock_verifier_reports_already_exited() {
        let verifier = MockIdentityVerifier::new();
        let token = OsIdentityToken::new(
            7,
            PlatformFingerprint::Windows {
                creation_time_ticks: "9".into(),
            },
        );
        verifier.register(token.clone());
        verifier.mark_exited(7);
        assert_eq!(
            verifier.verify_and_terminate(&token),
            VerifyTerminateOutcome::AlreadyExited
        );
        assert!(verifier.terminated_pids().is_empty());
    }

    #[test]
    fn unsupported_platform_never_fabricates_identity() {
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let verifier = OsProcessIdentityVerifier::new();
            assert!(verifier.capture(1).is_err());
            let token = OsIdentityToken::new(
                1,
                PlatformFingerprint::Linux {
                    boot_id: "b".into(),
                    pid_ns: "p".into(),
                    start_time_ticks: "1".into(),
                },
            );
            assert!(matches!(
                verifier.verify_and_terminate(&token),
                VerifyTerminateOutcome::RefusedUnresolved { .. }
            ));
        }
        let _ = OsProcessIdentityVerifier::new();
    }
}
