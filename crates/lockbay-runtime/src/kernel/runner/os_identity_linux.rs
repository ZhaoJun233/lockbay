use super::{
    OsIdentityToken, PlatformFingerprint, VerifyTerminateOutcome, parse_proc_stat_starttime,
};
use crate::artifacts::{ArtifactError as E, Result};
use std::{
    fs,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    path::Path,
    time::{Duration, Instant},
};

const BOOT_ID_PATH: &str = "/proc/sys/kernel/random/boot_id";
const SELF_PID_NS_PATH: &str = "/proc/self/ns/pid";
const PARTIAL_CLEANUP_DETAIL: &str = "pidfd_single_process_only_no_cgroup_v2";

pub(super) fn capture_token(pid: u32) -> Result<OsIdentityToken> {
    if pid == 0 {
        return Err(E::Invalid("invalid os pid 0".into()));
    }
    let boot_id = read_boot_id().map_err(E::Invalid)?;
    let pid_ns = read_pid_ns(SELF_PID_NS_PATH).map_err(E::Invalid)?;
    let stat = read_stat(pid)?;
    let start_time_ticks = parse_proc_stat_starttime(&stat).map_err(E::Invalid)?;
    Ok(OsIdentityToken::new(
        pid,
        PlatformFingerprint::Linux {
            boot_id,
            pid_ns,
            start_time_ticks,
        },
    ))
}

pub(super) fn verify_and_terminate(
    expected: &OsIdentityToken,
    pidfd_available: bool,
) -> VerifyTerminateOutcome {
    let PlatformFingerprint::Linux {
        boot_id,
        pid_ns,
        start_time_ticks,
    } = &expected.platform_fingerprint
    else {
        return refused("fingerprint_os_mismatch");
    };
    if !expected.platform_fingerprint.well_formed()
        || expected.pid_start_token != expected.platform_fingerprint.derived_start_token()
    {
        return refused("token_fingerprint_mismatch");
    }
    if expected.os_pid == 0 {
        return refused("invalid_os_pid");
    }
    match read_boot_id() {
        Ok(current) if current == *boot_id => {}
        Ok(_) => return refused("boot_id_mismatch_cross_reboot"),
        Err(err) => return refused(&format!("boot_id_read_failed:{err}")),
    }
    match read_pid_ns(SELF_PID_NS_PATH) {
        Ok(current) if current == *pid_ns => {}
        Ok(_) => return refused("pid_namespace_mismatch"),
        Err(err) => return refused(&format!("pid_namespace_read_failed:{err}")),
    }
    if !pidfd_available {
        return refused("pidfd_open_unavailable:ENOSYS");
    }
    let pidfd = match open_pidfd(expected.os_pid) {
        Ok(Some(pidfd)) => pidfd,
        Ok(None) => return VerifyTerminateOutcome::AlreadyExited,
        Err(reason) => return refused(&reason),
    };
    let stat = match read_stat(expected.os_pid) {
        Ok(stat) => stat,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return VerifyTerminateOutcome::AlreadyExited;
        }
        Err(err) => return refused(&format!("proc_stat_read_failed:{err}")),
    };
    let (state, observed_start) = match parse_stat_state(&stat) {
        Ok(parsed) => parsed,
        Err(reason) => return refused(&reason),
    };
    if matches!(state, 'Z' | 'X' | 'x') {
        return VerifyTerminateOutcome::AlreadyExited;
    }
    if observed_start != *start_time_ticks {
        return refused("pid_reused_starttime_mismatch");
    }
    let target_ns_path = format!("/proc/{}/ns/pid", expected.os_pid);
    match read_pid_ns(&target_ns_path) {
        Ok(current) if current == *pid_ns => {}
        Ok(_) => return refused("target_pid_namespace_mismatch"),
        Err(err) => return refused(&format!("target_pid_namespace_read_failed:{err}")),
    }
    let sent = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            libc::SIGKILL,
            std::ptr::null::<libc::siginfo_t>(),
            0u32,
        )
    };
    if sent < 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return VerifyTerminateOutcome::AlreadyExited;
        }
        return refused(&format!("pidfd_send_signal_failed:{err}"));
    }
    match wait_pidfd_exit(pidfd.as_raw_fd()) {
        Ok(true) => VerifyTerminateOutcome::Terminated {
            partial_cleanup: true,
            detail: Some(PARTIAL_CLEANUP_DETAIL.into()),
        },
        Ok(false) => refused("pidfd_wait_timeout"),
        Err(reason) => refused(&reason),
    }
}

fn open_pidfd(pid: u32) -> std::result::Result<Option<OwnedFd>, String> {
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0u32) };
    if raw < 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Ok(None);
        }
        return Err(format!("pidfd_open_failed:{err}"));
    }
    let fd = i32::try_from(raw).map_err(|_| format!("pidfd_open_bad_fd:{raw}"))?;
    Ok(Some(unsafe { OwnedFd::from_raw_fd(fd) }))
}

fn wait_pidfd_exit(fd: RawFd) -> std::result::Result<bool, String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(false);
        }
        let timeout = i32::try_from(remaining.as_millis().min(250)).unwrap_or(250);
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut pfd, 1, timeout) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(format!("pidfd_poll_failed:{err}"));
        }
        if rc > 0 && pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0 {
            return Ok(true);
        }
    }
}

fn read_boot_id() -> std::result::Result<String, String> {
    let raw = fs::read_to_string(BOOT_ID_PATH).map_err(|err| format!("{BOOT_ID_PATH}: {err}"))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("empty_boot_id".into());
    }
    Ok(trimmed.to_owned())
}

fn read_pid_ns(path: &str) -> std::result::Result<String, String> {
    let target = fs::read_link(Path::new(path)).map_err(|err| format!("{path}: {err}"))?;
    target
        .into_os_string()
        .into_string()
        .map_err(|_| format!("{path}: non_utf8_namespace"))
}

fn read_stat(pid: u32) -> std::io::Result<String> {
    fs::read_to_string(format!("/proc/{pid}/stat"))
}

fn parse_stat_state(stat: &str) -> std::result::Result<(char, String), String> {
    let start_time_ticks = parse_proc_stat_starttime(stat)?;
    let (_, rest) = stat
        .rsplit_once(')')
        .ok_or_else(|| "proc_stat_missing_comm_close".to_owned())?;
    let state = rest
        .split_whitespace()
        .next()
        .and_then(|field| field.chars().next())
        .ok_or_else(|| "proc_stat_missing_state".to_owned())?;
    Ok((state, start_time_ticks))
}

fn refused(reason: &str) -> VerifyTerminateOutcome {
    VerifyTerminateOutcome::RefusedUnresolved {
        reason: reason.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::runner::os_identity::{OsProcessIdentityVerifier, ProcessIdentityVerifier};
    use std::{
        process::{Child, Command, Stdio},
        thread,
    };

    fn spawn_sleeper() -> Child {
        Command::new("sleep")
            .arg("30")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn sleep failed: {e}"))
    }

    fn cleanup(mut child: Child) {
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn capture_and_terminate_live_child_reports_partial_cleanup() {
        let mut child = spawn_sleeper();
        let verifier = OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let PlatformFingerprint::Linux {
            boot_id,
            pid_ns,
            start_time_ticks,
        } = &token.platform_fingerprint
        else {
            panic!("expected linux fingerprint");
        };
        assert!(!boot_id.is_empty());
        assert!(pid_ns.starts_with("pid:["));
        assert!(start_time_ticks.bytes().all(|b| b.is_ascii_digit()));
        assert_eq!(
            token.pid_start_token,
            format!("{boot_id}:{pid_ns}:{start_time_ticks}")
        );
        let outcome = verifier.verify_and_terminate(&token);
        let status = child.wait().unwrap_or_else(|e| panic!("wait failed: {e}"));
        assert!(!status.success(), "terminated child must not exit cleanly");
        assert_eq!(
            outcome,
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: true,
                detail: Some(PARTIAL_CLEANUP_DETAIL.into())
            }
        );
    }

    #[test]
    fn reaped_process_reports_already_exited() {
        let mut child = spawn_sleeper();
        let verifier = OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let _ = child.kill();
        let _ = child.wait();
        assert_eq!(
            verifier.verify_and_terminate(&token),
            VerifyTerminateOutcome::AlreadyExited
        );
    }

    #[test]
    fn zombie_process_reports_already_exited_without_signal_fallback() {
        let mut child = Command::new("sh")
            .args(["-c", "exit 0"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn sh failed: {e}"));
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut zombie = false;
        while Instant::now() < deadline {
            if let Ok(stat) = read_stat(child.id())
                && let Ok((state, _)) = parse_stat_state(&stat)
                && state == 'Z'
            {
                zombie = true;
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert!(zombie, "short-lived child did not reach zombie state");
        let verifier = OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture zombie failed: {e}"));
        let outcome = verifier.verify_and_terminate(&token);
        let _ = child.wait();
        assert_eq!(outcome, VerifyTerminateOutcome::AlreadyExited);
    }

    #[test]
    fn pidfd_enosys_hook_refuses_and_never_kills_by_number() {
        let mut child = spawn_sleeper();
        let verifier = OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let unavailable = OsProcessIdentityVerifier::with_pidfd_unavailable();
        let outcome = unavailable.verify_and_terminate(&token);
        let alive = matches!(child.try_wait(), Ok(None));
        cleanup(child);
        assert!(alive, "ENOSYS branch must not fall back to kill");
        match outcome {
            VerifyTerminateOutcome::RefusedUnresolved { reason } => {
                assert!(reason.contains("ENOSYS"), "unexpected reason: {reason}");
            }
            other => panic!("expected RefusedUnresolved, got {other:?}"),
        }
    }

    #[test]
    fn pid_reuse_substitute_is_refused_without_signal() {
        let first = spawn_sleeper();
        let verifier = OsProcessIdentityVerifier::new();
        let token_a = verifier
            .capture(first.id())
            .unwrap_or_else(|e| panic!("capture A failed: {e}"));
        // 错开一个 clock tick，避免两个 `sleep` 共享同一 `starttime` 而误判为同一身份。
        thread::sleep(Duration::from_millis(30));
        let mut second = spawn_sleeper();
        let token_b = verifier
            .capture(second.id())
            .unwrap_or_else(|e| panic!("capture B failed: {e}"));
        let forged = OsIdentityToken {
            os_pid: token_b.os_pid,
            pid_start_token: token_a.pid_start_token.clone(),
            platform_fingerprint: token_a.platform_fingerprint.clone(),
        };
        let outcome = verifier.verify_and_terminate(&forged);
        let alive = matches!(second.try_wait(), Ok(None));
        cleanup(first);
        cleanup(second);
        assert!(alive, "reused-pid substitute must not be signalled");
        match outcome {
            VerifyTerminateOutcome::RefusedUnresolved { reason } => {
                assert!(reason.contains("starttime"), "unexpected reason: {reason}");
            }
            other => panic!("expected RefusedUnresolved, got {other:?}"),
        }
    }

    #[test]
    fn boot_id_and_namespace_mismatch_are_refused() {
        let mut child = spawn_sleeper();
        let verifier = OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let PlatformFingerprint::Linux {
            boot_id,
            pid_ns,
            start_time_ticks,
        } = token.platform_fingerprint.clone()
        else {
            panic!("expected linux fingerprint");
        };
        let rebooted = OsIdentityToken::new(
            token.os_pid,
            PlatformFingerprint::Linux {
                boot_id: format!("{boot_id}-other-boot"),
                pid_ns: pid_ns.clone(),
                start_time_ticks: start_time_ticks.clone(),
            },
        );
        let other_ns = OsIdentityToken::new(
            token.os_pid,
            PlatformFingerprint::Linux {
                boot_id: boot_id.clone(),
                pid_ns: "pid:[1]".into(),
                start_time_ticks: start_time_ticks.clone(),
            },
        );
        let mut tampered = token.clone();
        tampered.pid_start_token = "forged".into();
        assert!(matches!(
            verifier.verify_and_terminate(&rebooted),
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        assert!(matches!(
            verifier.verify_and_terminate(&other_ns),
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        assert!(matches!(
            verifier.verify_and_terminate(&tampered),
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        let alive = matches!(child.try_wait(), Ok(None));
        cleanup(child);
        assert!(alive, "mismatched fingerprints must not signal child");
    }
}
