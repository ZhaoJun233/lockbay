use super::{OsIdentityToken, PlatformFingerprint, VerifyTerminateOutcome};
use crate::artifacts::{ArtifactError as E, Result};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use windows_sys::Win32::{
    Foundation::{
        ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER, FILETIME, WAIT_OBJECT_0, WAIT_TIMEOUT,
    },
    System::Threading::{
        GetProcessTimes, INFINITE, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        PROCESS_SYNCHRONIZE, PROCESS_TERMINATE, TerminateProcess, WaitForSingleObject,
    },
};

const ERROR_CODE_INVALID_PARAMETER: u32 = ERROR_INVALID_PARAMETER;
const ERROR_CODE_ACCESS_DENIED: u32 = ERROR_ACCESS_DENIED;

pub(super) fn capture_token(pid: u32) -> Result<OsIdentityToken> {
    let handle = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION)?;
    let ticks = creation_ticks(&handle)?;
    Ok(OsIdentityToken::new(
        pid,
        PlatformFingerprint::Windows {
            creation_time_ticks: ticks,
        },
    ))
}

pub(super) fn verify_and_terminate(expected: &OsIdentityToken) -> VerifyTerminateOutcome {
    let PlatformFingerprint::Windows {
        creation_time_ticks,
    } = &expected.platform_fingerprint
    else {
        return refused("fingerprint_os_mismatch");
    };
    if !expected.platform_fingerprint.well_formed()
        || expected.pid_start_token != *creation_time_ticks
    {
        return refused("token_fingerprint_mismatch");
    }
    if expected.os_pid == 0 {
        return refused("invalid_os_pid");
    }
    let access = PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE | PROCESS_TERMINATE;
    let raw = unsafe { OpenProcess(access, 0, expected.os_pid) };
    if raw.is_null() {
        return match std::io::Error::last_os_error().raw_os_error() {
            Some(code) if u32::try_from(code).ok() == Some(ERROR_CODE_INVALID_PARAMETER) => {
                VerifyTerminateOutcome::AlreadyExited
            }
            Some(code) if u32::try_from(code).ok() == Some(ERROR_CODE_ACCESS_DENIED) => {
                refused("open_process_access_denied")
            }
            Some(code) => refused(&format!("open_process_failed:{code}")),
            None => refused("open_process_failed:unknown"),
        };
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    let current_ticks = match creation_ticks(&handle) {
        Ok(ticks) => ticks,
        Err(err) => return refused(&format!("get_process_times_failed:{err}")),
    };
    if current_ticks != *creation_time_ticks {
        return refused("pid_reused_creation_time_mismatch");
    }
    let waited = unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) };
    if waited == WAIT_OBJECT_0 {
        return VerifyTerminateOutcome::AlreadyExited;
    }
    if waited != WAIT_TIMEOUT {
        return refused(&format!("wait_probe_failed:{waited}"));
    }
    if unsafe { TerminateProcess(handle.as_raw_handle(), 1) } == 0 {
        let err = std::io::Error::last_os_error();
        return refused(&format!("terminate_process_failed:{err}"));
    }
    let waited = unsafe { WaitForSingleObject(handle.as_raw_handle(), INFINITE) };
    if waited != WAIT_OBJECT_0 {
        return refused(&format!("wait_after_terminate_failed:{waited}"));
    }
    VerifyTerminateOutcome::Terminated {
        partial_cleanup: false,
        detail: None,
    }
}

fn open_process(pid: u32, access: u32) -> Result<OwnedHandle> {
    if pid == 0 {
        return Err(E::Invalid("invalid os pid 0".into()));
    }
    let raw = unsafe { OpenProcess(access, 0, pid) };
    if raw.is_null() {
        return Err(E::Io(std::io::Error::last_os_error()));
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

fn creation_ticks(handle: &OwnedHandle) -> Result<String> {
    let mut creation = FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    };
    let mut exit = creation;
    let mut kernel = creation;
    let mut user = creation;
    let ok = unsafe {
        GetProcessTimes(
            handle.as_raw_handle(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    };
    if ok == 0 {
        return Err(E::Io(std::io::Error::last_os_error()));
    }
    let ticks = (u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime);
    Ok(ticks.to_string())
}

fn refused(reason: &str) -> VerifyTerminateOutcome {
    VerifyTerminateOutcome::RefusedUnresolved {
        reason: reason.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::runner::os_identity::ProcessIdentityVerifier;
    use std::{
        process::{Child, Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    fn spawn_sleeper() -> Child {
        Command::new("ping")
            .args(["-n", "30", "127.0.0.1"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn ping failed: {e}"))
    }

    fn cleanup(mut child: Child, outcome: VerifyTerminateOutcome) -> VerifyTerminateOutcome {
        let alive = matches!(child.try_wait(), Ok(None));
        if alive {
            let _ = child.kill();
        }
        let _ = child.wait();
        outcome
    }

    #[test]
    fn capture_and_terminate_live_child_uses_trusted_creation_time() {
        let child = spawn_sleeper();
        let verifier = super::super::OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let PlatformFingerprint::Windows {
            creation_time_ticks,
        } = &token.platform_fingerprint
        else {
            panic!("expected windows fingerprint");
        };
        assert!(!creation_time_ticks.is_empty());
        assert!(creation_time_ticks.bytes().all(|b| b.is_ascii_digit()));
        assert!(token.platform_fingerprint.well_formed());
        assert_eq!(token.os_pid, child.id());
        assert_eq!(token.pid_start_token, *creation_time_ticks);
        let outcome = cleanup(child, verifier.verify_and_terminate(&token));
        assert_eq!(
            outcome,
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: false,
                detail: None
            }
        );
        assert!(verifier.capture(0).is_err());
    }

    #[test]
    fn exited_process_reports_already_exited() {
        let mut child = spawn_sleeper();
        let verifier = super::super::OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let _ = child.kill();
        let _ = child.wait();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let outcome = verifier.verify_and_terminate(&token);
            if outcome == VerifyTerminateOutcome::AlreadyExited {
                break;
            }
            if Instant::now() >= deadline {
                panic!("expected AlreadyExited, got {outcome:?}");
            }
            thread::sleep(Duration::from_millis(25));
        }
    }

    #[test]
    fn mismatched_fingerprint_never_terminates_live_child() {
        let mut child = spawn_sleeper();
        let verifier = super::super::OsProcessIdentityVerifier::new();
        let token = verifier
            .capture(child.id())
            .unwrap_or_else(|e| panic!("capture failed: {e}"));
        let forged = OsIdentityToken::new(
            child.id(),
            PlatformFingerprint::Windows {
                creation_time_ticks: "1".into(),
            },
        );
        let outcome = verifier.verify_and_terminate(&forged);
        let alive = matches!(child.try_wait(), Ok(None));
        let outcome = cleanup(child, outcome);
        assert!(alive, "refused fingerprint must not terminate child");
        assert!(matches!(
            outcome,
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        let mut tampered = token.clone();
        tampered.pid_start_token = "not-derivable".into();
        assert!(matches!(
            verifier.verify_and_terminate(&tampered),
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
    }

    #[test]
    fn foreign_platform_fingerprint_is_refused() {
        let verifier = super::super::OsProcessIdentityVerifier::new();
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
}
