//! OS 进程树守卫：Windows Job Object / Unix 进程组，统一供 Git、MCP 与 ExecutionRunner 使用。

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub(crate) use unix::{
    Guard, attach, attach_suspended, finish_group, kill, kill_unattached, prepare,
    prepare_suspended, resume,
};
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(crate) use windows::{
    Guard, attach, attach_suspended, finish_group, kill, kill_unattached, prepare,
    prepare_suspended, resume,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Child, Command, Stdio};

    #[cfg(windows)]
    fn sleeper() -> Command {
        let mut cmd = Command::new("ping");
        cmd.args(["-n", "30", "127.0.0.1"]);
        cmd
    }

    #[cfg(unix)]
    fn sleeper() -> Command {
        let mut cmd = Command::new("sleep");
        cmd.arg("30");
        cmd
    }

    fn spawn(cmd: &mut Command) -> Child {
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        cmd.spawn().unwrap_or_else(|e| panic!("spawn failed: {e}"))
    }

    #[cfg(windows)]
    fn process_exited(pid: u32) -> bool {
        use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
        };
        let raw = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
        if raw.is_null() {
            return true;
        }
        let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
        unsafe { WaitForSingleObject(handle.as_raw_handle(), 2_000) == 0 }
    }

    #[cfg(unix)]
    fn process_exited(pid: u32) -> bool {
        use std::{
            thread,
            time::{Duration, Instant},
        };
        let Ok(raw) = i32::try_from(pid) else {
            return true;
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if nix::sys::signal::kill(nix::unistd::Pid::from_raw(raw), None).is_err() {
                return true;
            }
            thread::sleep(Duration::from_millis(25));
        }
        false
    }

    #[test]
    fn legacy_prepare_attach_kill_reclaims_process() {
        let mut cmd = sleeper();
        prepare(&mut cmd);
        let mut child = spawn(&mut cmd);
        let pid = child.id();
        let mut guard = attach(&child);
        assert!(matches!(child.try_wait(), Ok(None)));
        kill(&mut child, &mut guard);
        assert!(process_exited(pid), "legacy kill left process {pid} alive");
    }

    #[test]
    fn suspended_prepare_attach_resume_kill_reclaims_process() {
        let mut cmd = sleeper();
        prepare_suspended(&mut cmd);
        let mut child = spawn(&mut cmd);
        let pid = child.id();
        let mut guard = attach_suspended(&child).unwrap_or_else(|e| panic!("attach failed: {e}"));
        resume(&child).unwrap_or_else(|e| panic!("resume failed: {e}"));
        assert!(matches!(child.try_wait(), Ok(None)));
        kill(&mut child, &mut guard);
        assert!(
            process_exited(pid),
            "suspended kill left process {pid} alive"
        );
    }
}
