//! OS 进程树守卫：Windows Job Object / Unix 进程组，统一供 Git、MCP 与 ExecutionRunner 使用。

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub(crate) use unix::{Guard, attach, kill, prepare};
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(crate) use windows::{Guard, attach, kill, prepare};

#[cfg(unix)]
use unix::finish_group;
#[cfg(windows)]
use windows::finish_group;

use super::{ExecStreams, ExitFacts};
use crate::artifacts::{ArtifactError as E, Result};
use std::process::{Child, Command, ExitStatus};

enum State {
    #[cfg(unix)]
    Waiting(unix::Pending),
    Child(Child),
    Exited(ExitFacts),
}

pub(super) struct Process {
    pub(super) pid: u32,
    guard: Guard,
    state: State,
    streams: Option<ExecStreams>,
}

impl Process {
    #[cfg(windows)]
    pub(super) fn spawn(mut cmd: Command) -> Result<Self> {
        use std::process::Stdio;
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        windows::prepare_suspended(&mut cmd);
        let mut child = cmd.spawn()?;
        let guard = match windows::attach_suspended(&child) {
            Ok(guard) => guard,
            Err(err) => {
                windows::kill_unattached(&mut child);
                return Err(err);
            }
        };
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            windows::kill_unattached(&mut child);
            return Err(E::Io(std::io::Error::other("missing child stdio pipes")));
        };
        Ok(Self {
            pid: child.id(),
            guard,
            state: State::Child(child),
            streams: Some(ExecStreams {
                stdin: Some(Box::new(stdin)),
                stdout: Box::new(stdout),
                stderr: Box::new(stderr),
            }),
        })
    }

    #[cfg(unix)]
    pub(super) fn spawn(cmd: Command) -> Result<Self> {
        let (pid, guard, pending, streams) = unix::spawn_suspended(cmd)?;
        Ok(Self {
            pid,
            guard,
            state: State::Waiting(pending),
            streams: Some(streams),
        })
    }

    pub(super) fn resume(&mut self) -> Result<ExecStreams> {
        let streams = self
            .streams
            .take()
            .ok_or_else(|| E::Conflict("process activation gate closed".into()))?;
        if let Err(err) = self.release() {
            return match self.terminate_and_wait() {
                Ok(_) => Err(err),
                Err(cleanup) => Err(E::Conflict(format!("{err}, rollback failed: {cleanup}"))),
            };
        }
        Ok(streams)
    }

    fn release(&mut self) -> Result<()> {
        match &mut self.state {
            #[cfg(unix)]
            State::Waiting(pending) if !pending.exited(self.pid)? => {
                pending.resume()?;
                self.collect()
            }
            #[cfg(windows)]
            State::Child(child) => windows::resume(child),
            _ => Err(E::Conflict("process already exited".into())),
        }
    }

    #[cfg(unix)]
    fn collect(&mut self) -> Result<()> {
        if let State::Waiting(pending) = &mut self.state {
            match pending.join() {
                Ok(child) => self.state = State::Child(child),
                Err(err) => {
                    // exec 失败时标准库已回收子进程，不能再按旧 pgid 发信号。
                    self.state = State::Exited(ExitFacts {
                        exit_code: None,
                        success: false,
                    });
                    return Err(err.into());
                }
            }
        }
        Ok(())
    }

    pub(super) fn try_wait(&mut self) -> Result<Option<ExitFacts>> {
        #[cfg(unix)]
        if let State::Waiting(pending) = &self.state {
            if !pending.exited(self.pid)? {
                return Ok(None);
            }
            self.collect()?;
        }
        let status = match &mut self.state {
            State::Child(child) => child.try_wait()?,
            State::Exited(facts) => return Ok(Some(facts.clone())),
            #[cfg(unix)]
            State::Waiting(_) => return Ok(None),
        };
        if let Some(status) = status {
            finish_group(&mut self.guard).map_err(std::io::Error::other)?;
            return Ok(Some(self.exited(status)));
        }
        Ok(None)
    }

    pub(super) fn terminate_and_wait(&mut self) -> Result<ExitFacts> {
        if let State::Exited(facts) = &self.state {
            return Ok(facts.clone());
        }
        #[cfg(unix)]
        if let State::Waiting(pending) = &mut self.state {
            pending.cancel();
        }
        finish_group(&mut self.guard).map_err(std::io::Error::other)?;
        #[cfg(unix)]
        self.collect()?;
        let State::Child(child) = &mut self.state else {
            return Err(E::Conflict("child unavailable after termination".into()));
        };
        let status = child.wait()?;
        Ok(self.exited(status))
    }

    fn exited(&mut self, status: ExitStatus) -> ExitFacts {
        self.streams.take();
        let facts = ExitFacts {
            exit_code: status.code(),
            success: status.success(),
        };
        self.state = State::Exited(facts.clone());
        facts
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Err(err) = self.terminate_and_wait() {
            tracing::error!(pid = self.pid, %err, "failed to terminate runner process");
            #[cfg(unix)]
            if let Err(err) = self.collect() {
                tracing::error!(pid = self.pid, %err, "failed to collect runner child");
            }
            if let State::Child(child) = &mut self.state {
                kill(child, &mut self.guard);
            }
        }
    }
}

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
        let mut process = Process::spawn(sleeper()).unwrap_or_else(|e| panic!("spawn failed: {e}"));
        let pid = process.pid;
        let _streams = process
            .resume()
            .unwrap_or_else(|e| panic!("resume failed: {e}"));
        assert!(matches!(process.try_wait(), Ok(None)));
        assert!(process.resume().is_err());
        assert!(process.terminate_and_wait().is_ok());
        assert!(
            process_exited(pid),
            "suspended kill left process {pid} alive"
        );
    }
}
