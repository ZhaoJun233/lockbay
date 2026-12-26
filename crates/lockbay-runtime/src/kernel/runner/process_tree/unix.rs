use super::super::ExecStreams;
use nix::{errno::Errno, sys::signal::*, unistd::*};
use std::{
    fs::File,
    io::{self, PipeWriter, Read, Write},
    os::{
        fd::{AsRawFd, OwnedFd, RawFd},
        unix::process::CommandExt,
    },
    process::{Child, Command},
    sync::{Arc, Mutex, Weak},
    thread::{self, JoinHandle},
};

/// Unix 进程组守卫：`prepare` 在子进程 `pre_exec` 中自建进程组，杀负 pgid 覆盖后代。
pub(crate) struct Guard(Option<u32>);

pub(crate) fn prepare(cmd: &mut Command) {
    // SAFETY: 仅调用 async-signal-safe 的 `setpgid`，失败映射为 IO 错误阻止 exec。
    unsafe {
        cmd.pre_exec(|| setpgid(Pid::from_raw(0), Pid::from_raw(0)).map_err(io::Error::from));
    }
}

/// Unix 无 Job 句柄，进程组由 `pre_exec` 建立。
pub(crate) fn attach(child: &Child) -> Guard {
    Guard(Some(child.id()))
}

// CLOEXEC 只在 exec 时生效。挂起期间不能持有其他执行的管道，否则会阻止 EOF。
static PIPES: Mutex<Vec<Weak<File>>> = Mutex::new(Vec::new());

fn pipe(registry: &mut Vec<Weak<File>>) -> io::Result<(Arc<File>, Arc<File>)> {
    let (read, write) = io::pipe()?;
    let read = Arc::new(File::from(OwnedFd::from(read)));
    let write = Arc::new(File::from(OwnedFd::from(write)));
    registry.extend([Arc::downgrade(&read), Arc::downgrade(&write)]);
    Ok((read, write))
}

pub(super) struct Pending {
    release: Option<Arc<File>>,
    spawn: Option<JoinHandle<io::Result<Child>>>,
}

fn wait_for_release(input: &File, ready: &PipeWriter) -> io::Result<()> {
    let pid = getpid().as_raw().to_ne_bytes();
    loop {
        match write(ready, &pid) {
            Ok(n) if n == pid.len() => break,
            Err(Errno::EINTR) => continue,
            _ => return Err(io::Error::from_raw_os_error(libc::EIO)),
        }
    }
    let mut signal = [0];
    loop {
        match read(input, &mut signal) {
            Ok(1) if signal == *b"G" => return close(input.as_raw_fd()).map_err(Into::into),
            Err(Errno::EINTR) => continue,
            // SAFETY: fork 后不运行析构器，也绝不进入目标程序。
            _ => unsafe { libc::_exit(126) },
        }
    }
}

pub(super) fn spawn_suspended(mut cmd: Command) -> io::Result<(u32, Guard, Pending, ExecStreams)> {
    let mut registry = PIPES
        .lock()
        .map_err(|_| io::Error::other("activation lock poisoned"))?;
    // 持有旧管道直到子进程已建组，防止快照中的 fd 被复用。
    let pinned: Vec<_> = registry.iter().filter_map(Weak::upgrade).collect();
    registry.retain(|file| file.strong_count() != 0);
    let (input, release) = pipe(&mut registry)?;
    let (child_in, stdin) = pipe(&mut registry)?;
    let (stdout, child_out) = pipe(&mut registry)?;
    let (stderr, child_err) = pipe(&mut registry)?;
    let (mut ready, signal) = io::pipe()?;
    let mut inherited: Vec<RawFd> = pinned.iter().map(|f| f.as_raw_fd()).collect();
    inherited.extend([
        release.as_raw_fd(),
        stdin.as_raw_fd(),
        stdout.as_raw_fd(),
        stderr.as_raw_fd(),
        ready.as_raw_fd(),
    ]);
    prepare(&mut cmd);
    // SAFETY: 子进程只关闭 fork 继承的描述符，使用异步信号安全的系统调用。
    unsafe {
        cmd.pre_exec(move || {
            for &fd in &inherited {
                close(fd)?;
            }
            dup2_stdin(&*child_in)?;
            dup2_stdout(&*child_out)?;
            dup2_stderr(&*child_err)?;
            wait_for_release(&input, &signal)
        });
    }
    // Command::spawn 要等到 exec 才返回；先通过独立管道取得已建组的 PID。
    let spawn = thread::Builder::new().spawn(move || cmd.spawn())?;
    let mut bytes = [0; 4];
    if let Err(err) = ready.read_exact(&mut bytes) {
        drop(release);
        drop(registry);
        join(spawn)?.wait()?;
        return Err(err);
    }
    let pid = u32::from_ne_bytes(bytes);
    let pending = Pending {
        release: Some(release),
        spawn: Some(spawn),
    };
    let streams = ExecStreams {
        stdin: Some(Box::new(stdin)),
        stdout: Box::new(stdout),
        stderr: Box::new(stderr),
    };
    Ok((pid, Guard(Some(pid)), pending, streams))
}

fn join(spawn: JoinHandle<io::Result<Child>>) -> io::Result<Child> {
    spawn
        .join()
        .map_err(|_| io::Error::other("process spawn thread panicked"))?
}

impl Pending {
    pub(super) fn resume(&mut self) -> io::Result<()> {
        let mut writer = self
            .release
            .take()
            .ok_or_else(|| io::Error::other("activation gate closed"))?;
        writer.write_all(b"G")
    }

    pub(super) fn cancel(&mut self) {
        self.release.take();
    }

    pub(super) fn join(&mut self) -> io::Result<Child> {
        self.cancel();
        join(
            self.spawn
                .take()
                .ok_or_else(|| io::Error::other("spawn already collected"))?,
        )
    }

    pub(super) fn exited(&self, pid: u32) -> io::Result<bool> {
        if self.spawn.as_ref().is_none_or(JoinHandle::is_finished) {
            return Ok(true);
        }
        #[cfg(target_os = "linux")]
        {
            use nix::sys::wait::{Id, WaitPidFlag as Flag, WaitStatus, waitid};
            // pidfd 可能先于 spawn 线程返回；只观察，回收仍由 Child 负责。
            loop {
                let id = Id::Pid(Pid::from_raw(pid as i32));
                match waitid(id, Flag::WEXITED | Flag::WNOHANG | Flag::WNOWAIT) {
                    Err(Errno::EINTR) => continue,
                    status => return Ok(status? != WaitStatus::StillAlive),
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            Ok(false)
        }
    }
}

/// 组长自然退出后仍可能有后代持有输出管道。
pub(crate) fn finish_group(guard: &mut Guard) -> std::result::Result<(), String> {
    let Some(id) = guard.0 else { return Ok(()) };
    let pid = i32::try_from(id).map_err(|err| err.to_string())?;
    match nix::sys::signal::kill(Pid::from_raw(-pid), Signal::SIGKILL) {
        Ok(()) | Err(nix::errno::Errno::ESRCH) => {
            guard.0 = None;
            Ok(())
        }
        Err(err) => Err(format!("Failed to terminate process group {pid}: {err}")),
    }
}

/// 杀掉整个进程组并回收子进程。
pub(crate) fn kill(child: &mut Child, guard: &mut Guard) {
    if let Err(err) = finish_group(guard) {
        tracing::error!(pid = child.id(), %err, "process group cleanup failed");
    }
    if let Err(err) = child.kill() {
        tracing::error!(pid = child.id(), %err, "child termination failed");
    }
    if let Err(err) = child.wait() {
        tracing::error!(pid = child.id(), %err, "child wait failed");
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Process, State};
    use super::*;
    use nix::fcntl::{FcntlArg, FdFlag, fcntl};
    use std::time::{Duration, Instant};

    #[test]
    fn eof_or_bad_signal_exits_126_even_with_a_later_suspended_child()
    -> crate::artifacts::Result<()> {
        let dir = tempfile::tempdir()?;
        let marker = dir.path().join("marker");
        for invalid in [false, true] {
            let mut command = Command::new("/usr/bin/touch");
            command.arg(&marker);
            let mut first = Process::spawn(command)?;
            let mut second = Process::spawn(Command::new("/bin/true"))?;
            let State::Waiting(pending) = &mut first.state else {
                panic!("missing pre-exec barrier")
            };
            let writer = pending
                .release
                .as_mut()
                .unwrap_or_else(|| panic!("missing writer"));
            let flags = fcntl(&**writer, FcntlArg::F_GETFD).map_err(io::Error::from)?;
            assert!(FdFlag::from_bits_retain(flags).contains(FdFlag::FD_CLOEXEC));
            if invalid {
                writer.write_all(b"X")?;
            }
            pending.cancel();
            assert!(pending.resume().is_err());
            let limit = Instant::now() + Duration::from_secs(3);
            loop {
                if let Some(facts) = first.try_wait()? {
                    assert_eq!(facts.exit_code, Some(126));
                    break;
                }
                assert!(Instant::now() < limit, "gate EOF did not reach child");
                thread::yield_now();
            }
            assert!(!marker.try_exists()?);
            assert_eq!(second.try_wait()?, None);
            second.terminate_and_wait()?;
        }
        Ok(())
    }
}
