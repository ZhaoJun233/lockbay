mod supervisor;
use super::{Launch, Size, Spawned};
use nix::pty::Winsize;
use std::{
    env,
    fs::File,
    io::{self, BufRead, BufReader},
    os::fd::AsRawFd,
    process::{Child, Command, Stdio},
};

fn dimensions(size: Size) -> Winsize {
    Winsize {
        ws_row: size.rows,
        ws_col: size.cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

#[cfg(target_os = "linux")]
fn allocate(size: Size) -> io::Result<(File, String)> {
    use nix::{
        fcntl::OFlag,
        pty::{grantpt, posix_openpt, ptsname_r, unlockpt},
    };
    use std::os::fd::OwnedFd;
    // Atomic CLOEXEC matters: another thread can spawn a worker between openpty
    // and a subsequent fcntl, leaving an unrelated session holding the slave.
    let master = posix_openpt(OFlag::O_RDWR | OFlag::O_NOCTTY | OFlag::O_CLOEXEC)?;
    grantpt(&master)?;
    unlockpt(&master)?;
    let name = ptsname_r(&master)?;
    let master = File::from(OwnedFd::from(master));
    resize(&master, size)?;
    Ok((master, name))
}
#[cfg(not(target_os = "linux"))]
fn allocate(_: Size) -> io::Result<(File, String)> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "No process-tree reaper available on this platform",
    ))
}
fn resize(master: &File, size: Size) -> io::Result<()> {
    if unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &dimensions(size)) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) struct Process {
    child: Child,
    master: File,
    pub pid: u32,
}
impl Process {
    pub(crate) fn start(launch: &Launch, size: Size) -> io::Result<Spawned> {
        Self::start_with_owner(launch, size, &env::current_exe()?)
    }
    pub(crate) fn start_with_owner(
        launch: &Launch,
        size: Size,
        owner: &std::path::Path,
    ) -> io::Result<Spawned> {
        let (master, slave) = allocate(size)?;
        let output = master.try_clone()?;
        let input = master.try_clone()?;
        let mut child = Command::new(owner)
            .arg("--internal-pty-owner")
            .arg(slave)
            .arg(&launch.exe)
            .args(&launch.args)
            .current_dir(&launch.cwd)
            .env_clear()
            .envs(&launch.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut line = String::new();
        let out = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("PTY owner pipe missing"))?;
        let pid = BufReader::new(out)
            .read_line(&mut line)
            .ok()
            .and_then(|_| line.trim().parse::<u32>().ok());
        let Some(pid) = pid else {
            drop(child.stdin.take());
            child.wait()?;
            return Err(io::Error::other("PTY process failed to start"));
        };
        Ok(Spawned {
            process: Self { child, master, pid },
            input,
            output,
        })
    }
    pub(crate) fn resize(&self, size: Size) -> io::Result<()> {
        resize(&self.master, size)
    }
    pub(crate) fn exited(&mut self) -> io::Result<Option<i32>> {
        Ok(self.child.try_wait()?.map(|s| s.code().unwrap_or(1)))
    }
    pub(crate) fn finish(mut self) -> io::Result<()> {
        drop(self.child.stdin.take());
        self.child.wait()?;
        Ok(())
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}
pub(crate) use supervisor::host;
