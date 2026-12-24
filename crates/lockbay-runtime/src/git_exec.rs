use crate::ArtifactError;
use std::{
    io::{self, Read},
    process::{Command, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const POLL: Duration = Duration::from_millis(25);
const CHUNK: usize = 8192;
static SHUTDOWN: AtomicBool = AtomicBool::new(false);
pub(crate) fn shutdown_flag() -> &'static AtomicBool {
    &SHUTDOWN
}
pub(crate) struct GitPolicy<'a> {
    pub timeout: Duration,
    pub stdout_limit: usize,
    pub stderr_limit: usize,
    pub truncate_stdout: bool,
    pub cancel: Option<&'a AtomicBool>,
}
#[derive(Debug)]
pub(crate) enum GitExecError {
    Cancelled,
    Timeout(Duration),
    OutputLimit,
    Io(io::Error),
}
impl From<GitExecError> for ArtifactError {
    fn from(err: GitExecError) -> Self {
        match err {
            GitExecError::Cancelled => Self::Cancelled,
            GitExecError::Timeout(d) => {
                Self::Git(format!("Git command timed out after {}s", d.as_secs()))
            }
            GitExecError::OutputLimit => Self::Git("Git output exceeded limit".into()),
            GitExecError::Io(e) => Self::Io(e),
        }
    }
}
/// 兼容旧 Git/MCP 调用方的薄重导出；实现统一位于 `kernel::runner::process_tree`。
pub(crate) mod tree {
    pub(crate) use crate::kernel::runner::process_tree::{Guard, attach, kill, prepare};
}
use crate::kernel::runner::process_tree;
fn read_pipe(
    mut pipe: impl Read,
    limit: usize,
    overflow: Option<Arc<AtomicBool>>,
) -> io::Result<Vec<u8>> {
    let (mut out, mut buf) = (Vec::new(), [0u8; CHUNK]);
    loop {
        let n = match pipe.read(&mut buf) {
            Ok(0) => return Ok(out),
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        let room = limit.saturating_sub(out.len());
        if n <= room {
            out.extend_from_slice(&buf[..n]);
        } else if let Some(flag) = &overflow {
            flag.store(true, Ordering::Release);
            return Ok(out);
        } else {
            out.extend_from_slice(&buf[..room]);
        }
    }
}
pub(crate) fn run(cmd: &mut Command, policy: GitPolicy<'_>) -> Result<Output, GitExecError> {
    let is_cancelled = || policy.cancel.is_some_and(|f| f.load(Ordering::Acquire));
    if is_cancelled() {
        return Err(GitExecError::Cancelled);
    }
    process_tree::prepare(cmd);
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(GitExecError::Io)?;
    let mut guard = process_tree::attach(&child);
    let (Some(out_p), Some(err_p)) = (child.stdout.take(), child.stderr.take()) else {
        process_tree::kill(&mut child, &mut guard);
        return Err(GitExecError::Io(io::Error::other("missing child pipes")));
    };
    let overflow = Arc::new(AtomicBool::new(false));
    let deadline = Instant::now() + policy.timeout;
    let out_flag = (!policy.truncate_stdout).then(|| Arc::clone(&overflow));
    let (out_lim, err_lim) = (policy.stdout_limit, policy.stderr_limit);
    // Avoid `thread::scope` so finished pipe readers never leave a stale unpark token.
    let out_t = thread::spawn(move || read_pipe(out_p, out_lim, out_flag));
    let err_t = thread::spawn(move || read_pipe(err_p, err_lim, None));
    let status = loop {
        match (
            is_cancelled(),
            overflow.load(Ordering::Acquire),
            child.try_wait(),
        ) {
            (true, _, _) => break Err(GitExecError::Cancelled),
            (_, true, _) => break Err(GitExecError::OutputLimit),
            (_, _, Ok(Some(st))) => break Ok(st),
            (_, _, Err(e)) => break Err(GitExecError::Io(e)),
            (false, false, Ok(None)) => {}
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break Err(GitExecError::Timeout(policy.timeout));
        }
        thread::sleep(POLL.min(left));
    };
    if status.is_err() {
        process_tree::kill(&mut child, &mut guard);
    }
    #[cfg_attr(not(windows), allow(clippy::drop_non_drop))]
    drop(guard);
    let join = |h: thread::JoinHandle<io::Result<Vec<u8>>>| {
        h.join()
            .map_err(|_| GitExecError::Io(io::Error::other("pipe reader panicked")))?
            .map_err(GitExecError::Io)
    };
    let (out_res, err_res) = (join(out_t), join(err_t));
    let status = status?;
    let (stdout, stderr) = (out_res?, err_res?);
    if overflow.load(Ordering::Acquire) {
        return Err(GitExecError::OutputLimit);
    }
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn policy(timeout: Duration, stdout_limit: usize, truncate_stdout: bool) -> GitPolicy<'static> {
        GitPolicy {
            timeout,
            stdout_limit,
            stderr_limit: 64 * 1024,
            truncate_stdout,
            cancel: None,
        }
    }

    #[cfg(windows)]
    fn shell_cmd(script: &str) -> Command {
        let mut cmd = Command::new("powershell.exe");
        cmd.args(["-NoProfile", "-NonInteractive", "-Command", script]);
        cmd
    }

    #[cfg(unix)]
    fn shell_cmd(script: &str) -> Command {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", script]);
        cmd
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
        let waited = unsafe { WaitForSingleObject(handle.as_raw_handle(), 2_000) };
        waited == 0
    }

    #[cfg(unix)]
    fn process_exited(pid: u32) -> bool {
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
    fn timeout_kills_process_tree() {
        let dir = tempfile::tempdir().ok();
        let Some(dir) = dir else {
            panic!("tempdir failed");
        };
        let pid_file = dir.path().join("grandchild.pid");
        let pid_path = pid_file.display().to_string();
        #[cfg(windows)]
        let script = format!(
            "$p = Start-Process -FilePath 'ping.exe' -ArgumentList '127.0.0.1','-n','30' -WindowStyle Hidden -PassThru; Set-Content -Path '{}' -Value $p.Id -NoNewline; Start-Sleep -Seconds 30",
            pid_path.replace('\'', "''")
        );
        #[cfg(unix)]
        let script = format!("sleep 30 & printf '%s' \"$!\" > '{}'; wait", pid_path);

        // Allow for PowerShell startup on busy runners, well below the 30s fixture lifetime.
        let timeout = Duration::from_secs(if cfg!(windows) { 10 } else { 2 });
        let mut cmd = shell_cmd(&script);
        let err = run(&mut cmd, policy(timeout, 64 * 1024, false));
        assert!(matches!(err, Err(GitExecError::Timeout(_))));
        let raw_pid = fs::read_to_string(&pid_file).ok();
        let pid = raw_pid
            .as_deref()
            .and_then(|s| s.trim().parse::<u32>().ok());
        assert!(pid.is_some(), "grandchild pid file was not written");
        if let Some(pid) = pid {
            assert!(
                process_exited(pid),
                "grandchild process {pid} survived timeout kill"
            );
        }
    }

    #[test]
    fn dual_pipe_large_output_does_not_deadlock() {
        #[cfg(windows)]
        let script = concat!(
            "$chunk = 'A' * 4096; $err = 'E' * 4096; ",
            "for ($i = 0; $i -lt 36; $i++) { ",
            "[Console]::Out.Write($chunk); [Console]::Error.Write($err) }"
        );
        #[cfg(unix)]
        let script = concat!(
            "chunk=$(printf '%4096s' '' | tr ' ' A); ",
            "err=$(printf '%4096s' '' | tr ' ' E); ",
            "i=0; while [ $i -lt 36 ]; do printf '%s' \"$chunk\"; printf '%s' \"$err\" >&2; i=$((i+1)); done"
        );
        let mut cmd = shell_cmd(script);
        let out = run(&mut cmd, policy(Duration::from_secs(10), 256 * 1024, false));
        let Ok(out) = out else {
            panic!("dual pipe run failed: {out:?}");
        };
        assert!(out.status.success());
        assert!(out.stdout.len() >= 128 * 1024);
        assert_eq!(out.stderr.len(), 64 * 1024);
    }

    #[test]
    fn truncate_stdout_drains_and_exits_zero() {
        #[cfg(windows)]
        let script =
            "$chunk = 'X' * 4096; for ($i = 0; $i -lt 40; $i++) { [Console]::Out.Write($chunk) }";
        #[cfg(unix)]
        let script = "chunk=$(printf '%4096s' '' | tr ' ' X); i=0; while [ $i -lt 40 ]; do printf '%s' \"$chunk\"; i=$((i+1)); done";
        let mut cmd = shell_cmd(script);
        let out = run(&mut cmd, policy(Duration::from_secs(10), 16 * 1024, true));
        let Ok(out) = out else {
            panic!("truncate run failed: {out:?}");
        };
        assert!(out.status.success());
        assert_eq!(out.stdout.len(), 16 * 1024);
    }

    #[test]
    fn strict_stdout_limit_returns_output_limit_error() {
        #[cfg(windows)]
        let script =
            "$chunk = 'Z' * 4096; for ($i = 0; $i -lt 40; $i++) { [Console]::Out.Write($chunk) }";
        #[cfg(unix)]
        let script = "chunk=$(printf '%4096s' '' | tr ' ' Z); i=0; while [ $i -lt 40 ]; do printf '%s' \"$chunk\"; i=$((i+1)); done";
        let mut cmd = shell_cmd(script);
        let res = run(&mut cmd, policy(Duration::from_secs(10), 16 * 1024, false));
        let Err(err) = res else {
            panic!("expected output limit error");
        };
        assert!(matches!(err, GitExecError::OutputLimit));
        assert_eq!(
            ArtifactError::from(err).to_string(),
            "Git output exceeded limit"
        );
    }

    #[test]
    fn cancel_flag_aborts_before_timeout() {
        let pre = AtomicBool::new(true);
        let mut noop = shell_cmd("exit 0");
        let pre_res = run(
            &mut noop,
            GitPolicy {
                timeout: Duration::from_secs(5),
                stdout_limit: 4096,
                stderr_limit: 4096,
                truncate_stdout: false,
                cancel: Some(&pre),
            },
        );
        assert!(matches!(pre_res, Err(GitExecError::Cancelled)));

        let cancel = Arc::new(AtomicBool::new(false));
        let trigger = cancel.clone();
        let sleeper = thread::spawn(move || {
            thread::sleep(Duration::from_millis(200));
            trigger.store(true, Ordering::Release);
        });
        #[cfg(windows)]
        let mut cmd = shell_cmd("Start-Sleep -Seconds 15");
        #[cfg(unix)]
        let mut cmd = shell_cmd("sleep 15");
        let started = Instant::now();
        let res = run(
            &mut cmd,
            GitPolicy {
                timeout: Duration::from_secs(10),
                stdout_limit: 4096,
                stderr_limit: 4096,
                truncate_stdout: false,
                cancel: Some(&cancel),
            },
        );
        let _ = sleeper.join();
        let Err(err) = res else {
            panic!("expected cancelled error");
        };
        assert!(matches!(err, GitExecError::Cancelled));
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(matches!(ArtifactError::from(err), ArtifactError::Cancelled));
    }

    #[test]
    fn run_does_not_leave_stale_unpark_token() {
        // Consume any pre-existing token on the test runner thread first.
        thread::park_timeout(Duration::ZERO);
        let mut cmd = shell_cmd("exit 0");
        let out = run(&mut cmd, policy(Duration::from_secs(5), 4096, false));
        let Ok(out) = out else {
            panic!("noop run failed: {out:?}");
        };
        assert!(out.status.success());

        let started = Instant::now();
        thread::park_timeout(Duration::from_millis(60));
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(40),
            "park_timeout returned early after git_exec::run: {elapsed:?}"
        );
    }
}
