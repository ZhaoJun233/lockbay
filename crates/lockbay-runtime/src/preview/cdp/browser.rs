use super::{
    client::{CdpError, CdpReason::*, CdpStage::DevtoolsPort, R},
    profile::Profile,
};
use crate::pty::{Launch, Process, Size, Spawned};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::{
    ffi::OsString,
    io::{self, Read},
    net::Ipv4Addr,
    path::PathBuf,
    thread,
};
use tokio::time::{Duration, Instant, sleep_until};

pub(super) struct Browser {
    process: Option<Process>,
    reader: Option<thread::JoinHandle<()>>,
    profile: Profile,
}
impl Browser {
    pub(super) fn start(exe: PathBuf, allow: &super::Target) -> io::Result<Self> {
        let profile = Profile::create()?;
        let guard = tokio::net::TcpSocket::new_v4()?;
        guard.bind((Ipv4Addr::LOCALHOST, 0).into())?;
        // Unapproved origins go to a private, non-forwarding loopback socket. Fetch interception
        // independently validates each page/worker request, including redirects and denied ports.
        let port = guard.local_addr()?.port();
        let mut args: Vec<OsString> = [
            "--headless=new",
            "--disable-gpu",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-extensions",
            "--disable-background-networking",
            "--disable-sync",
            "--disable-quic",
            "--disable-dev-shm-usage",
            "--disable-component-update",
            "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
            "--metrics-recording-only",
            "--remote-debugging-address=127.0.0.1",
            "--remote-debugging-port=0",
        ]
        .map(Into::into)
        .to_vec();
        args.push(format!("--proxy-server=http://127.0.0.1:{port}").into());
        args.push(format!("--proxy-bypass-list=<-loopback>;http://{}", allow.authority).into());
        let mut profile_arg = OsString::from("--user-data-dir=");
        profile_arg.push(profile.path());
        args.extend([profile_arg, OsString::from("about:blank")]);
        let launch = Launch {
            exe,
            args,
            cwd: profile.path().into(),
            env: crate::child_env::inherited(),
            #[cfg(windows)]
            shell_line: None,
        };
        let Spawned {
            process,
            mut output,
            input,
        } = Process::start(&launch, Size::default())?;
        let reader = thread::Builder::new()
            .name("cdp-output".into())
            .spawn(move || {
                let _guard = guard;
                let _input = input;
                let _ = io::copy(&mut output, &mut io::sink());
            })?;
        Ok(Self {
            process: Some(process),
            reader: Some(reader),
            profile,
        })
    }
    pub(super) async fn port(&mut self, deadline: Instant) -> R<u16> {
        let mut probe = PortProbe::default();
        let path = self.profile.path().join("DevToolsActivePort");
        while Instant::now() < deadline {
            let process = self
                .process
                .as_mut()
                .ok_or_else(|| DevtoolsPort.error(Closed))?;
            if let Some(code) = process.exited().map_err(|e| DevtoolsPort.io(e))? {
                return Err(CdpError {
                    exit_code: Some(code),
                    ..DevtoolsPort.error(BrowserExited)
                });
            }
            if let Some(port) = probe.read(&path)? {
                return Ok(port);
            }
            sleep_until(deadline.min(Instant::now() + Duration::from_millis(40))).await;
        }
        Err(CdpError {
            os_error: probe.last_os_error,
            ..DevtoolsPort.error(Timeout)
        })
    }
}

#[cfg(windows)]
fn is_transient_port_io(e: &io::Error) -> bool {
    matches!(e.raw_os_error(), Some(5 | 32 | 33))
}
#[cfg(not(windows))]
fn is_transient_port_io(_: &io::Error) -> bool {
    false
}

#[derive(Default)]
struct PortProbe {
    last_os_error: Option<i32>,
    invalid: Option<(u64, Instant, usize)>,
}
impl PortProbe {
    fn read(&mut self, path: &std::path::Path) -> R<Option<u16>> {
        let mut bytes = Vec::new();
        let read = std::fs::File::open(path).and_then(|f| f.take(1024).read_to_end(&mut bytes));
        if let Err(e) = read {
            return self.io_error(e);
        }
        self.observe(&bytes)
    }
    fn io_error(&mut self, e: io::Error) -> R<Option<u16>> {
        if e.kind() != io::ErrorKind::NotFound && !is_transient_port_io(&e) {
            return Err(DevtoolsPort.io(e));
        }
        self.last_os_error = e.raw_os_error();
        self.invalid = None;
        Ok(None)
    }
    fn observe(&mut self, bytes: &[u8]) -> R<Option<u16>> {
        if let Ok(port) = parse_port(bytes) {
            self.invalid = None;
            return Ok(port);
        }
        let mut hash = DefaultHasher::new();
        bytes.hash(&mut hash);
        let key = hash.finish();
        let (previous, since, count) = self.invalid.get_or_insert((key, Instant::now(), 0));
        if key != *previous {
            self.invalid = Some((key, Instant::now(), 1));
        } else {
            *count += 1;
            if *count >= 3 && since.elapsed() >= Duration::from_millis(120) {
                return Err(DevtoolsPort.error(DevtoolsPortInvalid));
            }
        }
        Ok(None)
    }
}
fn parse_port(bytes: &[u8]) -> Result<Option<u16>, ()> {
    const PREFIX: &str = "/devtools/browser/";
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    let Some((first, rest)) = text.split_once('\n') else {
        return Ok(None);
    };
    let first = first.strip_suffix('\r').unwrap_or(first);
    let port = first
        .parse::<u16>()
        .ok()
        .filter(|n| *n != 0 && first.bytes().all(|b| b.is_ascii_digit()))
        .ok_or(())?;
    let line = rest.lines().next().unwrap_or("");
    if line.starts_with(PREFIX) {
        Ok(Some(port))
    } else if PREFIX.starts_with(line) {
        Ok(None)
    } else {
        Err(())
    }
}
impl Drop for Browser {
    fn drop(&mut self) {
        if let Some(p) = self.process.take() {
            let _ = p.finish();
        }
        if let Some(h) = self.reader.take() {
            let _ = h.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_partial_port_file_and_recovers_from_lock() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("DevToolsActivePort");
        let mut probe = PortProbe::default();
        assert!(matches!(probe.read(&path), Ok(None)));
        for text in ["", "42", "42\r\n", "42\n/dev"] {
            std::fs::write(&path, text)?;
            assert!(matches!(probe.read(&path), Ok(None)));
        }
        std::fs::write(&path, "42\r\n/devtools/browser/id")?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            let _lock = std::fs::OpenOptions::new()
                .read(true)
                .share_mode(0)
                .open(&path)?;
            assert!(matches!(probe.read(&path), Ok(None)));
            assert_eq!(probe.last_os_error, Some(32));
        }
        assert!(matches!(probe.read(&path), Ok(Some(42))));
        dir.close()
    }

    #[test]
    fn retries_only_missing_and_windows_transient_errors() {
        for code in [5, 32, 33, 37, 87] {
            let mut probe = PortProbe::default();
            let result = probe.io_error(io::Error::from_raw_os_error(code));
            if cfg!(windows) && matches!(code, 5 | 32 | 33) {
                assert!(matches!(result, Ok(None)));
                assert_eq!(probe.last_os_error, Some(code));
            } else {
                assert_eq!(result.err().and_then(|e| e.os_error), Some(code));
            }
        }
    }

    #[test]
    fn requires_three_consecutive_equal_invalid_samples_over_120ms() -> Result<(), &'static str> {
        for bad in [
            b"0\n".as_slice(),
            b"65536\n",
            b"abc\n",
            b"42\n/oops",
            b"\xff",
        ] {
            let mut probe = PortProbe::default();
            assert!(matches!(probe.observe(bad), Ok(None)));
            probe.invalid.as_mut().ok_or("missing sample")?.1 -= Duration::from_millis(120);
            assert!(matches!(probe.observe(bad), Ok(None)));
            assert!(matches!(probe.observe(b"42\n/dev"), Ok(None)));
            assert!(probe.invalid.is_none());
            assert!(matches!(probe.observe(b"different\n"), Ok(None)));
            assert!(matches!(probe.observe(bad), Ok(None)));
            assert_eq!(probe.invalid.ok_or("missing changed sample")?.2, 1);
            assert!(matches!(probe.observe(bad), Ok(None)));
            probe.invalid.as_mut().ok_or("missing repeat")?.1 -= Duration::from_millis(120);
            let error = probe.observe(bad).err().ok_or("accepted invalid port")?;
            assert_eq!(error.stage, DevtoolsPort);
            assert_eq!(error.reason, DevtoolsPortInvalid);
        }
        Ok(())
    }

    #[tokio::test]
    async fn reports_early_process_exit_and_removes_profile()
    -> Result<(), Box<dyn std::error::Error>> {
        let profile = Profile::create()?;
        let cwd = profile.path().to_owned();
        #[cfg(windows)]
        let (exe, args) = (
            PathBuf::from(std::env::var_os("COMSPEC").ok_or("missing COMSPEC")?),
            Vec::<&str>::new(),
        );
        #[cfg(not(windows))]
        let (exe, args) = (PathBuf::from("/bin/sh"), vec!["-c", "exit 23"]);
        let launch = Launch {
            exe,
            args: args.into_iter().map(Into::into).collect(),
            cwd: cwd.clone(),
            env: crate::child_env::inherited(),
            #[cfg(windows)]
            shell_line: Some("exit 23".into()),
        };
        #[cfg(windows)]
        let spawned = Process::start(&launch, Size::default())?;
        #[cfg(unix)]
        let spawned = {
            use std::os::unix::fs::PermissionsExt;
            // libtest has no --internal-pty-owner entry point. Hand off the slave and PID locally.
            let owner = cwd.join("test-owner");
            std::fs::write(
                &owner,
                "#!/bin/sh\nexec 3<>\"$2\" || exit 1\necho $$\nshift 2\nexec \"$@\" <&3 >&3 2>&3\n",
            )?;
            std::fs::set_permissions(&owner, std::fs::Permissions::from_mode(0o700))?;
            Process::start_with_owner(&launch, Size::default(), &owner)?
        };
        let Spawned {
            process,
            mut output,
            input,
        } = spawned;
        let reader = thread::spawn(move || {
            let _input = input;
            let _ = io::copy(&mut output, &mut io::sink());
        });
        let mut browser = Browser {
            process: Some(process),
            reader: Some(reader),
            profile,
        };
        let start = Instant::now();
        let error = browser
            .port(start + Duration::from_secs(5))
            .await
            .err()
            .ok_or("unexpected browser port")?;
        assert_eq!(error.stage, DevtoolsPort);
        assert_eq!(error.reason, BrowserExited);
        assert_eq!(error.exit_code, Some(23));
        let capture = super::super::degraded(error, start);
        assert_eq!(capture.status, "failed");
        assert!(
            capture
                .warning
                .ok_or("missing warning")?
                .contains("stage=devtools_port")
        );
        drop(browser);
        assert!(!cwd.exists());
        Ok(())
    }
}
