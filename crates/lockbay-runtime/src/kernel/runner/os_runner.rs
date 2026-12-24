use super::{
    ExecIdentity, ExecStreams, ExecutionRunner, ExitFacts, OsIdentityToken,
    OsProcessIdentityVerifier, ProcessIdentityVerifier, RunningExec, SpawnSpec,
    process_tree::{self, Guard as TreeGuard},
    spawn_env::{apply_command, build_process_env},
};
use crate::artifacts::{ArtifactError as E, Result};
use std::{
    io::Write,
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, Stdio},
};

/// 最小 OS Runner：独占 `Command`、`env_clear`、白名单环境、管道与进程树回收。
pub struct OsProcessRunner;

impl ExecutionRunner for OsProcessRunner {
    fn spawn(&self, spec: SpawnSpec) -> Result<Box<dyn RunningExec>> {
        let env = build_process_env(&spec)?;
        let mut cmd = Command::new(&spec.program);
        apply_command(&mut cmd, &spec)?;
        cmd.current_dir(&spec.cwd)
            .env_clear()
            .envs(env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        process_tree::prepare_suspended(&mut cmd);
        let mut child = cmd.spawn().map_err(E::Io)?;
        let mut guard = match process_tree::attach_suspended(&child) {
            Ok(guard) => guard,
            Err(err) => {
                process_tree::kill_unattached(&mut child);
                return Err(err);
            }
        };
        let identity = match OsProcessIdentityVerifier::new().capture(child.id()) {
            Ok(identity) => identity,
            Err(err) => {
                process_tree::kill(&mut child, &mut guard);
                return Err(err);
            }
        };
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            process_tree::kill(&mut child, &mut guard);
            return Err(E::Io(std::io::Error::other("missing child stdio pipes")));
        };
        Ok(Box::new(OsProcessExec {
            child,
            guard,
            identity,
            stdin: Some(stdin),
            stdout: Some(stdout),
            stderr: Some(stderr),
            activated: false,
            exited: None,
            resume_pending: true,
        }))
    }
}

struct OsProcessExec {
    child: Child,
    guard: TreeGuard,
    identity: OsIdentityToken,
    stdin: Option<ChildStdin>,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    activated: bool,
    exited: Option<ExitFacts>,
    resume_pending: bool,
}

impl RunningExec for OsProcessExec {
    fn identity(&self) -> Result<ExecIdentity> {
        Ok(ExecIdentity {
            pid: self.identity.os_pid,
        })
    }

    fn identity_token(&self) -> Result<Option<OsIdentityToken>> {
        Ok(Some(self.identity.clone()))
    }

    fn activate(&mut self) -> Result<ExecStreams> {
        if self.exited.is_some() {
            return Err(E::Conflict("process already exited".into()));
        }
        if self.activated {
            return Err(E::Conflict("process streams already activated".into()));
        }
        if self.resume_pending {
            if let Err(err) = process_tree::resume(&self.child) {
                process_tree::kill(&mut self.child, &mut self.guard);
                self.stdin.take();
                self.stdout.take();
                self.stderr.take();
                return Err(err);
            }
            self.resume_pending = false;
        }
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (self.stdin.take(), self.stdout.take(), self.stderr.take())
        else {
            return Err(E::Io(std::io::Error::other(
                "child stdio pipes unavailable",
            )));
        };
        self.activated = true;
        Ok(ExecStreams {
            stdin: Some(Box::new(stdin) as Box<dyn Write + Send>),
            stdout: Box::new(stdout),
            stderr: Box::new(stderr),
        })
    }

    fn try_wait(&mut self) -> Result<Option<ExitFacts>> {
        if let Some(facts) = &self.exited {
            return Ok(Some(facts.clone()));
        }
        if let Some(status) = self.child.try_wait().map_err(E::Io)? {
            let facts = ExitFacts {
                exit_code: status.code(),
                success: status.success(),
            };
            process_tree::finish_group(&mut self.guard).map_err(std::io::Error::other)?;
            self.exited = Some(facts.clone());
            return Ok(Some(facts));
        }
        Ok(None)
    }

    fn terminate_and_wait(&mut self) -> Result<ExitFacts> {
        process_tree::finish_group(&mut self.guard).map_err(std::io::Error::other)?;
        if let Some(facts) = &self.exited {
            return Ok(facts.clone());
        }
        let status = self.child.wait().map_err(E::Io)?;
        let facts = ExitFacts {
            exit_code: status.code(),
            success: status.success(),
        };
        self.exited = Some(facts.clone());
        self.stdin.take();
        self.stdout.take();
        self.stderr.take();
        Ok(facts)
    }
}

impl Drop for OsProcessExec {
    fn drop(&mut self) {
        if self.exited.is_none() {
            process_tree::kill(&mut self.child, &mut self.guard);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, ffi::OsString, path::PathBuf};

    fn spec() -> SpawnSpec {
        SpawnSpec {
            program: PathBuf::from("irrelevant"),
            argv: Vec::new(),
            cwd: PathBuf::from("."),
            env: Vec::new(),
            extra_env: Vec::new(),
            proc_token: Some("lbp_secret".into()),
            process_id: "proc-1".into(),
            raw_tail: None,
            same_package_dir: None,
        }
    }

    fn env_value(env: &BTreeMap<OsString, OsString>, key: &str) -> Option<String> {
        env.get(&OsString::from(key))
            .and_then(|value| value.to_str())
            .map(str::to_owned)
    }

    #[test]
    fn env_whitelist_injects_token_and_process_id_last_and_rejects_reserved() {
        let mut input = spec();
        input.env = vec![
            ("LOCKBAY_API_URL".into(), "http://127.0.0.1:1".into()),
            ("LOCKBAY_PROCESS_ID".into(), "spoofed".into()),
        ];
        input.extra_env = vec![("LOCKBAY_CONTEXT_MODE".into(), "fresh".into())];
        let env = build_process_env(&input).unwrap_or_else(|e| panic!("env failed: {e}"));
        assert_eq!(
            env_value(&env, "LOCKBAY_API_URL").as_deref(),
            Some("http://127.0.0.1:1")
        );
        assert_eq!(
            env_value(&env, "LOCKBAY_CONTEXT_MODE").as_deref(),
            Some("fresh")
        );
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        input.same_package_dir = Some(dir.path().to_path_buf());
        let env = build_process_env(&input).unwrap_or_else(|e| panic!("env failed: {e}"));
        let path = env_value(&env, "PATH")
            .or_else(|| env_value(&env, "Path"))
            .unwrap_or_else(|| panic!("missing PATH"));
        assert_eq!(
            std::env::split_paths(&path).next(),
            Some(dir.path().to_path_buf())
        );
        let mut bad_dir = spec();
        bad_dir.same_package_dir = Some(PathBuf::from("relative/dir"));
        assert!(build_process_env(&bad_dir).is_err());
        let mut escape = spec();
        escape.same_package_dir = Some(PathBuf::from("/tmp/../escape"));
        assert!(build_process_env(&escape).is_err());
        assert_eq!(
            env_value(&env, "LOCKBAY_PROC_TOKEN").as_deref(),
            Some("lbp_secret")
        );
        assert_eq!(
            env_value(&env, "LOCKBAY_PROCESS_ID").as_deref(),
            Some("proc-1")
        );
        assert_eq!(env_value(&env, "LOCKBAY_TOKEN"), None);

        let mut reserved = spec();
        reserved.extra_env = vec![("LOCKBAY_PROC_TOKEN".into(), "evil".into())];
        assert!(build_process_env(&reserved).is_err());
        let mut nul_value = spec();
        nul_value.extra_env = vec![("SAFE_KEY".into(), "bad\0value".into())];
        assert!(build_process_env(&nul_value).is_err());
        let mut bad_key = spec();
        bad_key.env = vec![("BAD=KEY".into(), "x".into())];
        assert!(build_process_env(&bad_key).is_err());
        let mut bad_tail = spec();
        bad_tail.raw_tail = Some("/c \"x\"\n".into());
        assert!(apply_command(&mut Command::new("x"), &bad_tail).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn natural_exit_reclaims_job_before_drop() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        use std::{
            io::{BufRead, BufReader, Read},
            os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
            sync::mpsc,
            thread,
            time::Duration,
        };
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
        };

        fn open(pid: u32) -> std::io::Result<OwnedHandle> {
            let raw = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
            if raw.is_null() {
                return Err(std::io::Error::last_os_error());
            }
            Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
        }

        let dir = tempfile::tempdir()?;
        std::fs::write(
            dir.path().join("leader.py"),
            r#"import subprocess, sys
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(20)'])
print(child.pid)
sys.stdin.readline()
"#,
        )?;
        for poll_first in [true, false] {
            let mut input = spec();
            input.program = crate::discovery::find_executable("python")
                .or_else(|| crate::discovery::find_executable("python3"))
                .ok_or("python not found")?;
            input.cwd = dir.path().to_owned();
            input.argv = vec!["-u".into(), "leader.py".into()];
            let mut exec = OsProcessRunner.spawn(input)?;
            let leader = open(exec.identity()?.pid)?;
            let mut streams = exec.activate()?;
            let mut stdout = BufReader::new(streams.stdout);
            let mut line = String::new();
            stdout.read_line(&mut line)?;
            let descendant = open(line.trim().parse()?)?;
            let (tx, rx) = mpsc::channel();
            let reader = thread::spawn(move || tx.send(stdout.read(&mut [0])));
            drop(streams.stdin.take());
            assert_eq!(
                unsafe { WaitForSingleObject(leader.as_raw_handle(), 5000) },
                0
            );
            assert!(rx.try_recv().is_err(), "descendant should hold stdout open");
            let facts = if poll_first {
                exec.try_wait()?.ok_or("leader should have exited")?
            } else {
                exec.terminate_and_wait()?
            };
            assert!(facts.success);
            assert_eq!(
                unsafe { WaitForSingleObject(descendant.as_raw_handle(), 0) },
                0
            );
            assert_eq!(rx.recv_timeout(Duration::from_secs(2))??, 0);
            assert_eq!(exec.terminate_and_wait()?, facts);
            assert_eq!(exec.try_wait()?, Some(facts));
            assert!(reader.join().is_ok_and(|r| r.is_ok()));
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn natural_exit_closes_descendant_pipe() -> Result<()> {
        use std::{io::Read, time::Duration};
        let mut input = spec();
        input.program = "/bin/sh".into();
        input.argv = vec!["-c".into(), "sleep 15 & read line".into()];
        let mut exec = OsProcessRunner.spawn(input)?;
        let mut streams = exec.activate()?;
        drop(streams.stdin.take());
        let (tx, rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || tx.send(streams.stdout.read(&mut [0])));
        for _ in 0..200 {
            if exec.try_wait()?.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2))
                .map_err(std::io::Error::other)??,
            0
        );
        assert!(reader.join().is_ok_and(|r| r.is_ok()));
        Ok(())
    }

    #[test]
    fn os_runner_identity_activate_and_unactivated_reclaim() {
        let exe = std::env::current_exe().unwrap_or_else(|e| panic!("{e}"));
        let cwd = std::env::current_dir().unwrap_or_else(|e| panic!("{e}"));
        let mut input = spec();
        input.program = exe;
        input.argv = vec!["--list".into()];
        input.cwd = cwd;
        let runner = OsProcessRunner;
        let mut exec = runner
            .spawn(input)
            .unwrap_or_else(|e| panic!("spawn failed: {e}"));
        let identity = exec.identity().unwrap_or_else(|e| panic!("{e}"));
        assert!(identity.pid > 0);
        let token = exec
            .identity_token()
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("missing identity token"));
        assert_eq!(token.os_pid, identity.pid);
        assert_eq!(
            token.pid_start_token,
            token.platform_fingerprint.derived_start_token()
        );
        assert!(token.platform_fingerprint.well_formed());
        assert_eq!(
            token.platform_fingerprint.os_name(),
            if cfg!(windows) { "windows" } else { "linux" }
        );
        let facts = exec
            .terminate_and_wait()
            .unwrap_or_else(|e| panic!("terminate failed: {e}"));
        assert!(exec.activate().is_err(), "reclaimed exec must not activate");
        let again = exec
            .terminate_and_wait()
            .unwrap_or_else(|e| panic!("repeat terminate failed: {e}"));
        assert_eq!(facts, again);

        let exe = std::env::current_exe().unwrap_or_else(|e| panic!("{e}"));
        let cwd = std::env::current_dir().unwrap_or_else(|e| panic!("{e}"));
        let mut second = spec();
        second.program = exe;
        second.argv = vec!["--list".into()];
        second.cwd = cwd;
        let mut exec = runner
            .spawn(second)
            .unwrap_or_else(|e| panic!("second spawn failed: {e}"));
        let streams = exec.activate().unwrap_or_else(|e| panic!("{e}"));
        assert!(streams.stdin.is_some());
        assert!(exec.activate().is_err(), "double activation must fail");
        let waited = exec.try_wait().unwrap_or_else(|e| panic!("{e}"));
        if waited.is_none() {
            let _ = exec.terminate_and_wait().unwrap_or_else(|e| panic!("{e}"));
        } else {
            let _ = exec.try_wait().unwrap_or_else(|e| panic!("{e}"));
        }
    }
}
