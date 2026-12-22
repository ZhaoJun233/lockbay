use super::{ExecIdentity, ExecStreams, ExecutionRunner, ExitFacts, RunningExec, SpawnSpec};
use crate::{
    artifacts::{ArtifactError as E, Result},
    git_exec::tree,
    kernel::provider,
};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    io::Write,
    path::{Component, Path},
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
        tree::prepare(&mut cmd);
        let mut child = cmd.spawn().map_err(E::Io)?;
        let mut guard = tree::attach(&child);
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            tree::kill(&mut child, &mut guard);
            return Err(E::Io(std::io::Error::other("missing child stdio pipes")));
        };
        Ok(Box::new(OsProcessExec {
            child,
            guard,
            stdin: Some(stdin),
            stdout: Some(stdout),
            stderr: Some(stderr),
            activated: false,
            exited: None,
        }))
    }
}

struct OsProcessExec {
    child: Child,
    guard: tree::Guard,
    stdin: Option<ChildStdin>,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    activated: bool,
    exited: Option<ExitFacts>,
}

impl RunningExec for OsProcessExec {
    fn identity(&self) -> Result<ExecIdentity> {
        Ok(ExecIdentity {
            pid: self.child.id(),
        })
    }

    fn activate(&mut self) -> Result<ExecStreams> {
        if self.exited.is_some() {
            return Err(E::Conflict("process already exited".into()));
        }
        if self.activated {
            return Err(E::Conflict("process streams already activated".into()));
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
            self.exited = Some(facts.clone());
            return Ok(Some(facts));
        }
        Ok(None)
    }

    fn terminate_and_wait(&mut self) -> Result<ExitFacts> {
        if let Some(facts) = &self.exited {
            return Ok(facts.clone());
        }
        tree::kill(&mut self.child, &mut self.guard);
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
            tree::kill(&mut self.child, &mut self.guard);
        }
    }
}

fn apply_command(cmd: &mut Command, spec: &SpawnSpec) -> Result<()> {
    if spec.argv.iter().any(|arg| {
        arg.bytes()
            .any(|byte| byte == 0 || byte == b'\r' || byte == b'\n')
    }) {
        return Err(E::Invalid(
            "process argument contains NUL or newline".into(),
        ));
    }
    if let Some(tail) = &spec.raw_tail
        && (tail.contains('\0') || tail.contains('\n') || tail.contains('\r'))
    {
        return Err(E::Invalid("raw_tail contains control characters".into()));
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        match &spec.raw_tail {
            Some(tail) => {
                cmd.raw_arg(tail);
            }
            None => {
                cmd.args(&spec.argv);
            }
        }
    }
    #[cfg(not(windows))]
    {
        if spec.raw_tail.is_some() {
            return Err(E::Invalid(
                "windows raw_tail is unsupported on this platform".into(),
            ));
        }
        cmd.args(&spec.argv);
    }
    Ok(())
}

/// 构造子进程环境：继承白名单 -> 编排器 env -> Driver extra_env（禁保留键）
/// -> 同包 PATH -> 最后注入 `LOCKBAY_PROC_TOKEN` 与 `LOCKBAY_PROCESS_ID`。
pub(crate) fn build_process_env(spec: &SpawnSpec) -> Result<BTreeMap<OsString, OsString>> {
    provider::validate_extra_env(&spec.extra_env)?;
    if spec.extra_env.iter().any(|(_, value)| value.contains('\0')) {
        return Err(E::Invalid("extra_env value contains NUL".into()));
    }
    let mut env = crate::child_env::inherited();
    env.retain(|key, _| !key.eq_ignore_ascii_case("LOCKBAY_TOKEN"));
    for (key, value) in &spec.env {
        if key.is_empty()
            || key.contains(['=', '\0'])
            || key.bytes().any(|byte| byte == b'\r' || byte == b'\n')
        {
            return Err(E::Invalid("Invalid spawn env key".into()));
        }
        if value.contains('\0') {
            return Err(E::Invalid("spawn env value contains NUL".into()));
        }
        env.insert(OsString::from(key), OsString::from(value));
    }
    provider::apply_extra_env(&mut env, &spec.extra_env);
    provider::inject_same_package_path(&mut env);
    if let Some(dir) = &spec.same_package_dir {
        prepend_package_dir(&mut env, dir)?;
    }
    if let Some(token) = &spec.proc_token {
        env.insert(
            OsString::from(crate::kernel::PROC_TOKEN_ENV),
            OsString::from(token),
        );
    }
    if !spec.process_id.is_empty() {
        env.insert(
            OsString::from("LOCKBAY_PROCESS_ID"),
            OsString::from(&spec.process_id),
        );
    }
    Ok(env)
}

fn prepend_package_dir(env: &mut BTreeMap<OsString, OsString>, dir: &Path) -> Result<()> {
    if !dir.is_absolute()
        || dir
            .components()
            .any(|part| matches!(part, Component::CurDir | Component::ParentDir))
    {
        return Err(E::Invalid(
            "same_package_dir must be a normalized absolute path".into(),
        ));
    }
    let key = env
        .keys()
        .find(|key| {
            key.to_str()
                .is_some_and(|text| text.eq_ignore_ascii_case("PATH"))
        })
        .cloned()
        .unwrap_or_else(|| OsString::from("PATH"));
    let existing = env.get(&key).cloned().unwrap_or_default();
    let mut entries = vec![dir.to_path_buf()];
    for entry in std::env::split_paths(&existing) {
        if entry.is_absolute() && entry != dir {
            entries.push(entry);
        }
    }
    let joined = std::env::join_paths(entries)
        .map_err(|err| E::Invalid(format!("invalid PATH entries: {err}")))?;
    env.insert(key, joined);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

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
        let mut env = build_process_env(&input).unwrap_or_else(|e| panic!("env failed: {e}"));
        let path = env_value(&env, "PATH")
            .or_else(|| env_value(&env, "Path"))
            .unwrap_or_else(|| panic!("missing PATH"));
        assert_eq!(
            std::env::split_paths(&path).next(),
            Some(dir.path().to_path_buf())
        );
        assert!(prepend_package_dir(&mut env, Path::new("relative/dir")).is_err());
        assert!(prepend_package_dir(&mut env, Path::new("/tmp/../escape")).is_err());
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
