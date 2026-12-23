mod exec_records;
#[cfg(test)]
pub(crate) mod in_memory;
mod line_buffer;
#[cfg(test)]
mod mock_driver;
mod os_identity;
#[cfg(target_os = "linux")]
mod os_identity_linux;
#[cfg(windows)]
mod os_identity_win;
mod os_runner;
mod output_pipeline;
mod reconcile;
mod reconcile_execs;
mod reconcile_gate;
mod reconcile_lifecycle;
mod reconcile_orphans;
mod reconcile_types;
mod reconcile_worktree;
mod spawn_env;
mod spawn_platform;
#[cfg(unix)]
mod spawn_unix;
#[cfg(windows)]
mod spawn_win;

pub use exec_records::{ExecIdentityKey, TrustedExecRecord, TrustedExecStore, TrustedExecTarget};
pub use os_identity::{
    OsIdentityToken, OsProcessIdentityVerifier, PlatformFingerprint, ProcessIdentityVerifier,
    VerifyTerminateOutcome, parse_proc_stat_starttime,
};
pub use os_runner::OsProcessRunner;
pub(crate) use output_pipeline::finish_split;
pub use output_pipeline::{LogMirror, MAX_OUTPUT_LINE_BYTES, OutputPipeline, OutputStreamKind};
pub use reconcile::{
    ExecRecordLifecycle, FinishExecRecord, ReconcileAction, ReconcileContext, ReconcileDetail,
    ReconcileReport, ReconcileRunState, WorkspaceReconcileGate, reconcile_workspace_execs,
};

use crate::artifacts::Result;
use std::{
    io::{Read, Write},
    path::PathBuf,
};

/// 单次执行启动参数：程序/argv/cwd/env 均由编排器传入，Runner 不依赖 `KernelInner`。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpawnSpec {
    pub program: PathBuf,
    pub argv: Vec<String>,
    pub cwd: PathBuf,
    /// 在进程继承白名单之上追加的环境变量（由编排器提供）。
    pub env: Vec<(String, String)>,
    /// Driver 产出的受限额外环境变量（禁止覆盖保留键）。
    pub extra_env: Vec<(String, String)>,
    /// `LOCKBAY_PROC_TOKEN` 值；由 Runner 在最后注入。
    pub proc_token: Option<String>,
    /// `LOCKBAY_PROCESS_ID` 值；由 Runner 在最后注入。
    pub process_id: String,
    /// Windows `.cmd`/`.bat` 包装尾参数。
    pub raw_tail: Option<String>,
    /// 同包 CLI 目录（可信绝对路径）；非空时在 Runner 内并入 PATH 首位。
    pub same_package_dir: Option<PathBuf>,
}

impl SpawnSpec {
    /// 由 Driver 的 `LaunchPlan` 生成启动参数（编排器补齐 cwd、令牌与进程 ID）。
    pub fn from_plan(
        plan: &crate::kernel::drivers::LaunchPlan,
        cwd: PathBuf,
        proc_token: Option<String>,
        process_id: String,
    ) -> Self {
        Self {
            program: plan.program.clone(),
            argv: plan.argv.clone(),
            cwd,
            env: Vec::new(),
            extra_env: plan.extra_env.clone(),
            proc_token,
            process_id,
            raw_tail: plan.raw_tail.clone(),
            same_package_dir: None,
        }
    }
}

/// 已登记的执行身份（OS pid）；完整指纹经 `RunningExec::identity_token` 取得。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecIdentity {
    pub pid: u32,
}

/// 进程退出事实。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExitFacts {
    pub exit_code: Option<i32>,
    pub success: bool,
}

/// 激活后交出的管道句柄；绝不泄漏 `std::process::Child` / `ChildStdin`。
pub struct ExecStreams {
    pub stdin: Option<Box<dyn Write + Send>>,
    pub stdout: Box<dyn Read + Send>,
    pub stderr: Box<dyn Read + Send>,
}

/// 最小执行 Runner 端口：独占 OS 进程、环境白名单、管道与 Job/pgid 回收。
pub trait ExecutionRunner: Send + Sync {
    fn spawn(&self, spec: SpawnSpec) -> Result<Box<dyn RunningExec>>;
}

/// 单个运行中执行句柄；未 `activate()` 也必须可通过 `terminate_and_wait()` 回收。
pub trait RunningExec: Send {
    fn identity(&self) -> Result<ExecIdentity>;
    /// 采集到的权威 OS 身份令牌；不支持或模拟替身以外场景必须显式返回 `Ok(None)`。
    fn identity_token(&self) -> Result<Option<OsIdentityToken>> {
        Ok(None)
    }
    fn activate(&mut self) -> Result<ExecStreams>;
    fn try_wait(&mut self) -> Result<Option<ExitFacts>>;
    fn terminate_and_wait(&mut self) -> Result<ExitFacts>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::runner::in_memory::InMemoryRunner;

    fn spec() -> SpawnSpec {
        SpawnSpec {
            program: PathBuf::from("mock"),
            argv: vec!["--flag".into()],
            cwd: PathBuf::from("."),
            env: Vec::new(),
            extra_env: Vec::new(),
            proc_token: Some("lbp_test".into()),
            process_id: "proc-1".into(),
            raw_tail: None,
            same_package_dir: None,
        }
    }

    #[test]
    fn in_memory_runner_reclaims_unactivated_exec_once_and_blocks_reactivation() {
        let runner = InMemoryRunner::new();
        let mut exec = runner.spawn(spec()).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(runner.spawned_count(), 1);
        assert_eq!(runner.active_count(), 1);
        let identity = exec.identity().unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(identity.pid, 1000);
        let token = exec
            .identity_token()
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("in-memory identity token missing"));
        assert_eq!(token.os_pid, 1000);
        assert_eq!(
            token.pid_start_token,
            token.platform_fingerprint.derived_start_token()
        );
        let facts = exec.terminate_and_wait().unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(facts.exit_code, None);
        assert!(!facts.success);
        assert_eq!(runner.active_count(), 0);
        assert_eq!(runner.terminated_count(), 1);
        assert!(exec.activate().is_err(), "reclaimed exec must not activate");
        let again = exec.terminate_and_wait().unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(facts, again);
        assert_eq!(runner.terminated_count(), 1);
    }

    #[test]
    fn in_memory_runner_single_activation_and_empty_program_rejection() {
        let runner = InMemoryRunner::new();
        let mut exec = runner.spawn(spec()).unwrap_or_else(|e| panic!("{e}"));
        let streams = exec.activate().unwrap_or_else(|e| panic!("{e}"));
        assert!(streams.stdin.is_some());
        assert!(exec.activate().is_err(), "double activation must fail");
        assert!(exec.try_wait().unwrap_or_else(|e| panic!("{e}")).is_none());
        let mut empty = spec();
        empty.program = PathBuf::new();
        assert!(runner.spawn(empty).is_err());
        assert_eq!(runner.spawned_count(), 1);
    }
}
