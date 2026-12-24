use super::{
    drivers::{self, AgentDriver, LaunchInput},
    exec_lifecycle::{
        ExecTarget, begin_exec, commit_exec, fail_and_rollback, rollback_failed_launch,
    },
    provider,
    runner::{ExecIdentity, ExecStreams, ExecutionRunner, RunningExec, SpawnSpec},
    service::KernelInner,
    token::NewTokenClaims,
};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::{CapMask, ExecKey, GoalId, ProcessId};
use lockbay_store::ProcessExecState;
use std::{path::Path, sync::Arc};

/// 单次执行启动参数：Driver 计划输入、cwd、令牌与编排器环境白名单。
pub(super) struct LaunchArgs<'a> {
    pub input: LaunchInput,
    pub goal_id: &'a GoalId,
    pub process_id: &'a ProcessId,
    pub cwd: &'a Path,
    pub generation: u32,
    pub exec_seq: u64,
    pub depth: u32,
    pub env: Vec<(String, String)>,
    pub workspace_id: &'a str,
    pub db_path: &'a Path,
}

/// 已启动并激活的执行实例：保留 Driver/ExecKey/执行目标供退出收尾与独占 OutputPipeline 使用。
pub(super) struct LaunchedExec {
    pub exec: Box<dyn RunningExec>,
    pub streams: ExecStreams,
    pub identity: ExecIdentity,
    pub driver: Arc<dyn AgentDriver>,
    pub exec_key: ExecKey,
    pub target: ExecTarget,
}

/// 已登记并提交身份、尚未 `activate()` 的执行实例；供 Root/Child 在激活前完成各自登记。
pub(super) struct PreparedExec {
    pub exec: Box<dyn RunningExec>,
    pub identity: ExecIdentity,
    pub driver: Arc<dyn AgentDriver>,
    pub exec_key: ExecKey,
    pub target: ExecTarget,
}

pub(super) fn abort_exec(exec: &mut Box<dyn RunningExec>, err: E) -> E {
    match exec.terminate_and_wait() {
        Ok(_) => err,
        Err(cleanup) => E::Conflict(format!("{err}; rollback failed: {cleanup}")),
    }
}

pub(super) fn exec_target(args: &LaunchArgs<'_>) -> ExecTarget {
    ExecTarget {
        workspace_id: args.workspace_id.to_owned(),
        db_path: args.db_path.to_path_buf(),
        process_id: args.process_id.clone(),
        generation: args.generation,
        exec_seq: args.exec_seq,
    }
}

/// 统一启动序列：`begin -> spawn -> 身份绑定 -> commit -> activate`，任一步失败立即回收并回滚记录。
pub(super) fn launch_exec(
    inner: &Arc<KernelInner>,
    runner: &dyn ExecutionRunner,
    args: LaunchArgs<'_>,
    register: impl FnOnce(&ExecIdentity) -> Result<()>,
) -> Result<LaunchedExec> {
    let driver = drivers::driver_for(&args.input.preset_id)?;
    launch_with_driver(inner, runner, driver, args, register)
}

fn rollback_launch_error(inner: &KernelInner, target: &ExecTarget, err: E) -> E {
    inner.tokens.revoke_process(&target.process_id);
    match rollback_failed_launch(inner, target, ProcessExecState::Terminated) {
        Ok(()) => err,
        Err(cleanup) => E::Conflict(format!("{err}; exec record rollback failed: {cleanup}")),
    }
}

fn fail_launch_error(
    inner: &KernelInner,
    target: &ExecTarget,
    exec: &mut dyn RunningExec,
    err: E,
) -> E {
    inner.tokens.revoke_process(&target.process_id);
    fail_and_rollback(inner, target, exec, err)
}

/// 统一启动准备序列：`begin -> 令牌签发 -> spawn -> 身份绑定 -> register -> commit`，任一步失败立即回收回滚。
pub(super) fn prepare_launch(
    inner: &Arc<KernelInner>,
    runner: &dyn ExecutionRunner,
    driver: Arc<dyn AgentDriver>,
    args: LaunchArgs<'_>,
    register: impl FnOnce(&ExecIdentity) -> Result<()>,
) -> Result<PreparedExec> {
    let plan = driver.plan(&args.input)?;
    let exec_key = ExecKey::new(
        args.goal_id.clone(),
        args.process_id.clone(),
        args.generation,
        args.exec_seq,
    );
    let target = exec_target(&args);
    begin_exec(inner, &target)?;
    let proc_token = match inner.tokens.issue(NewTokenClaims {
        workspace_id: args.workspace_id.to_owned(),
        goal_id: args.goal_id.clone(),
        process_id: args.process_id.clone(),
        kind: args.input.role,
        cap_mask: CapMask::for_kind(args.input.role),
        depth: args.depth,
        generation: args.generation,
        exec_seq: args.exec_seq,
    }) {
        Ok(token) => token,
        Err(err) => {
            return Err(rollback_launch_error(
                inner,
                &target,
                E::Invalid(err.to_string()),
            ));
        }
    };
    let mut spec = SpawnSpec::from_plan(
        &plan,
        args.cwd.to_path_buf(),
        Some(proc_token.expose().clone()),
        args.process_id.to_string(),
    );
    spec.env = args.env;
    spec.same_package_dir = provider::same_package_dir();
    let mut exec = match runner.spawn(spec) {
        Ok(exec) => exec,
        Err(err) => return Err(rollback_launch_error(inner, &target, err)),
    };
    let identity = match exec.identity() {
        Ok(identity) => identity,
        Err(err) => return Err(fail_launch_error(inner, &target, exec.as_mut(), err)),
    };
    let token = match exec.identity_token() {
        Ok(Some(token)) if token.os_pid == identity.pid => token,
        Ok(Some(_)) => {
            let err = E::Conflict("runner identity token does not match pid".into());
            return Err(fail_launch_error(inner, &target, exec.as_mut(), err));
        }
        Ok(None) => {
            let err = E::Conflict("runner did not provide OS identity token".into());
            return Err(fail_launch_error(inner, &target, exec.as_mut(), err));
        }
        Err(err) => return Err(fail_launch_error(inner, &target, exec.as_mut(), err)),
    };
    if let Err(err) = register(&identity) {
        return Err(fail_launch_error(inner, &target, exec.as_mut(), err));
    }
    if let Err(err) = commit_exec(inner, &target, &token) {
        return Err(fail_launch_error(inner, &target, exec.as_mut(), err));
    }
    Ok(PreparedExec {
        exec,
        identity,
        driver,
        exec_key,
        target,
    })
}

/// 激活已准备执行；失败同样立即回收并回滚执行记录。
pub(super) fn activate_prepared(
    inner: &Arc<KernelInner>,
    prepared: PreparedExec,
) -> Result<LaunchedExec> {
    let PreparedExec {
        mut exec,
        identity,
        driver,
        exec_key,
        target,
    } = prepared;
    let streams = match exec.activate() {
        Ok(streams) => streams,
        Err(err) => return Err(fail_launch_error(inner, &target, exec.as_mut(), err)),
    };
    Ok(LaunchedExec {
        exec,
        streams,
        identity,
        driver,
        exec_key,
        target,
    })
}

/// 注入式启动入口：测试可注入 MockDriver 与 InMemoryRunner，序列与生产完全一致。
pub(super) fn launch_with_driver(
    inner: &Arc<KernelInner>,
    runner: &dyn ExecutionRunner,
    driver: Arc<dyn AgentDriver>,
    args: LaunchArgs<'_>,
    register: impl FnOnce(&ExecIdentity) -> Result<()>,
) -> Result<LaunchedExec> {
    let prepared = prepare_launch(inner, runner, driver, args, register)?;
    activate_prepared(inner, prepared)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        runner::in_memory::{InMemoryRunner, MockDriver},
        service::AgentOsKernel,
    };
    use lockbay_core::{IsolationMode, PermissionMode, ProcessKind};
    use std::path::PathBuf;

    fn args<'a>(goal_id: &'a GoalId, process_id: &'a ProcessId) -> LaunchArgs<'a> {
        LaunchArgs {
            input: LaunchInput {
                preset_id: "claude".into(),
                repo_root: PathBuf::from("."),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: None,
                permission: PermissionMode::Auto,
                role: ProcessKind::Root,
                isolation: IsolationMode::SharedReadWrite,
                session_id: None,
                extra_env: Vec::new(),
            },
            goal_id,
            process_id,
            cwd: Path::new("."),
            generation: 1,
            exec_seq: 1,
            depth: 0,
            env: Vec::new(),
            workspace_id: "ws-exec-launch",
            db_path: Path::new("unused"),
        }
    }

    fn setup() -> (tempfile::TempDir, AgentOsKernel, PathBuf) {
        let temp = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let db = temp.path().join("board.db");
        drop(lockbay_store::Blackboard::new(&db).unwrap_or_else(|e| panic!("create board: {e}")));
        let kernel = AgentOsKernel::new(temp.path().join("data"), 0, None);
        kernel.inner.force_reconciled_for_test("ws-exec-launch", 1);
        (temp, kernel, db)
    }

    #[test]
    fn failed_identity_registration_terminates_unactivated_exec() {
        let (_temp, kernel, db) = setup();
        let runner = InMemoryRunner::new();
        let driver: Arc<dyn AgentDriver> = Arc::new(MockDriver::new());
        let goal_id: GoalId = "goal-rollback1".parse().unwrap_or_else(|e| panic!("{e}"));
        let process_id: ProcessId = "proc-rollback1".parse().unwrap_or_else(|e| panic!("{e}"));
        let mut a = args(&goal_id, &process_id);
        a.db_path = &db;
        let result = launch_with_driver(&kernel.inner, &runner, driver, a, |_identity| {
            Err(E::Conflict("registration failed".into()))
        });
        assert!(result.is_err());
        assert_eq!(runner.spawned_count(), 1);
        assert_eq!(runner.active_count(), 0);
        assert_eq!(runner.terminated_count(), 1);
        let board = lockbay_store::Blackboard::read_snapshot(&db)
            .unwrap_or_else(|e| panic!("read board: {e}"));
        let rec = board
            .get_process_exec(&lockbay_store::ExecRecordKey {
                process_id: process_id.to_string(),
                generation: 1,
                exec_seq: 1,
            })
            .unwrap_or_else(|e| panic!("get exec: {e}"))
            .unwrap_or_else(|| panic!("missing exec record"));
        assert_eq!(rec.state, ProcessExecState::Terminated);
        assert!(
            kernel
                .inner
                .trusted_execs
                .list_workspace_records("ws-exec-launch")
                .unwrap_or_else(|e| panic!("{e}"))
                .is_empty()
        );
    }

    #[test]
    fn successful_launch_registers_identity_and_activates_streams() {
        let (_temp, kernel, db) = setup();
        let runner = InMemoryRunner::new();
        let driver: Arc<dyn AgentDriver> = Arc::new(MockDriver::new());
        let goal_id: GoalId = "goal-launch01".parse().unwrap_or_else(|e| panic!("{e}"));
        let process_id: ProcessId = "proc-launch01".parse().unwrap_or_else(|e| panic!("{e}"));
        let mut seen = None;
        let mut a = args(&goal_id, &process_id);
        a.db_path = &db;
        let launched = launch_with_driver(&kernel.inner, &runner, driver, a, |identity| {
            seen = Some(identity.clone());
            Ok(())
        })
        .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(seen, Some(launched.identity.clone()));
        assert_eq!(launched.exec_key.generation, 1);
        assert_eq!(runner.active_count(), 1);
        let board = lockbay_store::Blackboard::read_snapshot(&db)
            .unwrap_or_else(|e| panic!("read board: {e}"));
        let rec = board
            .get_process_exec(&lockbay_store::ExecRecordKey {
                process_id: process_id.to_string(),
                generation: 1,
                exec_seq: 1,
            })
            .unwrap_or_else(|e| panic!("get exec: {e}"))
            .unwrap_or_else(|| panic!("missing exec record"));
        assert_eq!(rec.state, ProcessExecState::Active);
        assert!(rec.os_pid.is_some() && rec.pid_start_token.is_some());
        let trusted = kernel
            .inner
            .trusted_execs
            .list_workspace_records("ws-exec-launch")
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(trusted.len(), 1);
        assert_eq!(trusted[0].workspace_lease_gen, 1);
    }

    use crate::kernel::runner::{ExitFacts, OsIdentityToken, PlatformFingerprint};
    use lockbay_store::ExecRecordKey;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ScriptedRunner {
        mode: &'static str,
        terminated: Arc<AtomicUsize>,
    }

    struct ScriptedExec {
        mode: &'static str,
        terminated: Arc<AtomicUsize>,
        exited: bool,
    }

    impl ExecutionRunner for ScriptedRunner {
        fn spawn(&self, _spec: SpawnSpec) -> Result<Box<dyn RunningExec>> {
            if self.mode == "spawn_fail" {
                return Err(E::Io(std::io::Error::other("spawn failed")));
            }
            Ok(Box::new(ScriptedExec {
                mode: self.mode,
                terminated: Arc::clone(&self.terminated),
                exited: false,
            }))
        }
    }

    impl RunningExec for ScriptedExec {
        fn identity(&self) -> Result<ExecIdentity> {
            Ok(ExecIdentity { pid: 9001 })
        }

        fn identity_token(&self) -> Result<Option<OsIdentityToken>> {
            if self.mode == "missing_token" {
                return Ok(None);
            }
            let fingerprint = if cfg!(windows) {
                PlatformFingerprint::Windows {
                    creation_time_ticks: "133000000000000001".into(),
                }
            } else {
                PlatformFingerprint::Linux {
                    boot_id: "boot-test".into(),
                    pid_ns: "pid:[4026531836]".into(),
                    start_time_ticks: "42".into(),
                }
            };
            Ok(Some(OsIdentityToken::new(9001, fingerprint)))
        }

        fn activate(&mut self) -> Result<ExecStreams> {
            if self.mode == "activate_fail" {
                return Err(E::Conflict("activate failed".into()));
            }
            Ok(ExecStreams {
                stdin: Some(Box::new(std::io::sink())),
                stdout: Box::new(std::io::Cursor::new(Vec::new())),
                stderr: Box::new(std::io::Cursor::new(Vec::new())),
            })
        }

        fn try_wait(&mut self) -> Result<Option<ExitFacts>> {
            if self.exited {
                Ok(Some(ExitFacts {
                    exit_code: Some(0),
                    success: true,
                }))
            } else {
                Ok(None)
            }
        }

        fn terminate_and_wait(&mut self) -> Result<ExitFacts> {
            if !self.exited {
                self.exited = true;
                self.terminated.fetch_add(1, Ordering::SeqCst);
            }
            Ok(ExitFacts {
                exit_code: Some(1),
                success: false,
            })
        }
    }

    fn snapshot_rollback(
        kernel: &AgentOsKernel,
        db: &std::path::Path,
        process_id: &ProcessId,
        terminated: &AtomicUsize,
        expected_terminations: usize,
    ) {
        assert_eq!(terminated.load(Ordering::SeqCst), expected_terminations);
        let board = lockbay_store::Blackboard::read_snapshot(db)
            .unwrap_or_else(|e| panic!("read board: {e}"));
        let rec = board
            .get_process_exec(&ExecRecordKey {
                process_id: process_id.to_string(),
                generation: 1,
                exec_seq: 1,
            })
            .unwrap_or_else(|e| panic!("get exec: {e}"))
            .unwrap_or_else(|| panic!("missing exec record"));
        assert_eq!(rec.state, ProcessExecState::Terminated);
        assert!(
            kernel
                .inner
                .trusted_execs
                .list_workspace_records("ws-exec-launch")
                .unwrap_or_else(|e| panic!("{e}"))
                .is_empty()
        );
        assert!(
            kernel
                .inner
                .live_exec_keys()
                .unwrap_or_else(|e| panic!("{e}"))
                .is_empty()
        );
    }

    fn run_failure(mode: &'static str, drop_lease: bool) {
        let (_temp, kernel, db) = setup();
        if drop_lease {
            kernel.inner.clear_workspace_lease("ws-exec-launch");
        }
        let terminated = Arc::new(AtomicUsize::new(0));
        let runner = ScriptedRunner {
            mode,
            terminated: Arc::clone(&terminated),
        };
        let driver: Arc<dyn AgentDriver> = Arc::new(MockDriver::new());
        let goal_id: GoalId = "goal-failroll".parse().unwrap_or_else(|e| panic!("{e}"));
        let process_id: ProcessId = "proc-failroll".parse().unwrap_or_else(|e| panic!("{e}"));
        let mut a = args(&goal_id, &process_id);
        a.db_path = &db;
        let result = launch_with_driver(&kernel.inner, &runner, driver, a, |_identity| Ok(()));
        assert!(result.is_err(), "mode={mode} must fail");
        snapshot_rollback(
            &kernel,
            &db,
            &process_id,
            &terminated,
            usize::from(mode != "spawn_fail"),
        );
    }

    #[test]
    fn spawn_failure_rolls_back_launching_record_without_private_record() {
        run_failure("spawn_fail", false);
    }

    #[test]
    fn missing_identity_token_terminates_and_rolls_back() {
        run_failure("missing_token", false);
    }

    #[test]
    fn activation_failure_rolls_back_active_record_and_private_store() {
        run_failure("activate_fail", false);
    }

    #[test]
    fn commit_failure_without_active_lease_terminates_and_rolls_back() {
        run_failure("ok", true);
    }
}
