use super::{
    drivers::{self, AgentDriver, LaunchInput},
    provider,
    runner::{ExecIdentity, ExecStreams, ExecutionRunner, RunningExec, SpawnSpec},
};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::{ExecKey, GoalId, ProcessId};
use std::{path::Path, sync::Arc};

/// 单次执行启动参数：Driver 计划输入、cwd、令牌与编排器环境白名单。
pub(super) struct LaunchArgs<'a> {
    pub input: LaunchInput,
    pub goal_id: &'a GoalId,
    pub process_id: &'a ProcessId,
    pub cwd: &'a Path,
    pub generation: u32,
    pub exec_seq: u64,
    pub proc_token: Option<String>,
    pub env: Vec<(String, String)>,
}

/// 已启动并激活的执行实例：保留 Driver/ExecKey 供独占 OutputPipeline 使用。
pub(super) struct LaunchedExec {
    pub exec: Box<dyn RunningExec>,
    pub streams: ExecStreams,
    pub identity: ExecIdentity,
    pub driver: Arc<dyn AgentDriver>,
    pub exec_key: ExecKey,
}

pub(super) fn abort_exec(exec: &mut Box<dyn RunningExec>, err: E) -> E {
    match exec.terminate_and_wait() {
        Ok(_) => err,
        Err(cleanup) => E::Conflict(format!("{err}; rollback failed: {cleanup}")),
    }
}

/// 统一启动序列：`driver.plan` -> `ExecutionRunner::spawn` -> 身份登记 -> `activate`。
/// 任何登记或激活失败都会在未激活状态下 `terminate_and_wait` 安全回滚。
pub(super) fn launch_exec(
    runner: &dyn ExecutionRunner,
    args: LaunchArgs<'_>,
    register: impl FnOnce(&ExecIdentity) -> Result<()>,
) -> Result<LaunchedExec> {
    let driver = drivers::driver_for(&args.input.preset_id)?;
    launch_with_driver(runner, driver, args, register)
}

/// 注入式启动入口：测试可注入 MockDriver 与 InMemoryRunner，序列与生产完全一致。
pub(super) fn launch_with_driver(
    runner: &dyn ExecutionRunner,
    driver: Arc<dyn AgentDriver>,
    args: LaunchArgs<'_>,
    register: impl FnOnce(&ExecIdentity) -> Result<()>,
) -> Result<LaunchedExec> {
    let plan = driver.plan(&args.input)?;
    let mut spec = SpawnSpec::from_plan(
        &plan,
        args.cwd.to_path_buf(),
        args.proc_token,
        args.process_id.to_string(),
    );
    spec.env = args.env;
    spec.same_package_dir = provider::same_package_dir();
    let mut exec = runner.spawn(spec)?;
    let identity = match exec.identity() {
        Ok(identity) => identity,
        Err(err) => return Err(abort_exec(&mut exec, err)),
    };
    if let Err(err) = register(&identity) {
        return Err(abort_exec(&mut exec, err));
    }
    let streams = match exec.activate() {
        Ok(streams) => streams,
        Err(err) => return Err(abort_exec(&mut exec, err)),
    };
    let exec_key = ExecKey::new(
        args.goal_id.clone(),
        args.process_id.clone(),
        args.generation,
        args.exec_seq,
    );
    Ok(LaunchedExec {
        exec,
        streams,
        identity,
        driver,
        exec_key,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::runner::in_memory::{InMemoryRunner, MockDriver};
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
            proc_token: Some("lbp_test".into()),
            env: Vec::new(),
        }
    }

    #[test]
    fn failed_identity_registration_terminates_unactivated_exec() {
        let runner = InMemoryRunner::new();
        let driver: Arc<dyn AgentDriver> = Arc::new(MockDriver::new());
        let goal_id: GoalId = "goal-rollback1".parse().unwrap_or_else(|e| panic!("{e}"));
        let process_id: ProcessId = "proc-rollback1".parse().unwrap_or_else(|e| panic!("{e}"));
        let result =
            launch_with_driver(&runner, driver, args(&goal_id, &process_id), |_identity| {
                Err(E::Conflict("registration failed".into()))
            });
        assert!(result.is_err());
        assert_eq!(runner.spawned_count(), 1);
        assert_eq!(runner.active_count(), 0);
        assert_eq!(runner.terminated_count(), 1);
    }

    #[test]
    fn successful_launch_registers_identity_and_activates_streams() {
        let runner = InMemoryRunner::new();
        let driver: Arc<dyn AgentDriver> = Arc::new(MockDriver::new());
        let goal_id: GoalId = "goal-launch01".parse().unwrap_or_else(|e| panic!("{e}"));
        let process_id: ProcessId = "proc-launch01".parse().unwrap_or_else(|e| panic!("{e}"));
        let mut seen = None;
        let launched =
            launch_with_driver(&runner, driver, args(&goal_id, &process_id), |identity| {
                seen = Some(identity.clone());
                Ok(())
            })
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(seen, Some(launched.identity.clone()));
        assert_eq!(launched.exec_key.generation, 1);
        assert_eq!(runner.active_count(), 1);
    }
}
