use super::{MonitorTarget, spawn_io_monitors};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::{
        drivers::LaunchInput,
        exec_handle::RootExec,
        exec_launch::{LaunchArgs, LaunchedExec, abort_exec, launch_exec},
        exec_lifecycle::ExecRecordGuard,
        input_queue::{InputQueue, StartupGate},
        model::build_root_env,
        root_guard::RootConfig,
        service::KernelInner,
        session_meta,
    },
};
use lockbay_core::{ProcessId, ProcessKind};
use lockbay_store::ProcessExecState;
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

pub(in crate::kernel) struct ExecBlueprint<'a> {
    pub inner: &'a Arc<KernelInner>,
    pub cfg: &'a RootConfig,
    pub proc_id: &'a ProcessId,
    pub cwd: &'a Path,
    pub generation: u32,
    pub exec_seq: u64,
    pub initial: &'a str,
}

pub(in crate::kernel) struct StartedExec {
    pub exec: RootExec,
    pub stdin: InputQueue,
    pub cancel: Arc<AtomicBool>,
    pub gate: StartupGate,
}

/// 通过 Driver 计划 + ExecutionRunner 启动 Root 执行，登记身份后激活并泵送 IO。
pub(in crate::kernel) fn spawn_exec_child(bp: &ExecBlueprint<'_>) -> Result<StartedExec> {
    let inner = bp.inner;
    let cfg = bp.cfg;
    inner.ensure_reconciled(&cfg.workspace_id)?;
    let resume_session = session_meta::provider_session_for(&cfg.db_path, &cfg.goal_id)
        .map_err(crate::tasks::map_board_err)?;
    let input = LaunchInput {
        preset_id: cfg.preset_id.clone(),
        repo_root: cfg.repo_root.clone(),
        model_name: cfg.model_name.clone(),
        reasoning_effort: cfg.reasoning_effort.clone(),
        custom_cmd: cfg.custom_cmd.clone(),
        permission: cfg.permission_mode,
        role: ProcessKind::Root,
        isolation: cfg.isolation_mode,
        session_id: resume_session,
        extra_env: Vec::new(),
    };
    let args = LaunchArgs {
        input,
        goal_id: &cfg.goal_id,
        process_id: bp.proc_id,
        cwd: bp.cwd,
        generation: bp.generation,
        exec_seq: bp.exec_seq,
        depth: 0,
        env: build_root_env(inner.api_port, cfg, bp.proc_id),
        workspace_id: &cfg.workspace_id,
        db_path: &cfg.db_path,
    };
    let launched = match launch_exec(inner, inner.runner.as_ref(), args, |identity| {
        if identity.pid == 0 {
            return Err(E::Conflict("invalid root process identity".into()));
        }
        inner.coord.register_process(bp.proc_id, &cfg.goal_id);
        Ok(())
    }) {
        Ok(launched) => launched,
        Err(err) => {
            inner.tokens.revoke_process(bp.proc_id);
            return Err(err);
        }
    };
    let LaunchedExec {
        mut exec,
        streams,
        driver,
        exec_key,
        identity,
        target,
    } = launched;
    let mut guard = ExecRecordGuard::new(inner, target);
    tracing::debug!(pid = identity.pid, "root execution registered and launched");
    let Some(stdin) = streams.stdin else {
        let err = abort_exec(
            &mut exec,
            E::Io(std::io::Error::other("missing root stdin pipe")),
        );
        guard.finish(ProcessExecState::Terminated);
        inner.tokens.revoke_process(bp.proc_id);
        return Err(err);
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let queue = InputQueue::start(stdin);
    let gate = StartupGate::new();
    spawn_io_monitors(
        inner,
        cfg,
        MonitorTarget {
            proc_id: bp.proc_id.clone(),
            generation: bp.generation,
            exec_seq: bp.exec_seq,
            cancel: Arc::clone(&cancel),
            stdout: streams.stdout,
            stderr: streams.stderr,
            driver,
            exec_key,
            gate: gate.clone(),
        },
    );
    if let Err(err) = queue.send_line(bp.initial) {
        let exited = exec.try_wait().is_ok_and(|facts| facts.is_some());
        if !exited {
            gate.abort();
            cancel.store(true, Ordering::Release);
            queue.close();
            let err = abort_exec(&mut exec, err);
            guard.finish(ProcessExecState::Terminated);
            inner.tokens.revoke_process(bp.proc_id);
            return Err(err);
        }
    }
    Ok(StartedExec {
        exec: RootExec {
            exec_seq: bp.exec_seq,
            handle: exec,
            cancel: Arc::clone(&cancel),
            record: guard,
        },
        stdin: queue,
        cancel,
        gate,
    })
}
