use super::{Fixture, Test};
use crate::kernel::{
    PathScope, PolicyContext, PolicyGate, ProcessClaims,
    child_monitor::ChildMeta,
    child_proc::{ExecClock, LiveChild},
    exec_handle::{LiveRoot, RootExec, RootState},
    exec_lifecycle::ExecRecordGuard,
    exec_output::OutputPipeline,
    input_queue::StartupGate,
    monitor_io::OutputContext,
    root_guard::RootConfig,
    runner::in_memory::MockDriver,
    session_meta::ensure_creation_meta,
};
use lockbay_core::{CapMask, IsolationMode, ProcessKind};
use lockbay_store::NewProcess;
use std::sync::{Arc, Mutex, atomic::AtomicBool};

pub(super) struct Session {
    pub claims: ProcessClaims,
    pub ctx: OutputContext,
    pub driver: Arc<MockDriver>,
    pub pipeline: OutputPipeline,
}

impl Fixture {
    pub(super) fn root_config(&self) -> Test<RootConfig> {
        let policy_gate = PolicyGate::new(PolicyContext {
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            permission_mode: self.permission,
            isolation_mode: IsolationMode::SharedReadWrite,
            scope: PathScope::new(&self.repo, vec![])?,
        })?;
        Ok(RootConfig {
            workspace_id: self.ws.clone(),
            repo_root: self.repo.clone(),
            db_path: self.db.clone(),
            goal_id: self.goal.clone(),
            prompt: "test".into(),
            preset_id: "custom".into(),
            model_name: None,
            reasoning_effort: None,
            custom_cmd: None,
            isolation_mode: IsolationMode::SharedReadWrite,
            permission_mode: self.permission,
            skills_index_path: self.repo.join("skills.json"),
            max_turns: 4,
            context_threshold_pct: 80,
            terminals: Default::default(),
            policy_gate,
            max_exec_ms: None,
        })
    }

    pub(super) fn start_root(&self) -> Test<Session> {
        let process = self.process(self.root.as_str(), ProcessKind::Root)?;
        self.create_running(&process)?;
        self.register_root(&process, 1)
    }

    pub(super) fn register_root(&self, process: &NewProcess, seq: u64) -> Test<Session> {
        let cfg = self.root_config()?;
        ensure_creation_meta(&self.db, &self.goal, &self.root, &cfg)?;
        let driver = Arc::new(MockDriver::new());
        let (launched, claims) = self.launch(process, seq, driver.clone())?;
        let cancel = Arc::new(AtomicBool::new(false));
        let gate = StartupGate::new();
        let mut ctx = self.context(&claims);
        ctx.root_exec = Some((claims.generation, seq, gate.clone()));
        let live = LiveRoot {
            process_id: claims.process_id.clone(),
            generation: claims.generation,
            turns: 1,
            config: cfg,
            cancel: cancel.clone(),
            clock: ExecClock::start_running(),
            stdin: None,
            state: RootState::Running,
            exec_seq: seq,
            cwd: self.repo.clone(),
            single_turn: true,
            launcher: None,
            on_running: None,
            exec: Some(RootExec {
                exec_seq: seq,
                handle: launched.exec,
                cancel,
                record: ExecRecordGuard::new(&self.kernel.inner, launched.target),
            }),
        };
        let old = self
            .kernel
            .inner
            .roots
            .lock()
            .map_err(|_| "root lock")?
            .insert(self.goal.clone(), Arc::new(Mutex::new(live)));
        assert!(old.is_none());
        gate.commit();
        Ok(Session {
            claims,
            ctx,
            driver,
            pipeline: OutputPipeline::from_driver(launched.driver, launched.exec_key, None),
        })
    }

    pub(super) fn start_child(&self, id: &str, kind: ProcessKind) -> Test<(Session, ChildMeta)> {
        let process = self.process(id, kind)?;
        self.create_running(&process)?;
        let driver = Arc::new(MockDriver::new());
        let (launched, claims) = self.launch(&process, 1, driver.clone())?;
        let ctx = self.context(&claims);
        let meta = ChildMeta {
            workspace_id: self.ws.clone(),
            goal_id: self.goal.clone(),
            proc_id: process.process_id.clone(),
            kind,
            repo_root: self.repo.clone(),
            db_path: self.db.clone(),
            terminals: ctx.terminals.clone(),
            cancel: Arc::new(AtomicBool::new(false)),
            gate: StartupGate::new(),
        };
        let live = LiveChild {
            process_id: process.process_id.clone(),
            goal_id: self.goal.clone(),
            workspace_id: self.ws.clone(),
            db_path: self.db.clone(),
            cancel: meta.cancel.clone(),
            clock: ExecClock::start_running(),
            max_exec_ms: None,
            stdin: None,
            handle: launched.exec,
            record: ExecRecordGuard::new(&self.kernel.inner, launched.target),
        };
        self.kernel
            .inner
            .children
            .insert(process.process_id, Arc::new(Mutex::new(live)));
        meta.gate.commit();
        let session = Session {
            claims,
            ctx,
            driver,
            pipeline: OutputPipeline::from_driver(launched.driver, launched.exec_key, None),
        };
        Ok((session, meta))
    }

    fn context(&self, claims: &ProcessClaims) -> OutputContext {
        OutputContext {
            db_path: self.db.clone(),
            goal_id: self.goal.clone(),
            proc_id: claims.process_id.clone(),
            repo_root: self.repo.clone(),
            terminals: Default::default(),
            context_threshold_pct: 101,
            workspace_id: self.ws.clone(),
            process_log: None,
            root_exec: None,
        }
    }
}
