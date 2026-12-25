use super::Test;
use crate::{
    artifacts::{ArtifactError, Result as KernelResult},
    kernel::{
        AgentOsKernel, ProcessClaims, ReconcileRunState, board_pool, control_events,
        drivers::LaunchInput,
        exec_launch::{LaunchArgs, LaunchedExec, launch_with_driver},
        gc_worktree::repo_workspace,
        handoff::state_only,
        runner::{
            ExecutionRunner, RunningExec, SpawnSpec,
            in_memory::{InMemoryRunner, MockDriver},
        },
    },
    tasks::logs::db_path,
};
use lockbay_core::{
    CapMask, ContextMode, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind,
    ProcessState,
};
use lockbay_store::{NewGoal, NewProcess, usage::Limits};
use std::{
    fs,
    path::PathBuf,
    sync::{Arc, mpsc},
};

#[derive(Clone)]
pub(super) struct Fixture {
    pub kernel: AgentOsKernel,
    pub runner: Arc<InMemoryRunner>,
    pub repo: PathBuf,
    pub db: PathBuf,
    pub ws: String,
    pub goal: GoalId,
    pub root: ProcessId,
    pub permission: PermissionMode,
    dir: Arc<tempfile::TempDir>,
}

// Capture only the token actually supplied to this execution by prepare_launch.
struct Capture<'a> {
    runner: &'a dyn ExecutionRunner,
    issued: mpsc::Sender<String>,
}

impl ExecutionRunner for Capture<'_> {
    fn spawn(&self, spec: SpawnSpec) -> KernelResult<Box<dyn RunningExec>> {
        let token = spec
            .proc_token
            .clone()
            .ok_or_else(|| ArtifactError::Invalid("missing process token".into()))?;
        self.issued
            .send(token)
            .map_err(|_| ArtifactError::Conflict("token receiver closed".into()))?;
        self.runner.spawn(spec)
    }
}

impl Fixture {
    pub(super) fn new(permission: PermissionMode, usage_limits: Limits) -> Test<Self> {
        let dir = tempfile::tempdir()?;
        let repo = dir.path().join("repo");
        fs::create_dir(&repo)?;
        let repo = dunce::canonicalize(repo)?;
        let ws = repo_workspace(&repo)?;
        let db = db_path(&repo)?;
        let runner = Arc::new(InMemoryRunner::new());
        let mut kernel = AgentOsKernel::new(dir.path().join("data"), 0, None);
        Arc::get_mut(&mut kernel.inner)
            .ok_or("shared fresh kernel")?
            .runner = runner.clone();
        assert_eq!(
            kernel.reconcile_workspace_once(&ws, 1, &repo)?,
            ReconcileRunState::Executed
        );
        let f = Self {
            kernel,
            runner,
            repo,
            db,
            ws,
            goal: "goal-matrix".parse()?,
            root: "proc-root".parse()?,
            permission,
            dir: Arc::new(dir),
        };
        f.create_goal(usage_limits)?;
        Ok(f)
    }

    pub(super) fn second_goal(&self) -> Test<Self> {
        let second = Self {
            goal: "goal-second".parse()?,
            root: "proc-root-second".parse()?,
            ..self.clone()
        };
        second.create_goal(Limits::default())?;
        Ok(second)
    }

    fn create_goal(&self, usage_limits: Limits) -> Test {
        let goal = NewGoal {
            goal_id: self.goal.clone(),
            workspace_id: self.ws.clone(),
            title: "matrix".into(),
            prompt: "test".into(),
            permission_mode: self.permission,
            isolation_mode: IsolationMode::SharedReadWrite,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits,
        };
        let mut board = self.board()?;
        control_events::create_goal(&self.kernel.inner, &mut board, &goal, None)?;
        Ok(())
    }

    pub(super) fn temp_root(&self) -> Test<PathBuf> {
        Ok(dunce::canonicalize(self.dir.path())?)
    }

    pub(super) fn board(&self) -> Test<board_pool::Lease> {
        Ok(self.kernel.inner.boards.checkout(&self.db)?)
    }

    pub(super) fn process(&self, id: &str, kind: ProcessKind) -> Test<NewProcess> {
        let child = kind != ProcessKind::Root;
        let isolation_mode = match kind {
            ProcessKind::Worker => IsolationMode::Worktree,
            ProcessKind::Root => IsolationMode::SharedReadWrite,
            _ => IsolationMode::SharedReadOnly,
        };
        Ok(NewProcess {
            process_id: id.parse()?,
            goal_id: self.goal.clone(),
            parent_id: child.then(|| self.root.clone()),
            kind,
            isolation_mode,
            context_mode: if kind == ProcessKind::Reviewer {
                ContextMode::Fresh
            } else {
                ContextMode::Persistent
            },
            cap_mask: CapMask::for_kind(kind),
            depth: u32::from(child),
            generation: 1,
            preset_id: "custom".into(),
            model_name: None,
            reasoning_effort: None,
            worktree_path: (kind == ProcessKind::Worker).then(|| {
                self.repo
                    .join(".lockbay/worktrees")
                    .join(id)
                    .display()
                    .to_string()
            }),
        })
    }

    pub(super) fn create_running(&self, process: &NewProcess) -> Test {
        let mut board = self.board()?;
        let inner = &self.kernel.inner;
        control_events::create_process(inner, &mut board, &self.ws, process)?;
        control_events::update_process_state(
            inner,
            &mut board,
            &self.ws,
            &process.process_id,
            &state_only(ProcessState::Running),
        )?;
        Ok(())
    }

    pub(super) fn launch(
        &self,
        process: &NewProcess,
        seq: u64,
        driver: Arc<MockDriver>,
    ) -> Test<(LaunchedExec, ProcessClaims)> {
        let inner = &self.kernel.inner;
        let (issued, rx) = mpsc::channel();
        let capture = Capture {
            runner: inner.runner.as_ref(),
            issued,
        };
        let args = LaunchArgs {
            input: LaunchInput {
                preset_id: process.preset_id.clone(),
                repo_root: self.repo.clone(),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: None,
                permission: self.permission,
                role: process.kind,
                isolation: process.isolation_mode,
                session_id: None,
                extra_env: vec![],
            },
            goal_id: &self.goal,
            process_id: &process.process_id,
            cwd: process
                .worktree_path
                .as_deref()
                .map(std::path::Path::new)
                .unwrap_or(&self.repo),
            generation: process.generation,
            exec_seq: seq,
            depth: process.depth,
            env: vec![],
            workspace_id: &self.ws,
            db_path: &self.db,
        };
        let launched = launch_with_driver(inner, &capture, driver, args, |_| {
            inner
                .coord
                .register_process(&process.process_id, &self.goal);
            Ok(())
        })?;
        let claims = inner.tokens.authenticate(&rx.try_recv()?)?;
        assert_eq!(claims.process_id, process.process_id);
        assert_eq!(
            (claims.generation, claims.exec_seq),
            (process.generation, seq)
        );
        Ok((launched, claims))
    }
}
