mod approval;
mod audit;
mod budget;
mod draft;
mod hook;
mod hub;
mod io;
mod launch;
mod lifecycle;
mod meter;
mod metering;
pub use metering::{MeterEvent, MeterStatus};
mod process_channel;
mod review;
mod risk;
mod rounds;
mod schedule_config;
mod scheduled_task;
mod scheduler;
mod scope;
mod screen;
mod wire;
mod worker;
use crate::{
    AgentSlot, Agents,
    artifacts::{ArtifactError as E, Result},
    pty::Size,
};
use chrono::Utc;
pub use hook::{CheckResult, HookDecision};
pub use hub::Subscription;
pub use io::PtyTimeout;
pub use lifecycle::StartContext;
use lockbay_core::{SafeId, TerminalLine};
pub use schedule_config::{ScheduleConfig, ScheduleState};
use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::AtomicBool,
        mpsc::{Sender, SyncSender},
    },
};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;
pub use wire::{Approval, Decision, Killed, Notice, Preset, Start};

pub type Notify = Arc<dyn Fn(Notice) + Send + Sync>;
type Completion = Arc<(Mutex<bool>, Condvar)>;
#[derive(Clone)]
pub struct Terminals(Arc<Shared>);
struct Shared {
    #[cfg(unix)]
    pty_owner: Option<PathBuf>,
    state: Mutex<State>,
    worktrees: Arc<tokio::sync::Mutex<()>>,
    board: Mutex<()>,
    closed: watch::Sender<bool>,
}
struct State {
    audit: crate::audit::Audit,
    slots: Agents,
    channels: HashMap<String, Channel>,
    runs: HashMap<String, Run>,
    pending: Vec<Pending>,
    pool: Option<scheduler::Pool>,
    draining: bool,
}
struct Channel {
    history: review::History,
    review: Option<review::History>,
    tx: broadcast::Sender<String>,
    size: Size,
    screen: screen::Screen,
    overlay: String,
    policy_visible: bool,
}
struct Run {
    budget: Option<budget::Clock>,
    token: Uuid,
    stop: Arc<AtomicBool>,
    done: Completion,
    notify: Notify,
    editor: TerminalLine,
    writer: Option<SyncSender<String>>,
    cwd: PathBuf,
    guard: bool,
    context_changed: bool,
    worktree: bool,
    task: Option<scope::TaskOwner>,
    hook_open: bool,
    stream: Option<scope::Transcript>,
    allowed: HashMap<String, Uuid>,
}
struct Pending {
    correlation: Uuid,
    request: Approval,
    notify: Notify,
    reply: Answer,
    when: std::time::Instant,
}
enum Answer {
    Worker(Sender<bool>),
    Hook(tokio::sync::oneshot::Sender<bool>),
    Input {
        line: String,
        rest: VecDeque<lockbay_core::Line>,
    },
}

pub enum TerminalAction<'a> {
    Input(&'a str),
    Resize { cols: u16, rows: u16 },
}
impl Default for Terminals {
    fn default() -> Self {
        Self::with_audit(Default::default())
    }
}
impl Terminals {
    /// For hosts whose own executable does not implement `--internal-pty-owner`.
    #[cfg(unix)]
    pub fn with_pty_owner(owner: PathBuf) -> Self {
        Self::new(Default::default(), Some(owner))
    }
    pub(crate) fn with_audit(audit: crate::audit::Audit) -> Self {
        Self::new(audit, None)
    }
    fn new(audit: crate::audit::Audit, _pty_owner: Option<PathBuf>) -> Self {
        Self(Arc::new(Shared {
            #[cfg(unix)]
            pty_owner: _pty_owner,
            state: Mutex::new(State {
                audit,
                slots: Agents::default(),
                channels: HashMap::new(),
                runs: HashMap::new(),
                pending: Vec::new(),
                pool: None,
                draining: false,
            }),
            worktrees: Arc::default(),
            board: Mutex::new(()),
            closed: watch::channel(false).0,
        }))
    }
}
impl Terminals {
    fn spawn_pty(
        &self,
        launch: &crate::pty::Launch,
        size: Size,
    ) -> std::io::Result<crate::pty::Spawned> {
        #[cfg(unix)]
        if let Some(owner) = &self.0.pty_owner {
            return crate::pty::Process::start_with_owner(launch, size, owner);
        }
        crate::pty::Process::start(launch, size)
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn snapshot(&self) -> Agents {
        self.state().slots.clone()
    }
    pub fn counts(&self) -> (usize, usize) {
        let s = self.state();
        (s.runs.len(), s.pending.len())
    }
    pub fn pending(&self) -> Vec<Approval> {
        self.state()
            .pending
            .iter()
            .map(|p| p.request.clone())
            .collect()
    }
    pub fn close(&self) {
        self.0.closed.send_replace(true);
        self.drain_pool(None);
    }
    pub fn is_closed(&self) -> bool {
        *self.0.closed.borrow()
    }
}
impl State {
    fn retired_pid(&mut self, id: &str, token: Uuid, pid: u32) {
        if let Some(run) = self.runs.get(id)
            && run.token == token
            && let Some(slot) = self
                .slots
                .agents
                .iter_mut()
                .find(|slot| slot.agent_id == id)
            && slot.pid == Some(pid)
        {
            slot.pid = None;
            (run.notify)(Notice::Slot(slot.clone()));
        }
    }
    fn slot(&mut self, slot: AgentSlot, notify: &Notify) {
        if let Some(old) = self
            .slots
            .agents
            .iter_mut()
            .find(|s| s.agent_id == slot.agent_id)
        {
            *old = slot.clone()
        } else {
            self.slots.agents.push(slot.clone())
        }
        notify(Notice::Slot(slot));
    }
    fn status(&mut self, id: &str, status: &'static str) {
        if let Some(r) = self.runs.get(id)
            && let Some(s) = self.slots.agents.iter_mut().find(|s| s.agent_id == id)
            && s.status != status
        {
            s.status = status;
            (r.notify)(Notice::Slot(s.clone()));
        }
    }
    fn live(&self, id: &str, token: Uuid) -> bool {
        self.runs
            .get(id)
            .is_some_and(|r| r.token == token && !r.stop.load(std::sync::atomic::Ordering::Acquire))
    }
}
#[cfg(unix)]
pub fn run_pty_owner() -> std::io::Result<i32> {
    crate::pty::host()
}
