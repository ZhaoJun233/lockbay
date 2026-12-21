use lockbay_core::ProcessId;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::Path,
    sync::{LazyLock, Mutex},
};

const MAX_SEEN_KEYS: usize = 4096;
const MAX_SESSIONS: usize = 2048;

#[derive(Default)]
pub(super) struct SeenKeys {
    set: HashSet<String>,
    order: VecDeque<String>,
}

impl SeenKeys {
    pub(super) fn contains(&self, key: &str) -> bool {
        self.set.contains(key)
    }
    pub(super) fn insert(&mut self, key: String) -> bool {
        if self.set.contains(&key) {
            return false;
        }
        if self.order.len() >= MAX_SEEN_KEYS
            && let Some(old) = self.order.pop_front()
        {
            self.set.remove(&old);
        }
        self.set.insert(key.clone());
        self.order.push_back(key);
        true
    }
}

#[derive(Default)]
pub(super) struct ProcessUsageState {
    pub(super) seen: SeenKeys,
    pub(super) pending_tokens: i64,
    pub(super) claude_tokens_settled: bool,
    pub(super) residual: HashMap<String, i128>,
    pub(super) flush_seq: u64,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct SessionKey {
    db: String,
    proc_id: String,
}

impl SessionKey {
    fn new(db: &Path, proc_id: &ProcessId) -> Self {
        Self {
            db: db.to_string_lossy().into_owned(),
            proc_id: proc_id.as_str().to_owned(),
        }
    }
}

#[derive(Default)]
struct Registry {
    sessions: HashMap<SessionKey, ProcessUsageState>,
    order: VecDeque<SessionKey>,
}

static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(|| Mutex::new(Registry::default()));

pub(super) fn with_state<T>(
    db: &Path,
    proc_id: &ProcessId,
    f: impl FnOnce(&mut ProcessUsageState) -> T,
) -> T {
    let key = SessionKey::new(db, proc_id);
    let mut registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
    if !registry.sessions.contains_key(&key) {
        if registry.order.len() >= MAX_SESSIONS
            && let Some(old) = registry.order.pop_front()
        {
            registry.sessions.remove(&old);
        }
        registry.order.push_back(key.clone());
        registry
            .sessions
            .insert(key.clone(), ProcessUsageState::default());
    }
    let state = registry.sessions.entry(key).or_default();
    f(state)
}

pub(super) fn clear_state(db: &Path, proc_id: &ProcessId) {
    let key = SessionKey::new(db, proc_id);
    let mut registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
    registry.sessions.remove(&key);
    registry.order.retain(|item| item != &key);
}

pub(super) fn peek_state<T>(
    db: &Path,
    proc_id: &ProcessId,
    f: impl FnOnce(&ProcessUsageState) -> T,
) -> Option<T> {
    let key = SessionKey::new(db, proc_id);
    let registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
    registry.sessions.get(&key).map(f)
}
