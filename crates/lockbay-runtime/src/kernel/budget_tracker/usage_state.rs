use super::{usage_decimal::NANO_PER_MINOR, usage_raw_ledger::load_process_records};
use lockbay_core::{ProcessId, UsagePrecision};
use lockbay_store::BoardError;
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

/// 已成功落库的原始十进制读数，用于幂等重放与更正时的残差回退。
#[derive(Clone)]
pub(super) struct AppliedRawCost {
    pub(super) currency: String,
    pub(super) raw_nano: i128,
    pub(super) precision: UsagePrecision,
    pub(super) applied_minor: i64,
}

/// 暂存无费用 assistant 帧的 token，按 request_id 独立记录以便同 ID 补费用时精确消费。
#[derive(Clone)]
pub(super) struct PendingAssistant {
    pub(super) request_id: String,
    pub(super) tokens: i64,
    pub(super) precision: UsagePrecision,
}

#[derive(Default)]
pub(super) struct ProcessUsageState {
    pub(super) seen: SeenKeys,
    pub(super) pending: Vec<PendingAssistant>,
    pub(super) claude_tokens_settled: bool,
    pub(super) residual: HashMap<String, i128>,
    pub(super) applied_raw_costs: HashMap<String, AppliedRawCost>,
    pub(super) raw_ledger_hydrated: bool,
    pub(super) metering_failed: bool,
    pub(super) flush_seq: u64,
}

impl ProcessUsageState {
    /// 汇总全部待决暂存 token；任一暂存为估算则整体按估算上报。
    pub(super) fn pending_total(&self) -> Option<(i64, UsagePrecision)> {
        if self.pending.is_empty() {
            return None;
        }
        let mut total = 0i64;
        let mut precision = UsagePrecision::Exact;
        for entry in &self.pending {
            total = total.saturating_add(entry.tokens);
            if entry.precision == UsagePrecision::Estimated {
                precision = UsagePrecision::Estimated;
            }
        }
        Some((total, precision))
    }

    pub(super) fn stash_pending(
        &mut self,
        request_id: String,
        tokens: i64,
        precision: UsagePrecision,
    ) {
        if let Some(entry) = self
            .pending
            .iter_mut()
            .find(|item| item.request_id == request_id)
        {
            entry.tokens = entry.tokens.saturating_add(tokens);
            if precision == UsagePrecision::Estimated {
                entry.precision = UsagePrecision::Estimated;
            }
            return;
        }
        self.pending.push(PendingAssistant {
            request_id,
            tokens,
            precision,
        });
    }

    /// 仅移除匹配 request_id 的暂存项，保留其他消息的独立暂存。
    pub(super) fn drop_pending(&mut self, request_id: &str) {
        self.pending.retain(|item| item.request_id != request_id);
    }

    pub(super) fn clear_pending(&mut self) {
        self.pending.clear();
    }
}

/// 冷态首次进入时从持久化旁记账本恢复已应用原始费用与每币种亚分残差。
pub(super) fn hydrate_raw_ledger(
    state: &mut ProcessUsageState,
    db: &Path,
    proc_id: &ProcessId,
) -> Result<(), BoardError> {
    if state.raw_ledger_hydrated {
        return Ok(());
    }
    for (request_id, record) in load_process_records(db, proc_id)? {
        let delta = record
            .raw_nano
            .saturating_sub(i128::from(record.applied_minor).saturating_mul(NANO_PER_MINOR));
        let residual = state.residual.get(&record.currency).copied().unwrap_or(0);
        state
            .residual
            .insert(record.currency.clone(), residual.saturating_add(delta));
        state.applied_raw_costs.insert(request_id, record);
    }
    state.raw_ledger_hydrated = true;
    Ok(())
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
