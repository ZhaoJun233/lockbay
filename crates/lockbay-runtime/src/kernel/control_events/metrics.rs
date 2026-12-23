use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub(crate) struct EventStreamMetrics {
    prune_runs: AtomicU64,
    pruned_rows: AtomicU64,
    pruned_bytes: AtomicU64,
    replay_reads: AtomicU64,
    resync_count: AtomicU64,
    wakeup_missed_fallbacks: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventStreamMetricsSnapshot {
    pub prune_runs: u64,
    pub pruned_rows: u64,
    pub pruned_bytes: u64,
    pub replay_reads: u64,
    pub resync_count: u64,
    pub wakeup_missed_fallbacks: u64,
}

impl EventStreamMetrics {
    pub(super) fn record_prune(&self, rows: usize, bytes: usize) {
        self.prune_runs.fetch_add(1, Ordering::Relaxed);
        self.pruned_rows
            .fetch_add(u64::try_from(rows).unwrap_or(u64::MAX), Ordering::Relaxed);
        self.pruned_bytes
            .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    pub(super) fn record_replay(&self) {
        self.replay_reads.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_resync(&self) {
        self.resync_count.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_fallback(&self) {
        self.wakeup_missed_fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn snapshot(&self) -> EventStreamMetricsSnapshot {
        EventStreamMetricsSnapshot {
            prune_runs: self.prune_runs.load(Ordering::Relaxed),
            pruned_rows: self.pruned_rows.load(Ordering::Relaxed),
            pruned_bytes: self.pruned_bytes.load(Ordering::Relaxed),
            replay_reads: self.replay_reads.load(Ordering::Relaxed),
            resync_count: self.resync_count.load(Ordering::Relaxed),
            wakeup_missed_fallbacks: self.wakeup_missed_fallbacks.load(Ordering::Relaxed),
        }
    }
}
