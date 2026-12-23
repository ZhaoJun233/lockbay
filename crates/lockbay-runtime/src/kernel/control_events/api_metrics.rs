use super::metrics::EventStreamMetricsSnapshot;
use crate::kernel::service::AgentOsKernel;

impl AgentOsKernel {
    /// 客户端唤醒缺失/滞后时显式回退（由接入层调用）并计入监控。
    pub fn record_wakeup_fallback(&self) {
        self.inner.metrics.record_fallback();
    }

    /// 只读事件流监控指标快照。
    pub fn event_stream_metrics(&self) -> EventStreamMetricsSnapshot {
        self.inner.metrics.snapshot()
    }
}
