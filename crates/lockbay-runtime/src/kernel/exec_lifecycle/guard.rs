use super::{
    ExecTarget,
    ops::{finish_exec, mark_unresolved_keep_record},
};
use crate::kernel::service::KernelInner;
use lockbay_store::ProcessExecState;
use std::sync::{Arc, Weak};

/// 绑定在 Root/Child 句柄上的执行记录收尾器；`Drop` 兜底标 `Terminated`。
pub(crate) struct ExecRecordGuard {
    inner: Weak<KernelInner>,
    target: ExecTarget,
    done: bool,
}

impl ExecRecordGuard {
    pub(crate) fn new(inner: &Arc<KernelInner>, target: ExecTarget) -> Self {
        Self {
            inner: Arc::downgrade(inner),
            target,
            done: false,
        }
    }

    pub(crate) fn finish(&mut self, state: ProcessExecState) {
        if self.done {
            return;
        }
        self.done = true;
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        if let Err(error) = finish_exec(&inner, &self.target, state) {
            tracing::error!(%error, "finish exec record failed");
        }
    }

    pub(crate) fn mark_unresolved(&mut self) {
        if self.done {
            return;
        }
        self.done = true;
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let _ = inner.remove_live_exec_key(&self.target.identity_key());
        if let Err(error) = mark_unresolved_keep_record(&inner, &self.target) {
            tracing::error!(%error, "mark exec record unresolved failed");
        }
    }
}

impl Drop for ExecRecordGuard {
    fn drop(&mut self) {
        self.finish(ProcessExecState::Terminated);
    }
}
