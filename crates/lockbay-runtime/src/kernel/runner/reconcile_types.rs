use super::{
    exec_records::{ExecIdentityKey, TrustedExecStore},
    os_identity::ProcessIdentityVerifier,
};
use std::collections::HashSet;

/// 单工作区对账上下文：时间、TTL、私有可信记录与身份验证器均由调用方显式注入。
pub struct ReconcileContext<'a> {
    pub workspace_id: &'a str,
    pub current_daemon_instance_id: &'a str,
    pub now_rfc3339: &'a str,
    pub worktree_ttl_ms: i64,
    pub trusted_store: &'a TrustedExecStore,
    pub verifier: &'a dyn ProcessIdentityVerifier,
    /// 当前 daemon 实例仍持有活句柄的执行键，命中则绝不对账误杀。
    pub live_exec_keys: &'a HashSet<ExecIdentityKey>,
}

/// 单条执行/孤儿私有记录的对账动作分类，供诊断与测试断言。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconcileAction {
    LaunchingCleaned,
    LaunchingCorrupt,
    AlreadyExited,
    Terminated,
    PartialCleanup,
    MissingIdentity,
    Unresolved,
    SkippedLive,
    OrphanRemoved,
    OrphanUnresolved,
    SkippedWorktreeState,
}

/// 单条对账明细：记录键、OS PID、动作与拒绝/诊断原因。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconcileDetail {
    pub process_id: String,
    pub generation: u64,
    pub exec_seq: u64,
    pub os_pid: Option<u32>,
    pub action: ReconcileAction,
    pub reason: Option<String>,
}

/// 单工作区对账结果：前 6 项为 `process_execs` 记录分类计数，
/// `orphan_*` 为无未决 DB 行的私有记录计数，`*_worktrees` 为确认的 Worktree 状态计数。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    pub reconciled_exited: usize,
    pub reconciled_terminated: usize,
    pub partial_cleanup: usize,
    pub unresolved: usize,
    pub launching_cleaned: usize,
    pub skipped_live: usize,
    pub orphan_removed: usize,
    pub orphan_unresolved: usize,
    pub retained_worktrees: usize,
    pub unresolved_worktrees: usize,
    pub details: Vec<ReconcileDetail>,
}

impl ReconcileReport {
    pub(super) fn push_detail(
        &mut self,
        key: &ExecIdentityKey,
        os_pid: Option<u32>,
        action: ReconcileAction,
        reason: Option<String>,
    ) {
        self.details.push(ReconcileDetail {
            process_id: key.process_id.clone(),
            generation: key.generation,
            exec_seq: key.exec_seq,
            os_pid,
            action,
            reason,
        });
    }
}
