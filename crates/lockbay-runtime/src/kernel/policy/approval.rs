use super::error::PolicyError;
use chrono::Utc;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;
use uuid::Uuid;

const MAX_PENDING_APPROVALS: usize = 256;
const DEFAULT_APPROVAL_TIMEOUT: Duration = Duration::from_secs(3600);

/// 挂起的人工审批请求：强绑定 `(process_id, generation, exec_seq, canonical_cwd, exact_command, request_id)`。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyApproval {
    pub request_id: String,
    pub workspace_id: String,
    pub process_id: String,
    pub generation: u32,
    pub exec_seq: u64,
    pub canonical_cwd: String,
    pub exact_command: String,
    pub action: String,
    pub reason: String,
    pub created_at: String,
    pub approved: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolicyApprovalEvent {
    Requested(PolicyApproval),
    Resolved(PolicyApproval),
}

pub type PolicyApprovalNotify = Arc<dyn Fn(PolicyApprovalEvent) + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalResolution {
    Approved,
    Denied,
    TimedOut,
    Cancelled,
}

struct PendingApproval {
    approval: PolicyApproval,
    tx: oneshot::Sender<bool>,
    notify: Option<PolicyApprovalNotify>,
}

fn cancel_pending(mut pending: PendingApproval) {
    pending.approval.approved = Some(false);
    if let Some(notify) = pending.notify {
        notify(PolicyApprovalEvent::Resolved(pending.approval));
    }
}

struct BrokerState {
    pending: HashMap<String, PendingApproval>,
    enabled: bool,
    timeout: Duration,
}

/// 解锁审批登记表：仅短暂持有内部互斥锁，绝不在等待审批期间持有任何锁。
#[derive(Clone)]
pub struct PolicyApprovals {
    state: Arc<Mutex<BrokerState>>,
}

/// 一次挂起审批的句柄；`Drop` 时撤销登记，确保 HTTP 断连/取消不泄漏状态。
pub struct ApprovalTicket {
    approvals: PolicyApprovals,
    request_id: String,
    rx: oneshot::Receiver<bool>,
}

impl PolicyApprovals {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(BrokerState {
                pending: HashMap::new(),
                enabled: true,
                timeout: DEFAULT_APPROVAL_TIMEOUT,
            })),
        }
    }

    pub(crate) fn configure(&self, enabled: bool, timeout: Duration) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.enabled = enabled;
        guard.timeout = if timeout.is_zero() {
            DEFAULT_APPROVAL_TIMEOUT
        } else {
            timeout
        };
    }

    pub(crate) fn enabled(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).enabled
    }

    pub(crate) fn timeout(&self) -> Duration {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).timeout
    }

    pub(crate) fn register(
        &self,
        mut approval: PolicyApproval,
        notify: Option<PolicyApprovalNotify>,
        check: impl FnOnce(&str) -> Result<(), PolicyError>,
    ) -> Result<(ApprovalTicket, PolicyApproval), PolicyError> {
        if approval.request_id.is_empty() {
            approval.request_id = format!("kernel-{}", Uuid::new_v4().simple());
        }
        if approval.created_at.is_empty() {
            approval.created_at = Utc::now().to_rfc3339();
        }
        let binding_valid = !approval.process_id.trim().is_empty()
            && !approval.canonical_cwd.trim().is_empty()
            && !approval.exact_command.trim().is_empty()
            && approval.generation != 0
            && approval.exec_seq != 0;
        if !binding_valid {
            return Err(PolicyError::Invalid("approval binding requires process_id, generation, exec_seq, canonical_cwd and exact_command".into()));
        }
        let (tx, rx) = oneshot::channel();
        let pending = PendingApproval {
            approval: approval.clone(),
            tx,
            notify: notify.clone(),
        };
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            check(&approval.workspace_id)?;
            if guard.pending.len() >= MAX_PENDING_APPROVALS {
                return Err(PolicyError::Conflict("Approval limit reached".into()));
            }
            if guard.pending.contains_key(&approval.request_id) {
                let msg = "Duplicate approval request id";
                return Err(PolicyError::Conflict(msg.into()));
            }
            guard.pending.insert(approval.request_id.clone(), pending);
        }
        if let Some(notify) = notify {
            notify(PolicyApprovalEvent::Requested(approval.clone()));
        }
        let ticket = ApprovalTicket {
            approvals: self.clone(),
            request_id: approval.request_id.clone(),
            rx,
        };
        Ok((ticket, approval))
    }

    pub(crate) fn decide(
        &self,
        workspace_id: &str,
        request_id: &str,
        approved: bool,
    ) -> Result<PolicyApproval, PolicyError> {
        let Some(pending) = ({
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match guard.pending.get(request_id) {
                Some(entry) if entry.approval.workspace_id == workspace_id => {
                    guard.pending.remove(request_id)
                }
                _ => None,
            }
        }) else {
            return Err(PolicyError::NotFound(format!(
                "Approval request not found: {request_id}"
            )));
        };
        let mut resolved = pending.approval;
        resolved.approved = Some(approved);
        let disconnected = pending.tx.send(approved).is_err();
        if disconnected {
            resolved.approved = Some(false);
        }
        if let Some(notify) = pending.notify.as_ref() {
            notify(PolicyApprovalEvent::Resolved(resolved.clone()));
        }
        if disconnected {
            return Err(PolicyError::Conflict("Approval caller disconnected".into()));
        }
        Ok(resolved)
    }

    pub(crate) fn pending(&self, workspace_id: &str) -> Vec<PolicyApproval> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<PolicyApproval> = guard
            .pending
            .values()
            .filter(|entry| entry.approval.workspace_id == workspace_id)
            .map(|entry| entry.approval.clone())
            .collect();
        out.sort_by(|a, b| (&a.created_at, &a.request_id).cmp(&(&b.created_at, &b.request_id)));
        out
    }

    pub(crate) fn cancel_workspace(&self, workspace_id: &str) {
        self.cancel_matching(|a| a.workspace_id == workspace_id);
    }

    pub(crate) fn cancel_all(&self) {
        self.cancel_matching(|_| true);
    }

    fn cancel_matching(&self, matches: impl Fn(&PolicyApproval) -> bool) {
        let drained: Vec<_> = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .pending
                .extract_if(|_, entry| matches(&entry.approval))
                .collect()
        };
        for (_, pending) in drained {
            cancel_pending(pending);
        }
    }
}

impl ApprovalTicket {
    /// 等待人工裁决；超时或通道关闭一律视为拒绝；返回后 `Drop` 自动清理残留登记。
    pub async fn wait(mut self, timeout: Duration) -> ApprovalResolution {
        match tokio::time::timeout(timeout, &mut self.rx).await {
            Ok(Ok(true)) => ApprovalResolution::Approved,
            Ok(Ok(false)) => ApprovalResolution::Denied,
            Ok(Err(_)) => ApprovalResolution::Cancelled,
            Err(_) => ApprovalResolution::TimedOut,
        }
    }
}

impl Drop for ApprovalTicket {
    fn drop(&mut self) {
        let pending = {
            let state = &self.approvals.state;
            let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
            guard.pending.remove(&self.request_id)
        };
        if let Some(pending) = pending {
            cancel_pending(pending);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn binding(request_id: &str) -> PolicyApproval {
        PolicyApproval {
            request_id: request_id.into(),
            workspace_id: "ws-approve1".into(),
            process_id: "proc-approve1".into(),
            generation: 1,
            exec_seq: 2,
            canonical_cwd: "/tmp/ws".into(),
            exact_command: "git push origin main".into(),
            action: "git_push".into(),
            reason: "push requires approval".into(),
            created_at: String::new(),
            approved: None,
        }
    }

    #[test]
    fn late_registration_requires_the_original_workspace_lease()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::kernel::AgentOsKernel;
        let dir = tempfile::tempdir()?;
        let kernel = AgentOsKernel::new(dir.path().into(), 0, None);
        let inner = &kernel.inner;
        let ws = "ws-approve1";
        inner.force_reconciled_for_test(ws, 1);
        let original = inner.lease_for(ws)?;
        let register = |lease| {
            inner
                .policy_approvals
                .register(binding("late"), None, |id| {
                    super::super::engine::check_lease(inner, id, lease)
                })
        };
        kernel.close_workspace(ws);
        assert!(matches!(register(original), Err(PolicyError::Conflict(_))));
        inner.force_reconciled_for_test(ws, 2);
        assert!(matches!(register(original), Err(PolicyError::Conflict(_))));
        assert!(kernel.pending_policy_approvals(ws).is_empty());
        let (_ticket, _) = register(inner.lease_for(ws)?)?;
        assert_eq!(
            kernel.decide_policy_approval(ws, "late", true)?.approved,
            Some(true)
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancel_workspace_wakes_only_its_waiters_and_notifies_outside_lock()
    -> Result<(), PolicyError> {
        let broker = PolicyApprovals::new();
        let events = Arc::new(AtomicUsize::new(0));
        let notify: PolicyApprovalNotify = {
            let events = events.clone();
            let broker = broker.clone();
            Arc::new(move |event| {
                if let PolicyApprovalEvent::Resolved(approval) = event {
                    assert_eq!(approval.approved, Some(false));
                    assert!(broker.pending(&approval.workspace_id).is_empty());
                    events.fetch_add(1, Ordering::SeqCst);
                }
            })
        };
        let (first, _) = broker.register(binding("a"), Some(notify.clone()), |_| Ok(()))?;
        let (second, _) = broker.register(binding("b"), Some(notify), |_| Ok(()))?;
        let (other, _) = broker.register(
            PolicyApproval {
                workspace_id: "ws-other".into(),
                ..binding("c")
            },
            None,
            |_| Ok(()),
        )?;
        broker.cancel_workspace("ws-approve1");
        broker.cancel_workspace("ws-approve1");
        assert_eq!(events.load(Ordering::SeqCst), 2);
        for ticket in [first, second] {
            assert_eq!(
                ticket.wait(Duration::from_secs(1)).await,
                ApprovalResolution::Cancelled
            );
        }
        assert_eq!(broker.pending("ws-other").len(), 1);
        broker.decide("ws-other", "c", true)?;
        assert_eq!(
            other.wait(Duration::from_secs(1)).await,
            ApprovalResolution::Approved
        );
        Ok(())
    }

    #[test]
    fn approval_lifecycle_binds_request_and_cancels_on_drop() {
        let broker = PolicyApprovals::new();
        let events = Arc::new(AtomicUsize::new(0));
        let notify_counter = Arc::clone(&events);
        let notify: PolicyApprovalNotify = Arc::new(move |_| {
            notify_counter.fetch_add(1, Ordering::SeqCst);
        });
        let (ticket, registered) = broker
            .register(binding(""), Some(notify), |_| Ok(()))
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(registered.request_id.starts_with("kernel-"));
        assert_eq!(registered.generation, 1);
        assert_eq!(registered.exec_seq, 2);
        assert_eq!(registered.approved, None);
        assert_eq!(broker.pending("ws-approve1").len(), 1);
        assert!(broker.pending("ws-other").is_empty());

        let resolved = broker
            .decide("ws-approve1", &registered.request_id, true)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(resolved.approved, Some(true));
        assert_eq!(events.load(Ordering::SeqCst), 2);
        assert!(broker.pending("ws-approve1").is_empty());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            runtime.block_on(ticket.wait(Duration::from_secs(1))),
            ApprovalResolution::Approved
        );

        // Disconnect/drop revokes the pending request and clears the slot.
        let (ticket2, registered2) = broker
            .register(binding(""), None, |_| Ok(()))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(broker.pending("ws-approve1").len(), 1);
        drop(ticket2);
        assert!(broker.pending("ws-approve1").is_empty());
        assert!(matches!(
            broker.decide("ws-approve1", &registered2.request_id, true),
            Err(PolicyError::NotFound(_))
        ));

        // Timeout returns TimedOut and cleans the pending request.
        let (ticket3, registered3) = broker
            .register(binding(""), None, |_| Ok(()))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            runtime.block_on(ticket3.wait(Duration::from_millis(10))),
            ApprovalResolution::TimedOut
        );
        assert!(broker.pending("ws-approve1").is_empty());
        assert!(matches!(
            broker.decide("ws-approve1", &registered3.request_id, true),
            Err(PolicyError::NotFound(_))
        ));

        // Wrong workspace cannot decide; cancel_all wakes/cancels waiters.
        let (ticket4, registered4) = broker
            .register(binding(""), None, |_| Ok(()))
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(matches!(
            broker.decide("ws-other", &registered4.request_id, true),
            Err(PolicyError::NotFound(_))
        ));
        broker.cancel_all();
        assert!(broker.pending("ws-approve1").is_empty());
        assert_eq!(
            runtime.block_on(ticket4.wait(Duration::from_secs(1))),
            ApprovalResolution::Cancelled
        );
    }
}
