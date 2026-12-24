use super::super::{
    service::{AgentOsKernel, KernelInner},
    token::ProcessClaims,
};
use super::{
    approval::{ApprovalResolution, PolicyApproval},
    decision::{PolicyDecision, PolicyDecisionKind, PolicyRequest},
    error::PolicyError,
    verify,
};
use std::{path::Path, sync::Arc};

/// 独立策略引擎门面：不依赖传输层，统一裁决与解锁审批等待。
pub struct PolicyEngine {
    inner: Arc<KernelInner>,
}

impl PolicyEngine {
    pub fn new(kernel: &AgentOsKernel) -> Self {
        Self {
            inner: Arc::clone(&kernel.inner),
        }
    }

    /// 完整裁决链路：前置门禁 → 短事务身份/代次/运行态/预算核验 → 可信路径裁决 → 解锁审批与批准后复核。
    pub async fn evaluate(&self, request: PolicyRequest) -> Result<PolicyDecision, PolicyError> {
        let PolicyRequest {
            claims,
            repo_root,
            command,
            cwd,
            notify,
        } = request;
        let lease = self
            .inner
            .lease_for(&claims.workspace_id)
            .map_err(|err| PolicyError::Conflict(err.to_string()))?;
        let initial = {
            let inner = Arc::clone(&self.inner);
            let claims = claims.clone();
            let repo_root = repo_root.clone();
            let command = command.clone();
            let cwd = cwd.clone();
            tokio::task::spawn_blocking(move || {
                super::initial::initial_evaluate(&inner, &claims, &repo_root, &command, &cwd)
            })
            .await
            .map_err(|_| PolicyError::Internal("Policy evaluation task panicked".into()))??
        };
        if initial.kind != PolicyDecisionKind::RequiresApproval {
            return Ok(initial);
        }
        let approvals = self.inner.policy_approvals.clone();
        if !approvals.enabled() {
            return Ok(initial.blocked_after("No approval channel is available"));
        }
        let binding = PolicyApproval {
            request_id: String::new(),
            workspace_id: claims.workspace_id.clone(),
            process_id: claims.process_id.to_string(),
            generation: claims.generation,
            exec_seq: claims.exec_seq,
            canonical_cwd: initial.canonical_cwd.clone(),
            exact_command: command.clone(),
            action: initial
                .action
                .clone()
                .unwrap_or_else(|| "command_execution".into()),
            reason: initial.reason.clone(),
            created_at: String::new(),
            approved: None,
        };
        let (ticket, _registered) =
            approvals.register(binding, notify, |id| check_lease(&self.inner, id, lease))?;
        if self.inner.is_shutting_down() {
            return Err(PolicyError::ShuttingDown);
        }
        let resolution = ticket.wait(approvals.timeout()).await;
        match resolution {
            ApprovalResolution::Approved => {
                let inner = Arc::clone(&self.inner);
                tokio::task::spawn_blocking(move || {
                    super::recheck::recheck_after_approval(
                        &inner,
                        &claims,
                        &repo_root,
                        initial,
                        (&command, &cwd),
                    )
                })
                .await
                .map_err(|_| PolicyError::Internal("Policy recheck task panicked".into()))?
            }
            ApprovalResolution::Denied => {
                Ok(initial.blocked_after("Approval denied by desktop operator"))
            }
            ApprovalResolution::TimedOut => Ok(initial.blocked_after("Approval request timed out")),
            ApprovalResolution::Cancelled => {
                Ok(initial.blocked_after("Approval request cancelled or disconnected"))
            }
        }
    }

    /// `/api/kernel/*` 身份域执行代次核验（不检查预算准入）。
    pub fn verify_active_exec(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
    ) -> Result<(), PolicyError> {
        if self.inner.is_shutting_down() {
            return Err(PolicyError::ShuttingDown);
        }
        verify::verify_exec(&self.inner, claims, repo_root, false).map(|_| ())
    }

    pub fn pending_approvals(&self, workspace_id: &str) -> Vec<PolicyApproval> {
        self.inner.policy_approvals.pending(workspace_id)
    }

    pub fn decide_approval(
        &self,
        workspace_id: &str,
        request_id: &str,
        approved: bool,
    ) -> Result<PolicyApproval, PolicyError> {
        self.inner
            .policy_approvals
            .decide(workspace_id, request_id, approved)
    }
}

// 登记锁内核验初检时的租约；关闭先撤销租约，再持同一登记锁清理。
pub(super) fn check_lease(inner: &KernelInner, id: &str, lease: u64) -> Result<(), PolicyError> {
    if inner.is_shutting_down() {
        return Err(PolicyError::ShuttingDown);
    }
    if inner
        .lease_for(id)
        .map_err(|err| PolicyError::Conflict(err.to_string()))?
        != lease
    {
        return Err(PolicyError::Conflict("Workspace lease changed".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn instance_shutdown_is_local() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let a = AgentOsKernel::new(dir.path().into(), 0, None);
        let b = AgentOsKernel::new(dir.path().into(), 0, None);
        let global = crate::kernel::shutdown_blocked();
        a.begin_instance_shutdown();
        assert!(a.inner.is_shutting_down());
        assert!(!b.inner.is_shutting_down());
        assert_eq!(global, crate::kernel::shutdown_blocked());
        Ok(())
    }
}
