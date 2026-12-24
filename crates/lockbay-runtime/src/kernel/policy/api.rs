use super::super::{service::AgentOsKernel, token::ProcessClaims};
use super::{
    approval::PolicyApproval,
    decision::{PolicyDecision, PolicyRequest},
    engine::PolicyEngine,
    error::PolicyError,
};
use std::{path::Path, time::Duration};

impl AgentOsKernel {
    pub async fn evaluate_policy(
        &self,
        request: PolicyRequest,
    ) -> Result<PolicyDecision, PolicyError> {
        PolicyEngine::new(self).evaluate(request).await
    }

    pub fn verify_process_claims(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
    ) -> Result<(), PolicyError> {
        PolicyEngine::new(self).verify_active_exec(claims, repo_root)
    }

    pub fn pending_policy_approvals(&self, workspace_id: &str) -> Vec<PolicyApproval> {
        PolicyEngine::new(self).pending_approvals(workspace_id)
    }

    pub fn decide_policy_approval(
        &self,
        workspace_id: &str,
        request_id: &str,
        approved: bool,
    ) -> Result<PolicyApproval, PolicyError> {
        PolicyEngine::new(self).decide_approval(workspace_id, request_id, approved)
    }

    pub fn configure_policy_approvals(&self, enabled: bool, timeout: Duration) {
        self.inner.policy_approvals.configure(enabled, timeout);
    }
}
