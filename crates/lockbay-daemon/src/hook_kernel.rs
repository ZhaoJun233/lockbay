use crate::{
    api::App, goals::workspace_root_and_terminals, hook_request::KernelPolicyRequest,
    kernel_rpc::authenticate_kernel, policy_approvals, security::ApiError,
};
use axum::{
    Json,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use lockbay_core::{CapMask, SafeId};
use lockbay_runtime::kernel::{PolicyDecision, PolicyDecisionKind, PolicyRequest};
use serde::Serialize;

/// 内核身份域策略裁决 DTO；保持既有 `/api/policy/check` 响应契约。
#[derive(Serialize)]
pub(super) struct KernelPolicyDecision {
    pub(super) decision: &'static str,
    pub(super) allowed: bool,
    pub(super) action: Option<String>,
    pub(super) reason: String,
}

pub(super) async fn handle(
    app: App,
    headers: HeaderMap,
    req: KernelPolicyRequest,
) -> Result<Response, ApiError> {
    // 身份域准入只校验进程令牌归属与执行代次，不借用任何能力位越权；动作授权由独立 PolicyEngine 裁决。
    let claims = authenticate_kernel(&headers, &app, &req.process_id, CapMask::NONE).await?;
    if claims.workspace_id != req.workspace_id || claims.process_id != req.process_id {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "Process token does not match request identity",
        ));
    }
    let ws: SafeId = claims
        .workspace_id
        .parse()
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid workspace_id claim"))?;
    // repo_root 仅来源于 claims.workspace_id 对应的已注册打开工作区，绝不回退 active_workspace。
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let notify = policy_approvals::notifier(&app, &claims.workspace_id);
    let decision = app
        .kernel
        .evaluate_policy(PolicyRequest {
            claims,
            repo_root: root,
            command: req.command,
            cwd: req.cwd,
            notify: Some(notify),
        })
        .await
        .map_err(policy_approvals::map_error)?;
    Ok(Json(KernelPolicyDecision::from(decision)).into_response())
}

impl From<PolicyDecision> for KernelPolicyDecision {
    fn from(decision: PolicyDecision) -> Self {
        match decision.kind {
            PolicyDecisionKind::Allow => Self {
                decision: "allow",
                allowed: true,
                action: None,
                reason: decision.reason,
            },
            PolicyDecisionKind::RequiresApproval => Self {
                decision: "requires_approval",
                allowed: false,
                action: decision.action,
                reason: decision.reason,
            },
            PolicyDecisionKind::Blocked => Self {
                decision: "blocked",
                allowed: false,
                action: None,
                reason: decision.reason,
            },
        }
    }
}
