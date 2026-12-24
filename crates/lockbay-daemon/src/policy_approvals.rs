use crate::{api::App, events::Event, security::ApiError};
use axum::http::StatusCode;
use lockbay_runtime::{
    kernel::{PolicyApproval, PolicyApprovalEvent, PolicyApprovalNotify, PolicyError},
    manual::Approval,
};
use std::sync::Arc;

/// 内核审批记录映射到既有桌面审批 DTO，复用 `/approvals` 桌面通道。
pub(super) fn to_approval(approval: PolicyApproval) -> Approval {
    Approval {
        request_id: approval.request_id,
        agent_id: approval.process_id,
        task_id: None,
        action_type: approval.action,
        command: approval.exact_command,
        cwd: approval.canonical_cwd,
        reason: approval.reason,
        approved: approval.approved,
        allow_task_similar: false,
        created_at: approval.created_at,
    }
}

pub(super) fn notifier(app: &App, workspace_id: &str) -> PolicyApprovalNotify {
    let bus = app.events.clone();
    let ws = workspace_id.to_owned();
    Arc::new(move |event| {
        let (payload, resolved) = match event {
            PolicyApprovalEvent::Requested(approval) => (to_approval(approval), false),
            PolicyApprovalEvent::Resolved(approval) => (to_approval(approval), true),
        };
        let event = if resolved {
            Event::ApprovalResolved {
                workspace_id: ws.clone(),
                payload,
            }
        } else {
            Event::ApprovalRequired {
                workspace_id: ws.clone(),
                payload,
            }
        };
        let _ = bus.send(event);
    })
}

pub(super) fn map_error(err: PolicyError) -> ApiError {
    let status = match &err {
        PolicyError::ShuttingDown | PolicyError::Conflict(_) => StatusCode::CONFLICT,
        PolicyError::Forbidden(_) => StatusCode::FORBIDDEN,
        PolicyError::Invalid(_) => StatusCode::BAD_REQUEST,
        PolicyError::NotFound(_) => StatusCode::NOT_FOUND,
        PolicyError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    ApiError::new(status, err.to_string())
}
