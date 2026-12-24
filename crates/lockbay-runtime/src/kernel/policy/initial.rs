use super::super::{
    policy_gate::{GateDecision, PolicyContext, PolicyGate},
    service::KernelInner,
    token::ProcessClaims,
};
use super::{
    decision::{CommandClass, PolicyDecision, PolicyDecisionKind},
    error::PolicyError,
    readonly::is_explicit_read_only_command,
    scope::{self, ScopeOutcome, TrustedScope},
    verify,
};
use crate::kernel::command_inspect::is_mutating_command;
use lockbay_core::{CommandRisk, ProcessKind, review_command};
use std::{path::Path, sync::Arc};

pub(super) fn initial_evaluate(
    inner: &Arc<KernelInner>,
    claims: &ProcessClaims,
    repo_root: &Path,
    command: &str,
    cwd: &str,
) -> Result<PolicyDecision, PolicyError> {
    if inner.is_shutting_down() {
        return Err(PolicyError::ShuttingDown);
    }
    inner
        .ensure_reconciled(&claims.workspace_id)
        .map_err(|err| PolicyError::Conflict(err.to_string()))?;
    let verified = verify::verify_exec(inner, claims, repo_root, true)?;
    if !verified.budget_allows {
        return Ok(PolicyDecision::blocked(
            claims.kind,
            claims.cap_mask,
            false,
            "Goal usage budget exhausted or settlement pending",
        ));
    }
    let TrustedScope {
        scope: path_scope,
        canonical_cwd,
    } = match scope::resolve(repo_root, &verified.goal, &verified.process, cwd)? {
        ScopeOutcome::Ready(scope) => scope,
        ScopeOutcome::Blocked(reason) => {
            return Ok(PolicyDecision::blocked(
                claims.kind,
                claims.cap_mask,
                true,
                reason,
            ));
        }
    };
    evaluate_in_scope(
        PolicyContext {
            kind: claims.kind,
            cap_mask: claims.cap_mask,
            permission_mode: verified.goal.permission_mode,
            isolation_mode: verified.process.isolation_mode,
            scope: path_scope,
        },
        command,
        &canonical_cwd,
    )
}

pub(super) fn evaluate_in_scope(
    context: PolicyContext,
    command: &str,
    cwd: &Path,
) -> Result<PolicyDecision, PolicyError> {
    let gate = PolicyGate::new(context).map_err(|err| PolicyError::Conflict(err.to_string()))?;
    let claims = gate.context();
    let base = gate.evaluate_command(command, cwd);
    let effective = enforce_read_only(claims.kind, command, base);
    let command_class = classify_command(command, claims.kind, &effective);
    let write_allowed = matches!(gate.evaluate_write(cwd), GateDecision::Allow);
    let canonical_cwd = cwd
        .to_str()
        .ok_or_else(|| PolicyError::Conflict("Invalid UTF-8 command cwd".into()))?
        .to_owned();
    Ok(match effective {
        GateDecision::Allow => PolicyDecision {
            kind: PolicyDecisionKind::Allow,
            command_class,
            write_allowed,
            path_allowed: true,
            budget_allows: true,
            role: claims.kind,
            capabilities: claims.cap_mask,
            action: None,
            reason: "Allowed by kernel policy".into(),
            canonical_cwd,
        },
        GateDecision::RequiresApproval { action, reason } => PolicyDecision {
            kind: PolicyDecisionKind::RequiresApproval,
            command_class,
            write_allowed,
            path_allowed: true,
            budget_allows: true,
            role: claims.kind,
            capabilities: claims.cap_mask,
            action: Some(action.into()),
            reason,
            canonical_cwd,
        },
        GateDecision::Blocked { reason } => PolicyDecision {
            kind: PolicyDecisionKind::Blocked,
            command_class: CommandClass::Blocked,
            write_allowed,
            path_allowed: true,
            budget_allows: true,
            role: claims.kind,
            capabilities: claims.cap_mask,
            action: None,
            reason,
            canonical_cwd,
        },
    })
}

/// 只读角色硬拦截：仅明确只读命令允许，其余一律 Blocked，绝不进入审批。
fn enforce_read_only(kind: ProcessKind, command: &str, decision: GateDecision) -> GateDecision {
    if !kind.is_read_only() {
        return decision;
    }
    match decision {
        GateDecision::Allow if is_explicit_read_only_command(command) => GateDecision::Allow,
        GateDecision::Blocked { reason } => GateDecision::Blocked { reason },
        _ => GateDecision::Blocked {
            reason: format!(
                "Read-only role {kind} only allows explicit read-only commands; mutating, redirected, privileged or unknown commands are blocked without approval"
            ),
        },
    }
}

fn classify_command(command: &str, kind: ProcessKind, effective: &GateDecision) -> CommandClass {
    match effective {
        GateDecision::Blocked { .. } => CommandClass::Blocked,
        GateDecision::RequiresApproval { .. } => CommandClass::ApprovalRequired,
        GateDecision::Allow => match review_command(command) {
            CommandRisk::Blocked => CommandClass::Blocked,
            CommandRisk::Approval(..) => CommandClass::ApprovalRequired,
            CommandRisk::Inspect(words) => {
                if kind.is_read_only() {
                    CommandClass::ReadOnly
                } else if is_mutating_command(&words) {
                    CommandClass::Mutating
                } else {
                    CommandClass::Inspect
                }
            }
        },
    }
}
