use super::super::token::ProcessClaims;
use super::approval::PolicyApprovalNotify;
use lockbay_core::{CapMask, ProcessKind};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyDecisionKind {
    Allow,
    RequiresApproval,
    Blocked,
}

/// 结构化命令分类：供上层审计/展示，不改变最终裁决。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandClass {
    Blocked,
    ApprovalRequired,
    Mutating,
    Inspect,
    ReadOnly,
}

/// 一次策略裁决的完整结构化结果（命令分类、写权限、路径范围、角色能力、预算与审批状态）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyDecision {
    pub kind: PolicyDecisionKind,
    pub command_class: CommandClass,
    pub write_allowed: bool,
    pub path_allowed: bool,
    pub budget_allows: bool,
    pub role: ProcessKind,
    pub capabilities: CapMask,
    pub action: Option<String>,
    pub reason: String,
    pub canonical_cwd: String,
}

/// `/api/policy/check` 内核请求体：`repo_root` 由 daemon 按已注册工作区解析，绝不取自客户端。
pub struct PolicyRequest {
    pub claims: ProcessClaims,
    pub repo_root: PathBuf,
    pub command: String,
    pub cwd: String,
    pub notify: Option<PolicyApprovalNotify>,
}

impl PolicyDecision {
    pub(super) fn blocked(
        role: ProcessKind,
        capabilities: CapMask,
        budget_allows: bool,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            kind: PolicyDecisionKind::Blocked,
            command_class: CommandClass::Blocked,
            write_allowed: false,
            path_allowed: true,
            budget_allows,
            role,
            capabilities,
            action: None,
            reason: reason.into(),
            canonical_cwd: String::new(),
        }
    }

    pub(super) fn blocked_after(mut self, reason: impl Into<String>) -> Self {
        self.kind = PolicyDecisionKind::Blocked;
        self.command_class = CommandClass::Blocked;
        self.action = None;
        self.reason = reason.into();
        self
    }
}
