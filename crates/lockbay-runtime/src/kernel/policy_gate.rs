use super::{
    command_inspect::{
        extract_path_token, is_known_executable, is_mutating_command, is_windows_flag,
        looks_like_path,
    },
    paths::{PathScope, resolve_physical},
};
use lockbay_core::{
    CapMask, CommandDecision, CommandRisk, IsolationMode, PermissionMode, ProcessKind,
    review_command,
};
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GateDecision {
    Allow,
    RequiresApproval {
        action: &'static str,
        reason: String,
    },
    Blocked {
        reason: String,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum PolicyGateError {
    #[error("full_access permission mode requires isolated worktree")]
    FullAccessRequiresWorktree,
    #[error("capability mask violates boundary for process kind {0}")]
    InvalidCapMask(ProcessKind),
}

#[derive(Clone, Debug)]
pub struct PolicyContext {
    pub kind: ProcessKind,
    pub cap_mask: CapMask,
    pub permission_mode: PermissionMode,
    pub isolation_mode: IsolationMode,
    pub scope: PathScope,
}

#[derive(Clone, Debug)]
pub struct PolicyGate {
    ctx: PolicyContext,
}

impl PolicyGate {
    pub fn new(ctx: PolicyContext) -> Result<Self, PolicyGateError> {
        if !ctx.cap_mask.valid_for_kind(ctx.kind) {
            return Err(PolicyGateError::InvalidCapMask(ctx.kind));
        }
        if !ctx.permission_mode.allows_isolation(ctx.isolation_mode) {
            return Err(PolicyGateError::FullAccessRequiresWorktree);
        }
        Ok(Self { ctx })
    }

    pub fn context(&self) -> &PolicyContext {
        &self.ctx
    }

    pub fn evaluate_command(&self, command: &str, cwd: &Path) -> GateDecision {
        let risk = review_command(command);
        let core_decision = self
            .ctx
            .permission_mode
            .evaluate_command(self.ctx.kind, command);
        if matches!(risk, CommandRisk::Blocked) || core_decision == CommandDecision::Blocked {
            return GateDecision::Blocked {
                reason: "Blocked catastrophic or forbidden command".into(),
            };
        }
        if !self.ctx.scope.can_read(cwd) {
            return self.sandbox_denial("Command cwd escapes active sandbox");
        }
        match risk {
            CommandRisk::Blocked => GateDecision::Blocked {
                reason: "Blocked catastrophic command".into(),
            },
            CommandRisk::Approval(action, reason) => {
                if self.ctx.kind.is_read_only() || self.ctx.scope.is_in_reference_dir(cwd) {
                    GateDecision::Blocked {
                        reason: format!("Read-only boundary blocks action '{action}': {reason}"),
                    }
                } else if self.ctx.permission_mode == PermissionMode::FullAccess {
                    GateDecision::Allow
                } else {
                    GateDecision::RequiresApproval {
                        action,
                        reason: reason.into(),
                    }
                }
            }
            CommandRisk::Inspect(words) => self.inspect_command(&words, cwd, core_decision),
        }
    }

    pub fn evaluate_write(&self, target_path: &Path) -> GateDecision {
        if self.ctx.kind.is_read_only() || !self.ctx.cap_mask.contains(CapMask::WRITE) {
            return GateDecision::Blocked {
                reason: format!("Read-only process {} cannot write files", self.ctx.kind),
            };
        }
        if let Err(err) = self.ctx.scope.check_write(target_path) {
            return GateDecision::Blocked {
                reason: err.to_string(),
            };
        }
        match self
            .ctx
            .permission_mode
            .evaluate_write(self.ctx.kind, false)
        {
            CommandDecision::Allow => GateDecision::Allow,
            CommandDecision::RequiresApproval => GateDecision::RequiresApproval {
                action: "workspace_write",
                reason: "Writing workspace files requires approval in ask mode".into(),
            },
            CommandDecision::Blocked => GateDecision::Blocked {
                reason: "Write blocked by permission policy".into(),
            },
        }
    }

    pub fn evaluate_capability(&self, required: CapMask) -> GateDecision {
        if self.ctx.cap_mask.contains(required) && self.ctx.cap_mask.valid_for_kind(self.ctx.kind) {
            GateDecision::Allow
        } else {
            GateDecision::Blocked {
                reason: format!("Process {} lacks required capability mask", self.ctx.kind),
            }
        }
    }

    fn inspect_command(
        &self,
        words: &[String],
        cwd: &Path,
        core_decision: CommandDecision,
    ) -> GateDecision {
        let mutating = is_mutating_command(words);
        if mutating && self.ctx.kind.is_read_only() {
            return GateDecision::Blocked {
                reason: format!(
                    "Read-only process {} cannot run mutating commands",
                    self.ctx.kind
                ),
            };
        }
        if mutating && self.ctx.scope.is_in_reference_dir(cwd) {
            return GateDecision::Blocked {
                reason: "Cannot run mutating command inside read-only reference directory".into(),
            };
        }
        if let Some(denial) = self.check_word_paths(words, cwd, mutating) {
            return denial;
        }
        match core_decision {
            CommandDecision::Allow => GateDecision::Allow,
            CommandDecision::RequiresApproval => GateDecision::RequiresApproval {
                action: "command_execution",
                reason: "Command execution requires approval in current permission mode".into(),
            },
            CommandDecision::Blocked => GateDecision::Blocked {
                reason: "Command blocked by policy".into(),
            },
        }
    }

    fn check_word_paths(
        &self,
        words: &[String],
        cwd: &Path,
        mutating: bool,
    ) -> Option<GateDecision> {
        for (idx, raw) in words.iter().enumerate() {
            let token = extract_path_token(raw);
            if token == "/dev/null" || is_windows_flag(token) {
                continue;
            }
            if token.starts_with(['~', '\\']) || token.starts_with("//") {
                return Some(self.sandbox_denial("Command references path outside sandbox"));
            }
            let p = Path::new(token);
            let candidate = cwd.join(p);
            let bare = !looks_like_path(token);
            let real = if bare {
                if idx == 0 || token.is_empty() {
                    continue;
                }
                // 仅缺失的裸名可视作普通参数。悬空链接不能回退到父目录。
                let result = match std::fs::symlink_metadata(&candidate) {
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => Err(err),
                    Ok(_) => dunce::canonicalize(&candidate),
                };
                match result {
                    Ok(real) => real,
                    Err(err) => {
                        return Some(GateDecision::Blocked {
                            reason: err.to_string(),
                        });
                    }
                }
            } else if let Some(real) = resolve_physical(&candidate) {
                real
            } else {
                return Some(self.sandbox_denial("Command references unresolvable path"));
            };
            if idx == 0 && is_known_executable(p, &real) {
                continue;
            }
            if mutating && self.ctx.scope.is_in_reference_dir(&real) {
                return Some(GateDecision::Blocked {
                    reason: format!(
                        "Write blocked in read-only reference directory: {}",
                        real.display()
                    ),
                });
            }
            if !self.ctx.scope.can_read(&real) {
                let reason = "Command accesses path outside active sandbox";
                return Some(if bare {
                    GateDecision::Blocked {
                        reason: reason.into(),
                    }
                } else {
                    self.sandbox_denial(reason)
                });
            }
        }
        None
    }

    fn sandbox_denial(&self, reason: &str) -> GateDecision {
        // FullAccess 与只读进程下路径沙箱为永久硬底线，绝不放行。
        if self.ctx.permission_mode == PermissionMode::FullAccess || self.ctx.kind.is_read_only() {
            GateDecision::Blocked {
                reason: reason.into(),
            }
        } else {
            GateDecision::RequiresApproval {
                action: "outside_workspace",
                reason: reason.into(),
            }
        }
    }
}
