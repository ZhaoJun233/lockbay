#[path = "exit_merge_ask.rs"]
mod ask;
#[path = "exit_merge_frames.rs"]
mod frames;
#[path = "exit_merge_probe.rs"]
mod probe;

pub(super) use ask::defer_for_open_ask;
pub(super) use frames::{TerminalFrameOutcome, verdict_satisfied};
pub(super) use probe::probe_root_exit;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ExitProbe {
    pub stale: bool,
    pub exited: bool,
    pub exit_code: Option<i32>,
    pub exit_success: bool,
    pub turn_scoped: bool,
}

impl ExitProbe {
    pub(super) fn stale() -> Self {
        Self {
            stale: true,
            exited: false,
            exit_code: None,
            exit_success: false,
            turn_scoped: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ExitRole {
    RootTurnScoped,
    RootPersistent,
    DerivedChild,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ExitSignals {
    pub exited: bool,
    pub exit_success: bool,
    pub exit_code: Option<i32>,
    pub protocol_terminal: bool,
    pub stderr_present: bool,
    pub cancelled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ExitDisposition {
    Cancelled,
    Completed,
    IdleForTurn,
    Handoff {
        reason: &'static str,
        detail: String,
    },
    Failed {
        summary: String,
    },
}

fn code_label(signals: &ExitSignals) -> String {
    signals
        .exit_code
        .map(|code| code.to_string())
        .unwrap_or_else(|| "none".to_owned())
}

fn stderr_suffix(signals: &ExitSignals) -> &'static str {
    if signals.stderr_present {
        " stderr=present"
    } else {
        ""
    }
}

fn outcome_label(outcome: TerminalFrameOutcome) -> &'static str {
    match outcome {
        TerminalFrameOutcome::None => "none",
        TerminalFrameOutcome::Success => "success",
        TerminalFrameOutcome::Failed => "failed",
    }
}

/// 合并真实退出状态、协议终帧、stderr 与取消标记；stdout EOF 绝不单独代表进程已退出。
#[cfg(test)]
pub(super) fn merge_exit(signals: ExitSignals, role: ExitRole) -> ExitDisposition {
    let outcome = if signals.protocol_terminal {
        TerminalFrameOutcome::Success
    } else {
        TerminalFrameOutcome::None
    };
    merge_exit_outcome(signals, role, outcome)
}

/// 显式按成功/协议失败/无终帧合并退出语义；协议失败终帧绝不进入 IdleForTurn 或 Completed。
pub(super) fn merge_exit_outcome(
    signals: ExitSignals,
    role: ExitRole,
    outcome: TerminalFrameOutcome,
) -> ExitDisposition {
    if signals.cancelled {
        return ExitDisposition::Cancelled;
    }
    let detail = format!(
        "stdout_eof exit={} exited={} terminal={}{}",
        code_label(&signals),
        signals.exited,
        outcome_label(outcome),
        stderr_suffix(&signals)
    );
    match role {
        ExitRole::RootPersistent => ExitDisposition::Handoff {
            reason: "unexpected_exit",
            detail,
        },
        ExitRole::RootTurnScoped => match outcome {
            TerminalFrameOutcome::Success if signals.exited && signals.exit_success => {
                ExitDisposition::IdleForTurn
            }
            TerminalFrameOutcome::Failed => ExitDisposition::Handoff {
                reason: "protocol_failed",
                detail,
            },
            _ => ExitDisposition::Handoff {
                reason: "unexpected_exit",
                detail,
            },
        },
        ExitRole::DerivedChild => {
            if outcome == TerminalFrameOutcome::Failed {
                ExitDisposition::Failed {
                    summary: format!(
                        "protocol terminal reported failure (exit {}{})",
                        code_label(&signals),
                        stderr_suffix(&signals)
                    ),
                }
            } else if signals.exited && signals.exit_success {
                ExitDisposition::Completed
            } else {
                ExitDisposition::Failed {
                    summary: format!(
                        "exited with code {}{}",
                        code_label(&signals),
                        stderr_suffix(&signals)
                    ),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signals(exited: bool, success: bool, terminal: bool) -> ExitSignals {
        ExitSignals {
            exited,
            exit_success: success,
            exit_code: success.then_some(0),
            protocol_terminal: terminal,
            stderr_present: false,
            cancelled: false,
        }
    }

    #[test]
    fn stdout_eof_never_stands_for_exit() {
        let eof = ExitSignals {
            exit_code: None,
            ..signals(false, false, true)
        };
        assert!(matches!(
            merge_exit(eof.clone(), ExitRole::RootTurnScoped),
            ExitDisposition::Handoff {
                reason: "unexpected_exit",
                ..
            }
        ));
        assert!(matches!(
            merge_exit(eof, ExitRole::DerivedChild),
            ExitDisposition::Failed { .. }
        ));
    }

    #[test]
    fn turn_scoped_clean_terminal_becomes_idle_without_handoff() {
        let clean = signals(true, true, true);
        assert_eq!(
            merge_exit(clean.clone(), ExitRole::RootTurnScoped),
            ExitDisposition::IdleForTurn
        );
        let missing_terminal = signals(true, true, false);
        assert!(matches!(
            merge_exit(missing_terminal, ExitRole::RootTurnScoped),
            ExitDisposition::Handoff {
                reason: "unexpected_exit",
                ..
            }
        ));
        let failed_exit = ExitSignals {
            exit_success: false,
            exit_code: Some(2),
            ..signals(true, false, true)
        };
        assert!(matches!(
            merge_exit(failed_exit, ExitRole::RootTurnScoped),
            ExitDisposition::Handoff {
                reason: "unexpected_exit",
                ..
            }
        ));
        assert!(matches!(
            merge_exit(clean, ExitRole::RootPersistent),
            ExitDisposition::Handoff {
                reason: "unexpected_exit",
                ..
            }
        ));
    }

    #[test]
    fn cancel_marker_overrides_all_and_stderr_is_merged_into_detail() {
        let cancelled = ExitSignals {
            cancelled: true,
            ..signals(true, true, true)
        };
        for role in [
            ExitRole::RootTurnScoped,
            ExitRole::RootPersistent,
            ExitRole::DerivedChild,
        ] {
            assert_eq!(
                merge_exit(cancelled.clone(), role),
                ExitDisposition::Cancelled
            );
        }
        let warned = ExitSignals {
            stderr_present: true,
            ..signals(true, false, false)
        };
        match merge_exit(warned, ExitRole::RootPersistent) {
            ExitDisposition::Handoff { detail, .. } => assert!(detail.contains("stderr=present")),
            other => panic!("unexpected disposition {other:?}"),
        }
        assert_eq!(
            merge_exit(signals(true, true, false), ExitRole::DerivedChild),
            ExitDisposition::Completed
        );
    }

    #[test]
    fn protocol_failure_terminal_never_completes_even_with_exit_zero() {
        let clean_exit = signals(true, true, true);
        assert_eq!(
            merge_exit_outcome(
                clean_exit.clone(),
                ExitRole::RootTurnScoped,
                TerminalFrameOutcome::Failed
            ),
            ExitDisposition::Handoff {
                reason: "protocol_failed",
                detail: "stdout_eof exit=0 exited=true terminal=failed".into(),
            }
        );
        assert_eq!(
            merge_exit_outcome(
                clean_exit,
                ExitRole::DerivedChild,
                TerminalFrameOutcome::Failed
            ),
            ExitDisposition::Failed {
                summary: "protocol terminal reported failure (exit 0)".into(),
            }
        );
    }

    #[test]
    fn ask_deferral_and_reviewer_verdict_gates_are_fail_closed() {
        assert!(verdict_satisfied(false, false));
        assert!(verdict_satisfied(true, true));
        assert!(!verdict_satisfied(true, false));
    }
}
