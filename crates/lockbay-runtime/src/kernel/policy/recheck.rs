use super::super::{policy_gate::PolicyContext, service::KernelInner, token::ProcessClaims};
use super::{
    decision::{PolicyDecision, PolicyDecisionKind},
    error::PolicyError,
    initial::evaluate_in_scope,
    scope::{self, ScopeOutcome},
    verify,
};
use std::{path::Path, sync::Arc};

/// 批准唤醒后的二次复核：停机、令牌/进程/代次/预算任一失效一律拒绝。
pub(super) fn recheck_after_approval(
    inner: &Arc<KernelInner>,
    claims: &ProcessClaims,
    repo_root: &Path,
    initial: PolicyDecision,
    (command, cwd): (&str, &str),
) -> Result<PolicyDecision, PolicyError> {
    if inner.is_shutting_down() {
        return Err(PolicyError::ShuttingDown);
    }
    let verified = verify::verify_exec(inner, claims, repo_root, true)?;
    if !verified.budget_allows {
        return Ok(initial
            .blocked_after("Goal usage budget exhausted or settlement pending after approval"));
    }
    let ScopeOutcome::Ready(scope) =
        scope::resolve(repo_root, &verified.goal, &verified.process, cwd)?
    else {
        return Ok(initial.blocked_after("Command cwd changed during approval"));
    };
    let decision = recheck_command(
        initial,
        PolicyContext {
            kind: claims.kind,
            cap_mask: claims.cap_mask,
            permission_mode: verified.goal.permission_mode,
            isolation_mode: verified.process.isolation_mode,
            scope: scope.scope,
        },
        command,
        &scope.canonical_cwd,
    )?;
    if inner.is_shutting_down() {
        return Err(PolicyError::ShuttingDown);
    }
    Ok(decision)
}

fn recheck_command(
    initial: PolicyDecision,
    context: PolicyContext,
    command: &str,
    cwd: &Path,
) -> Result<PolicyDecision, PolicyError> {
    if cwd.to_str() != Some(&initial.canonical_cwd) {
        return Ok(initial.blocked_after("Command cwd changed during approval"));
    }
    let current = evaluate_in_scope(context, command, cwd)?;
    if current.kind == PolicyDecisionKind::Blocked {
        return Ok(current);
    }
    if current.kind != PolicyDecisionKind::RequiresApproval
        || current.action != initial.action
        || current.reason != initial.reason
    {
        return Ok(current.blocked_after("Command scope or action changed during approval"));
    }
    Ok(PolicyDecision {
        kind: PolicyDecisionKind::Allow,
        action: None,
        reason: "Approved by desktop operator and re-verified".into(),
        ..current
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        paths::PathScope,
        policy_gate::{GateDecision, PolicyGate},
    };
    use lockbay_core::{CapMask, IsolationMode, PermissionMode, ProcessKind};
    use std::{fs, io};
    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn context(root: &Path, kind: ProcessKind, permission_mode: PermissionMode) -> PolicyContext {
        PolicyContext {
            kind,
            cap_mask: CapMask::for_kind(kind),
            permission_mode,
            isolation_mode: IsolationMode::Worktree,
            scope: PathScope::new(root, vec![]).unwrap_or_else(|err| panic!("scope: {err}")),
        }
    }

    fn link_dir(target: &Path, link: &Path) -> io::Result<()> {
        #[cfg(windows)]
        {
            junction::create(target, link)
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(target, link)
        }
    }

    #[test]
    fn bare_directory_targets_obey_scope_for_all_roles() -> TestResult {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("repo");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(root.join("src"))?;
        fs::create_dir(&outside)?;
        fs::write(root.join("README.md"), "ok")?;
        link_dir(&outside, &root.join("escape"))?;
        for kind in [
            ProcessKind::Probe,
            ProcessKind::Reviewer,
            ProcessKind::Root,
            ProcessKind::Worker,
        ] {
            let ctx = context(&root, kind, PermissionMode::Auto);
            let gate = PolicyGate::new(ctx.clone())?;
            for command in [
                "ls escape",
                "rg pattern escape",
                "git -C escape status",
                "git --work-tree=escape status",
            ] {
                assert!(
                    matches!(
                        gate.evaluate_command(command, &root),
                        GateDecision::Blocked { .. }
                    ),
                    "{kind} {command}"
                );
            }
            for command in ["ls -la", "git status", "rg pattern src", "cat README.md"] {
                assert_eq!(
                    evaluate_in_scope(ctx.clone(), command, &root)?.kind,
                    PolicyDecisionKind::Allow,
                    "{kind} {command}"
                );
            }
        }
        fs::remove_dir(&outside)?;
        let gate = PolicyGate::new(context(&root, ProcessKind::Root, PermissionMode::Auto))?;
        assert!(matches!(
            gate.evaluate_command("ls escape", &root),
            GateDecision::Blocked { .. }
        ));
        Ok(())
    }

    #[test]
    fn bare_file_links_block_read_only_roles() -> TestResult {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("repo");
        fs::create_dir(&root)?;
        let file = tmp.path().join("outside.txt");
        fs::write(&file, "outside")?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&file, root.join("link"))?;
        #[cfg(windows)]
        if let Err(err) = std::os::windows::fs::symlink_file(&file, root.join("link")) {
            if err.raw_os_error() == Some(1314) {
                eprintln!("File symlink test skipped: {err}");
                return Ok(());
            }
            return Err(err.into());
        }
        for kind in [ProcessKind::Probe, ProcessKind::Reviewer] {
            let ctx = context(&root, kind, PermissionMode::Auto);
            for command in ["cat link", "head link"] {
                assert_eq!(
                    evaluate_in_scope(ctx.clone(), command, &root)?.kind,
                    PolicyDecisionKind::Blocked
                );
            }
        }
        Ok(())
    }

    #[test]
    fn approval_rechecks_argument_after_link_retarget() -> TestResult {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("repo");
        let inside = root.join("inside");
        let outside = tmp.path().join("outside");
        for dir in [&inside, &outside] {
            fs::create_dir_all(dir)?;
            fs::write(dir.join("data"), "test")?;
        }
        let link = root.join("target");
        link_dir(&inside, &link)?;
        let command = "cat target/data";
        let fresh = || context(&root, ProcessKind::Root, PermissionMode::Ask);
        let initial = evaluate_in_scope(fresh(), command, &root)?;
        assert_eq!(initial.kind, PolicyDecisionKind::RequiresApproval);
        assert_eq!(initial.action.as_deref(), Some("command_execution"));
        assert_eq!(
            recheck_command(initial.clone(), fresh(), command, &root)?.kind,
            PolicyDecisionKind::Allow
        );
        #[cfg(windows)]
        fs::remove_dir(&link)?;
        #[cfg(unix)]
        fs::remove_file(&link)?;
        link_dir(&outside, &link)?;
        assert_eq!(
            evaluate_in_scope(fresh(), command, &root)?
                .action
                .as_deref(),
            Some("outside_workspace")
        );
        assert_eq!(
            recheck_command(initial, fresh(), command, &root)?.kind,
            PolicyDecisionKind::Blocked
        );
        Ok(())
    }
}
