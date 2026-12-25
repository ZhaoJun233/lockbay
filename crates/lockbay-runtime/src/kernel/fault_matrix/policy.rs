use super::{Fixture, Test};
use crate::kernel::{
    CommandClass, PolicyApprovalEvent, PolicyDecisionKind, PolicyEngine, PolicyError,
    PolicyRequest, ProcessClaims, budget_tracker::UsageSession,
};
use lockbay_core::{PermissionMode, ProcessKind, UsageReport, UsageSettlement};
use lockbay_store::usage::Limits;
use std::{fs, path::Path, sync::Arc};
use tokio::sync::mpsc;

fn link(target: &Path, path: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        junction::create(target, path)
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, path)
    }
}

fn request(
    f: &Fixture,
    claims: &ProcessClaims,
    command: &str,
) -> (PolicyRequest, mpsc::UnboundedReceiver<PolicyApprovalEvent>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (
        PolicyRequest {
            claims: claims.clone(),
            repo_root: f.repo.clone(),
            command: command.into(),
            cwd: ".".into(),
            notify: Some(Arc::new(move |event| {
                tx.send(event)
                    .unwrap_or_else(|_| panic!("approval observer disconnected"));
            })),
        },
        rx,
    )
}

#[tokio::test(start_paused = true)]
async fn probe_and_reviewer_cannot_escalate_to_operator_approval() -> Test {
    let outside = tempfile::tempdir()?;
    for mode in [PermissionMode::Auto, PermissionMode::Ask] {
        let f = Fixture::new(mode, Limits::default())?;
        f.start_root()?;
        link(outside.path(), &f.repo.join("escape"))?;
        let engine = PolicyEngine::new(&f.kernel);
        for (id, kind) in [
            ("proc-probe", ProcessKind::Probe),
            ("proc-review", ProcessKind::Reviewer),
        ] {
            let (session, _) = f.start_child(id, kind)?;
            let claims = &session.claims;
            engine.verify_active_exec(claims, &f.repo)?;
            if mode == PermissionMode::Auto {
                let (read, _rx) = request(&f, claims, "ls -la");
                let decision = engine.evaluate(read).await?;
                assert_eq!(decision.kind, PolicyDecisionKind::Allow);
                assert_eq!(decision.command_class, CommandClass::ReadOnly);
                assert!(!decision.write_allowed);
            }
            for command in [
                "touch file",
                "unknown-tool",
                "echo data > file",
                "ls escape",
                "git -C escape status",
                "sudo ls",
            ] {
                let (req, mut events) = request(&f, claims, command);
                let decision = engine.evaluate(req).await?;
                assert_eq!(
                    decision.kind,
                    PolicyDecisionKind::Blocked,
                    "{kind} {mode} {command}"
                );
                assert_eq!(decision.command_class, CommandClass::Blocked);
                assert!(!decision.write_allowed && decision.action.is_none());
                assert!(decision.budget_allows);
                assert!(
                    events.try_recv().is_err(),
                    "unexpected approval for {command}"
                );
                assert!(engine.pending_approvals(&f.ws).is_empty());
                if command == "ls escape" {
                    assert!(
                        decision.reason.contains("outside active sandbox"),
                        "{decision:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Change {
    None,
    Redirect,
    Revoke,
    Exhaust,
    Close,
    Shutdown,
}

#[tokio::test(start_paused = true)]
async fn approved_command_rechecks_paths_token_budget_workspace_and_shutdown() -> Test {
    use Change::*;
    for change in [None, Redirect, Revoke, Exhaust, Close, Shutdown] {
        let f = Fixture::new(
            PermissionMode::Ask,
            Limits {
                tokens: Some(3),
                cost: Option::None,
            },
        )?;
        let claims = f.start_root()?.claims;
        let outside = tempfile::tempdir()?;
        let inside = f.repo.join("inside");
        let target = f.repo.join("target");
        fs::create_dir(&inside)?;
        for dir in [inside.as_path(), outside.path()] {
            fs::write(dir.join("data"), "sample")?;
        }
        link(&inside, &target)?;
        let (req, mut events) = request(&f, &claims, "cat target/data");
        let kernel = f.kernel.clone();
        let task = tokio::spawn(async move { PolicyEngine::new(&kernel).evaluate(req).await });
        let Some(PolicyApprovalEvent::Requested(ticket)) = events.recv().await else {
            return Err(format!("expected approval, got {:?}", task.await?).into());
        };
        assert_eq!(ticket.process_id, claims.process_id.as_str());
        assert_eq!(
            (ticket.generation, ticket.exec_seq),
            (claims.generation, claims.exec_seq)
        );
        assert_eq!(ticket.exact_command, "cat target/data");
        assert_eq!(Path::new(&ticket.canonical_cwd), f.repo);
        assert_eq!(ticket.action, "command_execution");
        assert_eq!(
            f.kernel.pending_policy_approvals(&f.ws),
            std::slice::from_ref(&ticket)
        );
        assert!(!task.is_finished());
        check_unlocked(&f)?;
        // The current-thread executor cannot resume the ticket until this task yields.
        f.kernel
            .decide_policy_approval(&f.ws, &ticket.request_id, true)?;
        match change {
            None => {}
            Redirect => {
                #[cfg(windows)]
                fs::remove_dir(&target)?;
                #[cfg(unix)]
                fs::remove_file(&target)?;
                link(outside.path(), &target)?;
            }
            Revoke => assert!(f.kernel.tokens().revoke_process(&f.root)),
            Exhaust => {
                let mut meter = UsageSession::new(&f.db, &f.goal, &f.root);
                meter.ingest_settlement(&UsageSettlement {
                    request_id: "during-approval".into(),
                    tokens: UsageReport::Estimated(3),
                    cost: UsageReport::Missing,
                })?;
                assert!(f.board()?.goal_usage_report(&f.goal)?.exhausted());
            }
            Close => f.kernel.close_workspace(&f.ws),
            Shutdown => f.kernel.begin_instance_shutdown(),
        }
        assert!(
            matches!(events.try_recv()?, PolicyApprovalEvent::Resolved(done) if done.approved == Some(true) && done.request_id == ticket.request_id)
        );
        let result = task.await?;
        match change {
            None => assert_eq!(result?.kind, PolicyDecisionKind::Allow),
            Redirect | Exhaust => {
                let decision = result?;
                assert_eq!(decision.kind, PolicyDecisionKind::Blocked, "{change:?}");
                let reason = if matches!(change, Exhaust) {
                    "budget exhausted"
                } else {
                    "scope or action changed"
                };
                assert!(decision.reason.contains(reason), "{decision:?}");
            }
            Revoke | Close => assert!(
                matches!(result, Err(PolicyError::Forbidden(_))),
                "{change:?}: {result:?}"
            ),
            Shutdown => assert_eq!(result, Err(PolicyError::ShuttingDown)),
        }
        assert!(f.kernel.pending_policy_approvals(&f.ws).is_empty());
        if matches!(change, Exhaust) {
            let (req, mut pending) = request(&f, &claims, "cat target/data");
            let fresh = f.kernel.evaluate_policy(req).await?;
            assert_eq!(fresh.kind, PolicyDecisionKind::Blocked);
            assert!(!fresh.budget_allows);
            assert!(pending.try_recv().is_err());
        }
    }
    Ok(())
}

fn check_unlocked(f: &Fixture) -> Test {
    let inner = &f.kernel.inner;
    let live = inner
        .roots
        .try_lock()
        .map_err(|_| "root registry held during approval")?
        .get(&f.goal)
        .cloned()
        .ok_or("root")?;
    assert!(live.try_lock().is_ok());
    assert!(inner.active_exec_keys.try_lock().is_ok());
    assert!(inner.workspace_leases.try_lock().is_ok());
    assert!(inner.coord.goal_lock(&f.goal).try_lock().is_ok());
    assert!(inner.coord.cleanup_lock(&f.goal).try_lock().is_ok());
    let conn = rusqlite::Connection::open(&f.db)?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK;")?;
    Ok(())
}
