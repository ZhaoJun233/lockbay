use super::{Fixture, Test};
use crate::kernel::{PolicyEngine, PolicyError, ProcessClaims};
use lockbay_core::{PermissionMode, ProcessKind};
use lockbay_store::usage::Limits;

#[test]
fn stale_generation_sequence_workspace_and_process_claims_are_refused() -> Test {
    let f = Fixture::new(PermissionMode::Auto, Limits::default())?;
    let mut process = f.process(f.root.as_str(), ProcessKind::Root)?;
    process.generation = 2;
    f.create_running(&process)?;
    let previous = f.register_root(&process, 1)?.claims;
    f.kernel.verify_process_claims(&previous, &f.repo)?;
    let live = f
        .kernel
        .inner
        .roots
        .lock()
        .map_err(|_| "root lock")?
        .remove(&f.goal)
        .ok_or("root")?;
    live.lock().map_err(|_| "live root lock")?.kill_tree();
    let claims = f.register_root(&process, 2)?.claims;
    assert!(!f.kernel.tokens().is_active(&previous));
    let engine = PolicyEngine::new(&f.kernel);
    engine.verify_active_exec(&claims, &f.repo)?;
    let (probe, _) = f.start_child("proc-probe", ProcessKind::Probe)?;
    let (other, _) = f.start_child("proc-other", ProcessKind::Reviewer)?;
    engine.verify_active_exec(&probe.claims, &f.repo)?;
    engine.verify_active_exec(&other.claims, &f.repo)?;
    let replay = ProcessClaims {
        process_id: other.claims.process_id,
        ..probe.claims
    };
    for (attempt, expected) in [
        (
            ProcessClaims {
                generation: 1,
                ..claims.clone()
            },
            "generation",
        ),
        (previous, "inactive or superseded"),
        (
            ProcessClaims {
                workspace_id: "ws-other".into(),
                ..claims.clone()
            },
            "workspace",
        ),
        (replay, "kind does not match"),
    ] {
        let result = engine.verify_active_exec(&attempt, &f.repo);
        assert!(
            matches!(result, Err(PolicyError::Forbidden(ref reason)) if reason.contains(expected)),
            "{result:?}"
        );
    }
    engine.verify_active_exec(&claims, &f.repo)?;
    Ok(())
}
