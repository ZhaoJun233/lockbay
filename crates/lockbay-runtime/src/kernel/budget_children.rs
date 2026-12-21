use super::{
    budget_tracker::flush_usage_state,
    handoff::{reap_in_db, record_status_event},
    review_bundle::remove_review_bundle,
    service::KernelInner,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_core::{GoalId, ProcessId, ProcessState};
use serde_json::json;
use std::{collections::HashSet, path::Path, sync::Arc};

pub(super) fn kill_over_budget_children(
    inner: &Arc<KernelInner>,
    repo_root: &Path,
    db: &Path,
) -> Result<(HashSet<GoalId>, usize)> {
    let mut kills = 0usize;
    let mut active_goals = HashSet::new();
    for arc in inner.children.all_handles() {
        let expired = {
            let c = arc
                .lock()
                .map_err(|_| E::Conflict("child lock poisoned".into()))?;
            if c.db_path != db {
                continue;
            }
            active_goals.insert(c.goal_id.clone());
            c.max_exec_ms
                .filter(|&limit| c.clock.elapsed_ms() >= limit)
                .map(|_| {
                    (
                        c.process_id.clone(),
                        c.goal_id.clone(),
                        c.workspace_id.clone(),
                    )
                })
        };
        if let Some((pid, gid, ws)) = expired
            && let Some(removed) = inner.children.remove(&pid)
        {
            let elapsed = {
                let mut c = removed
                    .lock()
                    .map_err(|_| E::Conflict("child lock poisoned".into()))?;
                let ms = c.clock.elapsed_ms();
                c.kill_tree();
                ms
            };
            inner.budgets.add_retired_ms(&gid, elapsed);
            inner.tokens.revoke_process(&pid);
            flush_usage_state(db, &gid, &pid)?;
            reap_victim(inner, db, &ws, &pid, "Child execution time budget exceeded")?;
            remove_review_bundle(repo_root, &gid, &pid);
            record_status_event(
                inner,
                db,
                &gid,
                &pid,
                json!({ "event": "child_budget_exceeded", "process_id": pid.as_str() }),
            );
            inner.children.notify_changed();
            kills += 1;
        }
    }
    Ok((active_goals, kills))
}

pub(super) fn mark_victim_failed(
    inner: &Arc<KernelInner>,
    db: &Path,
    pid: &ProcessId,
    summary: &str,
) -> Result<bool> {
    inner.with_board(db, |board| {
        board.cancel_open_asks(pid).map_err(map_board_err)?;
        super::reap::mark_failed_in_db(board, pid, (ProcessState::Failed, summary.to_owned()))
    })
}

fn reap_victim(
    inner: &Arc<KernelInner>,
    db: &Path,
    ws: &str,
    pid: &ProcessId,
    summary: &str,
) -> Result<()> {
    inner.with_board(db, |board| {
        board.cancel_open_asks(pid).map_err(map_board_err)?;
        reap_in_db(
            inner,
            board,
            ws,
            pid,
            (ProcessState::Failed, summary.to_owned()),
        )
    })
}
