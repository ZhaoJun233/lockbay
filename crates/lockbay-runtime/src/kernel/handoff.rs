use super::{
    exec_handle::RootState,
    finalize::terminate_exhausted_goal,
    root_guard::{RootConfig, spawn_root},
    rpc_wire::KernelNotice,
    service::KernelInner,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use lockbay_core::{GoalId, ProcessId, ProcessState, TranscriptKind};
use lockbay_store::{NewGoalHandoff, NewTranscriptEvent, ProcessStatePatch};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
};

pub(super) const MAX_AUTO_HANDOFFS: u32 = 5;
pub(super) const PERMISSION_HANDOFF_REASON: &str = "permission_changed";
pub(super) fn state_only(next_state: ProcessState) -> ProcessStatePatch {
    ProcessStatePatch {
        next_state,
        worktree_path: None,
        snapshot_commit: None,
        exit_summary: None,
    }
}
pub(super) fn record_status_event(
    inner: &KernelInner,
    db: &std::path::Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    payload: serde_json::Value,
) {
    let _ = inner.append_and_publish_transcript(
        db,
        &NewTranscriptEvent {
            goal_id: goal_id.clone(),
            process_id: proc_id.clone(),
            kind: TranscriptKind::Status,
            payload_json: payload.to_string(),
        },
    );
}

pub(super) use super::reap::reap_in_db;
/// 原子执行 Root 接力交接：同时严格按 Goal 串行化，避免与权限变更或派生并发竞争。
pub(super) fn perform_handoff(
    inner: &Arc<KernelInner>,
    goal_id: &GoalId,
    expected_proc: &ProcessId,
    reason: &str,
) -> Result<Option<ProcessView>> {
    let lock = inner.coord.goal_lock(goal_id);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    perform_handoff_locked(inner, goal_id, expected_proc, reason)
}

pub(super) fn preserve_worktree_path(
    cfg: &RootConfig,
    proc_id: &ProcessId,
) -> Result<Option<PathBuf>> {
    if cfg.isolation_mode != lockbay_core::IsolationMode::Worktree {
        return Ok(None);
    }
    let board = lockbay_store::Blackboard::read_snapshot(&cfg.db_path)
        .map_err(|e| E::Conflict(e.to_string()))?;
    let proc = board
        .get_process(proc_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(proc_id.to_string()))?;
    let Some(path) = proc.worktree_path.map(PathBuf::from) else {
        return Ok(None);
    };
    if !path.metadata()?.is_dir() {
        return Err(E::Conflict("invalid worktree directory".into()));
    }
    Ok(Some(path))
}

pub(super) fn perform_handoff_locked(
    inner: &Arc<KernelInner>,
    goal_id: &GoalId,
    expected_proc: &ProcessId,
    reason: &str,
) -> Result<Option<ProcessView>> {
    if inner.is_shutting_down() {
        return Err(E::Conflict("Daemon is shutting down".into()));
    }
    let existing = inner
        .roots
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(goal_id)
        .cloned();
    let Some(existing) = existing else {
        return Ok(None);
    };
    let (matches, busy) = {
        let live = existing.lock().unwrap_or_else(|e| e.into_inner());
        let matches = live.process_id == *expected_proc && !live.cancel.load(Ordering::Acquire);
        let busy = reason == "turn_limit" && live.state == RootState::Running && live.turn_scoped();
        (matches, busy)
    };
    if !matches {
        return Ok(None);
    }
    if busy {
        return Err(E::Conflict("Root is busy running a turn".into()));
    }
    let old_arc = {
        let mut guard = inner.roots.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get(goal_id) {
            Some(cur) if Arc::ptr_eq(cur, &existing) => guard.remove(goal_id),
            _ => None,
        }
    };
    let Some(old_arc) = old_arc else {
        return Ok(None);
    };
    let (cfg, old_gen, turns, elapsed_ms) = {
        let mut live = old_arc.lock().unwrap_or_else(|e| e.into_inner());
        let ms = live.clock.elapsed_ms();
        live.kill_tree();
        (live.config.clone(), live.generation, live.turns, ms)
    };
    inner.budgets.add_retired_ms(goal_id, elapsed_ms);
    inner.tokens.revoke_process(expected_proc);
    cfg.terminals
        .mark_process_channel_ended(expected_proc.as_safe_id());
    let preserved_wt = preserve_worktree_path(&cfg, expected_proc)?;

    let mut board = crate::kernel::board_pool::checkout(&cfg.db_path).map_err(map_board_err)?;
    let auto_count = board
        .list_goal_handoffs(goal_id)
        .map_err(map_board_err)?
        .into_iter()
        .filter(|h| h.reason != PERMISSION_HANDOFF_REASON)
        .count() as u32;
    let exhausted = reason != PERMISSION_HANDOFF_REASON && auto_count >= MAX_AUTO_HANDOFFS - 1;
    let failed_exit = matches!(reason, "unexpected_exit" | "protocol_failed") || exhausted;
    let finished_state = if failed_exit {
        ProcessState::Failed
    } else {
        ProcessState::Completed
    };
    let summary = if exhausted {
        format!("Exceeded maximum automatic handoff generations ({reason})")
    } else {
        format!("Handed off generation {old_gen} ({reason})")
    };
    reap_in_db(
        inner,
        &mut board,
        &cfg.workspace_id,
        expected_proc,
        (finished_state, summary),
    )?;
    let Some(goal) = board.get_goal(goal_id).map_err(map_board_err)? else {
        return Ok(None);
    };
    if goal.state.is_terminal() {
        inner.prune_transcript_if_idle(goal_id);
        return Ok(None);
    }
    if super::budget_guard::budget_exhausted(&board, &cfg.db_path, goal_id, expected_proc)? {
        drop(board);
        super::budget_guard::terminate_budget_exhausted(inner, &cfg, goal_id, expected_proc)?;
        return Ok(None);
    }
    if exhausted {
        drop(board);
        terminate_exhausted_goal(inner, &cfg, goal_id)?;
        return Ok(None);
    }

    let snapshot_raw = json!({
        "goal_prompt": cfg.prompt,
        "previous_process_id": expected_proc.as_str(),
        "from_generation": old_gen,
        "to_generation": old_gen + 1,
        "reason": reason,
        "turns_completed": turns,
    })
    .to_string();
    let snapshot = super::redaction::project_payload_json(TranscriptKind::Handoff, &snapshot_raw);
    let next_root = super::root_guard::allocate_root_id()?;
    let handoff = super::control_events::record_goal_handoff(
        inner,
        &mut board,
        &next_root,
        &NewGoalHandoff {
            handoff_id: format!("ho-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
            goal_id: goal_id.clone(),
            reason: reason.into(),
            snapshot_json: snapshot.clone(),
        },
    )?;
    let updated_goal = board
        .get_goal(goal_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing("Goal disappeared during handoff".into()))?;
    drop(board);

    let handoff_prompt = format!("[HANDOFF gen={}] {snapshot}", handoff.to_generation);
    let (_new_arc, new_proc) = spawn_root(
        inner,
        cfg.clone(),
        (handoff.to_generation, next_root),
        &handoff_prompt,
        preserved_wt.as_deref().map(Path::new),
    )?;
    if let Ok(new_pid) = new_proc.process_id.parse::<ProcessId>() {
        let _ = inner.append_and_publish_transcript(
            &cfg.db_path,
            &NewTranscriptEvent {
                goal_id: goal_id.clone(),
                process_id: new_pid,
                kind: TranscriptKind::Handoff,
                payload_json: snapshot,
            },
        );
    }
    let new_root_pid = Some(new_proc.process_id.clone());
    let view =
        super::session_meta::goal_view_with_meta_db(&cfg.db_path, updated_goal, new_root_pid)?;
    inner.emit(KernelNotice::GoalUpdated {
        workspace_id: cfg.workspace_id,
        payload: view,
    });
    Ok(Some(new_proc))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        exec_handle::RootState,
        runner::in_memory::InMemoryRunner,
        service::AgentOsKernel,
        wire::{CreateGoalRequest, GoalMessageRequest},
    };
    use std::sync::Arc;

    fn custom_cmd() -> String {
        let exe = dunce::canonicalize(
            std::env::current_exe().unwrap_or_else(|e| panic!("current exe: {e}")),
        )
        .unwrap_or_else(|e| panic!("canonicalize exe: {e}"));
        format!("\"{}\"", exe.display())
    }

    #[test]
    fn turn_limit_handoff_replaces_root_through_execution_runner() {
        let temp = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
        let repo = dunce::canonicalize(temp.path()).unwrap_or_else(|e| panic!("{e}"));
        let data = repo.join("data");
        std::fs::create_dir_all(&data).unwrap_or_else(|e| panic!("{e}"));
        let ws = lockbay_core::WorkspaceId::for_resolved_root(
            repo.to_str().unwrap_or_else(|| panic!("non-utf8 repo")),
        )
        .to_string();
        let mut kernel = AgentOsKernel::new(data, 0, None);
        kernel.inner.force_reconciled_for_test(&ws, 1);
        let runner = Arc::new(InMemoryRunner::blocking());
        Arc::get_mut(&mut kernel.inner)
            .unwrap_or_else(|| panic!("kernel inner not unique"))
            .runner = runner.clone();
        let created = kernel
            .create_goal(
                &ws,
                &repo,
                crate::manual::Terminals::default(),
                CreateGoalRequest {
                    title: "handoff-runner".into(),
                    prompt: "initial".into(),
                    preset_id: "custom".into(),
                    model_name: None,
                    reasoning_effort: None,
                    custom_cmd: Some(custom_cmd()),
                    permission_mode: "auto".into(),
                    isolation_mode: "shared_read_write".into(),
                    reference_dirs: Vec::new(),
                    usage_limits: None,
                    max_turns: Some(1),
                    context_threshold_pct: None,
                    max_exec_ms: None,
                },
            )
            .unwrap_or_else(|e| panic!("create goal failed: {e}"));
        let goal_id: GoalId = created.goal_id.parse().unwrap_or_else(|e| panic!("{e}"));
        let old_pid: ProcessId = created
            .root_process_id
            .as_deref()
            .unwrap_or_else(|| panic!("missing root pid"))
            .parse()
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(runner.spawned_count(), 1);
        assert_eq!(runner.active_count(), 1);
        assert_eq!(runner.terminated_count(), 0);

        let updated = kernel
            .send_goal_message(
                &repo,
                &goal_id,
                GoalMessageRequest {
                    content: "trigger handoff".into(),
                },
            )
            .unwrap_or_else(|e| panic!("handoff send failed: {e}"));
        assert_eq!(updated.generation, 2);
        assert_eq!(runner.spawned_count(), 2, "handoff must spawn via runner");
        assert_eq!(runner.terminated_count(), 1, "old root must be reclaimed");
        assert_eq!(runner.active_count(), 1);
        let arc = kernel
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&goal_id)
            .cloned()
            .unwrap_or_else(|| panic!("missing successor root"));
        {
            let live = arc.lock().unwrap_or_else(|e| e.into_inner());
            assert_ne!(live.process_id, old_pid);
            assert_eq!(live.generation, 2);
            assert_eq!(live.exec_seq, 1);
            assert_eq!(live.state, RootState::Running);
            assert_eq!(live.turns, 2);
        }
        {
            let mut live = arc.lock().unwrap_or_else(|e| e.into_inner());
            live.kill_tree();
        }
        assert_eq!(runner.terminated_count(), 2);
        assert_eq!(runner.active_count(), 0);
    }
}
