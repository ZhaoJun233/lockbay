use super::{
    child_spawn::{ChildSpawnInput, spawn_child},
    phase2_wire::{
        AwaitProcessesRequest, AwaitProcessesResponse, ForkWorkerRequest, SpawnProbeRequest,
    },
    service::AgentOsKernel,
    token::ProcessClaims,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{CapMask, ContextMode, ProcessId, ProcessKind};
use std::{
    path::Path,
    time::{Duration, Instant},
};

pub const MAX_CONCURRENT_CHILDREN_PER_GOAL: usize = 4;
pub const MAX_PROCESS_DEPTH: u32 = 1;

pub(super) fn validate_fork_limits(parent_depth: u32, active_children: usize) -> Result<u32> {
    let next_depth = parent_depth.saturating_add(1);
    if next_depth > MAX_PROCESS_DEPTH {
        return Err(E::Invalid(format!(
            "Process nesting depth {next_depth} exceeds maximum {MAX_PROCESS_DEPTH}"
        )));
    }
    if active_children >= MAX_CONCURRENT_CHILDREN_PER_GOAL {
        return Err(E::Conflict(format!(
            "Maximum concurrent child processes per goal ({MAX_CONCURRENT_CHILDREN_PER_GOAL}) reached"
        )));
    }
    Ok(next_depth)
}

impl AgentOsKernel {
    pub fn fork_worker(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        terminals: Terminals,
        req: ForkWorkerRequest,
    ) -> Result<ProcessView> {
        if !claims.cap_mask.contains(CapMask::FORK) {
            return Err(E::Forbidden("process lacks FORK capability".into()));
        }
        spawn_child(
            &self.inner,
            claims,
            repo_root,
            terminals,
            ChildSpawnInput {
                kind: ProcessKind::Worker,
                context_mode: ContextMode::Inherit,
                prompt: req.prompt,
                preset_id: req.preset_id,
                model_name: req.model_name,
                reasoning_effort: req.reasoning_effort,
                custom_cmd: req.custom_cmd,
                summary_context: req.summary_context,
                max_exec_ms: req.max_exec_ms,
                snapshot_commit: None,
                extra_env: Vec::new(),
            },
        )
    }

    pub fn spawn_probe(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        terminals: Terminals,
        req: SpawnProbeRequest,
    ) -> Result<ProcessView> {
        if !claims.cap_mask.contains(CapMask::PROBE) {
            return Err(E::Forbidden("process lacks PROBE capability".into()));
        }
        spawn_child(
            &self.inner,
            claims,
            repo_root,
            terminals,
            ChildSpawnInput {
                kind: ProcessKind::Probe,
                context_mode: ContextMode::Inherit,
                prompt: req.prompt,
                preset_id: req.preset_id,
                model_name: req.model_name,
                reasoning_effort: req.reasoning_effort,
                custom_cmd: req.custom_cmd,
                summary_context: req.summary_context,
                max_exec_ms: req.max_exec_ms,
                snapshot_commit: None,
                extra_env: Vec::new(),
            },
        )
    }

    pub fn await_processes(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        req: AwaitProcessesRequest,
    ) -> Result<AwaitProcessesResponse> {
        if !claims.cap_mask.contains(CapMask::AWAIT) {
            return Err(E::Forbidden("process lacks AWAIT capability".into()));
        }
        if req.process_ids.is_empty() || req.process_ids.len() > 32 {
            return Err(E::Invalid(
                "process_ids must contain between 1 and 32 entries".into(),
            ));
        }
        let ids: Vec<ProcessId> = req
            .process_ids
            .iter()
            .map(|raw| {
                raw.parse::<ProcessId>()
                    .map_err(|err| E::Invalid(format!("invalid process_id '{raw}': {err}")))
            })
            .collect::<Result<_>>()?;
        let db = db_path(repo_root)?;
        let timeout_ms = req.timeout_ms.unwrap_or(30_000).clamp(1, 300_000);
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            let epoch = self.inner.children.epoch();
            let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
            let mut views = Vec::with_capacity(ids.len());
            let mut all_done = true;
            for pid in &ids {
                let rec = board
                    .get_process(pid)
                    .map_err(map_board_err)?
                    .ok_or_else(|| E::Missing(format!("Process not found: {pid}")))?;
                if rec.goal_id != claims.goal_id {
                    return Err(E::Forbidden(format!(
                        "Process {pid} does not belong to goal {}",
                        claims.goal_id
                    )));
                }
                if rec.state.is_live() {
                    all_done = false;
                }
                views.push(ProcessView::from(rec));
            }
            drop(board);
            if all_done {
                return Ok(AwaitProcessesResponse {
                    completed: true,
                    timed_out: false,
                    processes: views,
                });
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(AwaitProcessesResponse {
                    completed: false,
                    timed_out: true,
                    processes: views,
                });
            }
            let wait = (deadline - now).min(Duration::from_millis(250));
            self.inner.children.wait_changed(epoch, wait);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fork_limits_reject_excessive_depth_and_concurrency() {
        assert_eq!(validate_fork_limits(0, 0).ok(), Some(1));
        assert_eq!(
            validate_fork_limits(0, MAX_CONCURRENT_CHILDREN_PER_GOAL - 1).ok(),
            Some(1)
        );
        assert!(matches!(validate_fork_limits(1, 0), Err(E::Invalid(_))));
        assert!(matches!(
            validate_fork_limits(0, MAX_CONCURRENT_CHILDREN_PER_GOAL),
            Err(E::Conflict(_))
        ));
    }
}
