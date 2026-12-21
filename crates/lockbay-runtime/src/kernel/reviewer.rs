use super::{
    child_spawn::{
        ChildSpawnInput, PreauthRequest, precheck_child_spawn_locked, spawn_child_locked,
    },
    handoff::reap_in_db,
    phase2b_wire::{SpawnReviewRequest, SubmitVerdictRequest, VerdictView},
    redaction::redact_text,
    review_bundle::{
        build_review_bundle, read_review_bundle, remove_review_bundle, write_review_bundle,
    },
    rpc_wire::KernelNotice,
    service::AgentOsKernel,
    token::ProcessClaims,
    wire::ProcessView,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::{
    CapMask, ContextMode, GoalId, ProcessId, ProcessKind, ProcessState, ReviewVerdict,
    ReviewVerdictStatus, TranscriptKind,
};
use lockbay_store::{NewProcessVerdict, NewTranscriptEvent};
use serde_json::json;
use std::path::Path;

fn parse_verdict_status(raw: &str) -> Result<ReviewVerdictStatus> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "PASS" => Ok(ReviewVerdictStatus::Pass),
        "NEEDS_FIX" => Ok(ReviewVerdictStatus::NeedsFix),
        _ => Err(E::Invalid(format!(
            "Unsupported verdict status '{raw}'; expected pass or needs_fix"
        ))),
    }
}

fn sanitize_verdict(verdict: &mut ReviewVerdict) {
    verdict.summary = redact_text(&verdict.summary);
    for finding in &mut verdict.findings {
        finding.message = redact_text(&finding.message);
        finding.location = finding.location.take().map(|l| redact_text(&l));
    }
}

impl AgentOsKernel {
    pub fn spawn_review(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        terminals: Terminals,
        req: SpawnReviewRequest,
    ) -> Result<ProcessView> {
        if !claims.cap_mask.contains(CapMask::REVIEW) {
            return Err(E::Forbidden("process lacks REVIEW capability".into()));
        }
        let lock = self.inner.coord.goal_lock(&claims.goal_id);
        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.inner.is_shutting_down() {
            return Err(E::Conflict("Daemon is shutting down".into()));
        }
        precheck_child_spawn_locked(
            claims,
            repo_root,
            PreauthRequest {
                kind: ProcessKind::Reviewer,
                preset_id: req.preset_id.as_deref(),
                custom_cmd: req.custom_cmd.as_deref(),
            },
        )?;
        let db = db_path(repo_root)?;
        let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let goal = board
            .get_goal(&claims.goal_id)
            .map_err(map_board_err)?
            .ok_or_else(|| E::Missing(format!("Goal not found: {}", claims.goal_id)))?;
        if goal.state.is_terminal() {
            return Err(E::Conflict(format!("Goal {} is terminal", claims.goal_id)));
        }
        let target = match req.target_process_id.as_deref() {
            Some(raw) => {
                let tid: ProcessId = raw
                    .trim()
                    .parse()
                    .map_err(|err| E::Invalid(format!("invalid target_process_id: {err}")))?;
                let rec = board
                    .get_process(&tid)
                    .map_err(map_board_err)?
                    .ok_or_else(|| E::Missing(format!("Target process not found: {tid}")))?;
                if rec.goal_id != claims.goal_id {
                    return Err(E::Forbidden(
                        "Target process belongs to another goal".into(),
                    ));
                }
                Some(rec)
            }
            None => None,
        };
        drop(board);
        let bundle =
            build_review_bundle(repo_root, &goal, target.as_ref(), req.verify_cmd.as_deref())?;
        let bundle_json = serde_json::to_string(&bundle).unwrap_or_default();
        let mut extra_env = vec![("LOCKBAY_CONTEXT_MODE".into(), "fresh".into())];
        if let Some(tid) = bundle.target_process_id.as_ref() {
            extra_env.push(("LOCKBAY_TARGET_PROCESS_ID".into(), tid.clone()));
        }
        if let Some(sha) = bundle.snapshot_commit.as_ref() {
            extra_env.push(("LOCKBAY_SNAPSHOT_COMMIT".into(), sha.clone()));
        }
        let view = spawn_child_locked(
            &self.inner,
            claims,
            repo_root,
            terminals,
            ChildSpawnInput {
                kind: ProcessKind::Reviewer,
                context_mode: ContextMode::Fresh,
                prompt: format!("[REVIEW_BUNDLE] {bundle_json}"),
                preset_id: req.preset_id,
                model_name: req.model_name,
                reasoning_effort: req.reasoning_effort,
                custom_cmd: req.custom_cmd,
                summary_context: None,
                max_exec_ms: None,
                snapshot_commit: bundle.snapshot_commit.clone(),
                extra_env,
            },
        )?;
        if let Ok(rev_pid) = view.process_id.parse::<ProcessId>() {
            let _ = write_review_bundle(repo_root, &claims.goal_id, &rev_pid, &bundle);
        }
        Ok(view)
    }
    pub fn submit_verdict(
        &self,
        claims: &ProcessClaims,
        repo_root: &Path,
        req: SubmitVerdictRequest,
    ) -> Result<VerdictView> {
        if !claims.cap_mask.contains(CapMask::VERDICT) || claims.kind != ProcessKind::Reviewer {
            return Err(E::Forbidden("process lacks VERDICT capability".into()));
        }
        let status = parse_verdict_status(&req.status)?;
        let mut verdict = ReviewVerdict {
            status,
            summary: req.summary.trim().to_owned(),
            findings: req.findings.into_iter().map(Into::into).collect(),
        };
        if !verdict.is_valid() {
            return Err(E::Invalid(
                "Verdict requires non-empty summary and at least one finding for NEEDS_FIX".into(),
            ));
        }
        sanitize_verdict(&mut verdict);
        let bundle = read_review_bundle(repo_root, &claims.goal_id, &claims.process_id);
        let target_raw = req
            .target_process_id
            .or_else(|| bundle.as_ref().and_then(|b| b.target_process_id.clone()));
        let target_process_id = match target_raw {
            Some(raw) => Some(
                raw.trim()
                    .parse::<ProcessId>()
                    .map_err(|err| E::Invalid(format!("invalid target_process_id: {err}")))?,
            ),
            None => None,
        };
        let snapshot_commit = req
            .snapshot_commit
            .or_else(|| bundle.as_ref().and_then(|b| b.snapshot_commit.clone()));
        let verdict_id = format!("vrd-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let db = db_path(repo_root)?;
        let mut board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let stored = board
            .record_verdict(&NewProcessVerdict {
                verdict_id,
                goal_id: claims.goal_id.clone(),
                reviewer_process_id: claims.process_id.clone(),
                target_process_id,
                verdict,
                snapshot_commit,
            })
            .map_err(map_board_err)?;
        let view = VerdictView::from(stored);
        let summary = format!("Verdict {}: {}", view.status, view.summary);
        // 签收裁决后立即触发 Reviewer Stage-1 + Stage-2 即时回收（强杀进程树、吊销令牌、清理审查包）。
        if let Some(child_arc) = self.inner.children.remove(&claims.process_id) {
            let mut child = child_arc.lock().unwrap_or_else(|e| e.into_inner());
            self.inner
                .budgets
                .add_retired_ms(&claims.goal_id, child.clock.elapsed_ms());
            child.kill_tree();
        }
        self.inner.tokens.revoke_process(&claims.process_id);
        let _ = board.cancel_open_asks(&claims.process_id);
        let _ = reap_in_db(
            &self.inner,
            &mut board,
            &claims.workspace_id,
            &claims.process_id,
            (ProcessState::Completed, summary),
        );
        drop(board);

        remove_review_bundle(repo_root, &claims.goal_id, &claims.process_id);
        let _ = self.inner.append_and_publish_transcript(
            &db,
            &NewTranscriptEvent {
                goal_id: claims.goal_id.clone(),
                process_id: claims.process_id.clone(),
                kind: TranscriptKind::Verdict,
                payload_json: serde_json::to_string(&view)
                    .unwrap_or_else(|_| json!({}).to_string()),
            },
        );
        self.inner.emit(KernelNotice::ReviewCompleted {
            workspace_id: claims.workspace_id.clone(),
            payload: view.clone(),
        });
        let root_arc = self
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&claims.goal_id)
            .cloned();
        if let Some(root_arc) = root_arc {
            let target_lbl = view.target_process_id.as_deref().unwrap_or("goal");
            let json_text = serde_json::to_string(&view).unwrap_or_default();
            let _ = root_arc
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .send_line(&format!(
                    "[VERDICT status={} target={} reviewer={}] {}",
                    view.status, target_lbl, view.reviewer_process_id, json_text
                ));
        }
        self.inner.children.notify_changed();
        Ok(view)
    }

    pub fn list_verdicts(&self, repo_root: &Path, goal_id: &GoalId) -> Result<Vec<VerdictView>> {
        let db = db_path(repo_root)?;
        let board = crate::kernel::board_pool::checkout(&db).map_err(map_board_err)?;
        let rows = board.list_verdicts(goal_id).map_err(map_board_err)?;
        Ok(rows.into_iter().map(VerdictView::from).collect())
    }
}
