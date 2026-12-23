use super::reconcile_types::{ReconcileAction, ReconcileContext, ReconcileReport};
use crate::{
    artifacts::{ArtifactError as E, Result},
    tasks::map_board_err,
};
use chrono::{DateTime, Datelike, Duration, SecondsFormat, Utc};
use lockbay_store::{Blackboard, WorktreeRecordState, WorktreeTransition};

/// Worktree 对账目标：确认崩溃保留，或保守未决保留（均不物理删除）。
pub(super) enum RetentionTarget<'a> {
    CrashRetained { reason: &'a str },
    Unresolved { reason: &'a str },
}

/// 不可被对账覆写的状态：合并中、已合入、拆解中、已移除、已具备 GC 资格、保守未决。
fn skip_state(state: WorktreeRecordState) -> bool {
    matches!(
        state,
        WorktreeRecordState::Merged
            | WorktreeRecordState::Removed
            | WorktreeRecordState::Merging
            | WorktreeRecordState::TearingDown
            | WorktreeRecordState::GcEligible
            | WorktreeRecordState::Unresolved
    )
}

fn format_utc(ts: DateTime<Utc>) -> Result<String> {
    if !(1..=9999).contains(&ts.year()) {
        return Err(E::Invalid(
            "timestamp year must stay within four-digit UTC range".into(),
        ));
    }
    Ok(ts.to_rfc3339_opts(SecondsFormat::Millis, true))
}

fn ttl_window(ctx: &ReconcileContext<'_>) -> Result<(String, String)> {
    if ctx.worktree_ttl_ms < 0 {
        return Err(E::Invalid("worktree_ttl_ms must be non-negative".into()));
    }
    let now = DateTime::parse_from_rfc3339(ctx.now_rfc3339)
        .map_err(|err| E::Invalid(format!("invalid now_rfc3339 {}: {err}", ctx.now_rfc3339)))?
        .with_timezone(&Utc);
    let expires = now
        .checked_add_signed(Duration::milliseconds(ctx.worktree_ttl_ms))
        .ok_or_else(|| E::Invalid("worktree expires_at overflow".into()))?;
    Ok((format_utc(now)?, format_utc(expires)?))
}

struct TransitionPlan {
    next_state: WorktreeRecordState,
    retained_at: Option<String>,
    expires_at: Option<String>,
    reason: Option<String>,
}

fn transition_from(
    existing: &lockbay_store::WorktreeRecord,
    ctx: &ReconcileContext<'_>,
    plan: TransitionPlan,
) -> WorktreeTransition {
    WorktreeTransition {
        workspace_id: existing.workspace_id.clone(),
        worktree_id: existing.worktree_id.clone(),
        expected_revision: Some(existing.revision),
        allowed_from: vec![existing.state],
        next_state: plan.next_state,
        process_id: None,
        goal_id: None,
        generation: None,
        branch: None,
        base_oid: None,
        snapshot_oid: None,
        retained_at: plan.retained_at,
        expires_at: plan.expires_at,
        reason: plan.reason,
        operation_id: None,
        last_error: None,
        updated_at: ctx.now_rfc3339.to_owned(),
    }
}

/// 按对账结论更新该进程关联的 Worktree 记录：单次起算 TTL，已存在时间戳绝不刷新。
pub(super) fn retain_process_worktrees(
    board: &Blackboard,
    ctx: &ReconcileContext<'_>,
    process_id: &str,
    target: RetentionTarget<'_>,
    report: &mut ReconcileReport,
) -> Result<()> {
    let records = board
        .find_worktree_records_by_process(ctx.workspace_id, process_id)
        .map_err(map_board_err)?;
    for existing in records {
        if matches!(target, RetentionTarget::Unresolved { .. })
            && existing.state == WorktreeRecordState::Unresolved
        {
            report.unresolved_worktrees += 1;
            continue;
        }
        if skip_state(existing.state) {
            report
                .details
                .push(super::reconcile_types::ReconcileDetail {
                    process_id: process_id.to_owned(),
                    generation: 0,
                    exec_seq: 0,
                    os_pid: None,
                    action: ReconcileAction::SkippedWorktreeState,
                    reason: Some(format!(
                        "worktree {} state {}",
                        existing.worktree_id,
                        existing.state.as_str()
                    )),
                });
            continue;
        }
        match &target {
            RetentionTarget::CrashRetained { reason } => {
                if existing.state == WorktreeRecordState::CrashRetained {
                    report.retained_worktrees += 1;
                    continue;
                }
                let (retained_at, expires_at, reason_update) =
                    match (&existing.retained_at, &existing.expires_at) {
                        (Some(_), Some(_)) => (None, None, None),
                        (None, None) => {
                            let (retained, expires) = ttl_window(ctx)?;
                            (Some(retained), Some(expires), Some((*reason).to_owned()))
                        }
                        _ => {
                            return Err(E::Invalid(format!(
                                "worktree {} has inconsistent retention timestamps",
                                existing.worktree_id
                            )));
                        }
                    };
                let change = transition_from(
                    &existing,
                    ctx,
                    TransitionPlan {
                        next_state: WorktreeRecordState::CrashRetained,
                        retained_at,
                        expires_at,
                        reason: reason_update,
                    },
                );
                board
                    .transition_worktree_record(&change)
                    .map_err(map_board_err)?;
                report.retained_worktrees += 1;
            }
            RetentionTarget::Unresolved { reason } => {
                let change = transition_from(
                    &existing,
                    ctx,
                    TransitionPlan {
                        next_state: WorktreeRecordState::Unresolved,
                        retained_at: None,
                        expires_at: None,
                        reason: Some((*reason).to_owned()),
                    },
                );
                board
                    .transition_worktree_record(&change)
                    .map_err(map_board_err)?;
                report.unresolved_worktrees += 1;
            }
        }
    }
    Ok(())
}
