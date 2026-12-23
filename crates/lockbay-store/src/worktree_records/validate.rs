use super::{
    model::{NewWorktreeRecord, WorktreeRecord, WorktreeTransition},
    state::WorktreeRecordState,
    timestamp::canonical_utc_millis,
};
use crate::BoardError;

/// 写入侧规范化后的时间戳（固定宽度 UTC 毫秒 `Z`）。
pub(super) struct NewTimestamps {
    pub created_at: String,
    pub updated_at: String,
    pub retained_at: Option<String>,
    pub expires_at: Option<String>,
}

/// 状态迁移写入侧规范化后的时间戳。
pub(super) struct TransitionTimestamps {
    pub updated_at: String,
    pub retained_at: Option<String>,
    pub expires_at: Option<String>,
}

pub(super) fn require_text(value: &str, label: &str) -> Result<(), BoardError> {
    if value.trim().is_empty() {
        return Err(BoardError::Validation(format!("{label} must be non-empty")));
    }
    Ok(())
}

fn validate_retention_pair(
    retained_at: Option<&str>,
    expires_at: Option<&str>,
) -> Result<(), BoardError> {
    match (retained_at, expires_at) {
        (None, None) => Ok(()),
        (Some(retained_at), Some(expires_at)) => {
            require_text(retained_at, "retained_at")?;
            require_text(expires_at, "expires_at")
        }
        _ => Err(BoardError::Validation(
            "retained_at and expires_at must be set together".into(),
        )),
    }
}

fn validate_optional_ids(
    process_id: Option<&str>,
    goal_id: Option<&str>,
) -> Result<(), BoardError> {
    if let Some(process_id) = process_id {
        require_text(process_id, "process_id")?;
    }
    if let Some(goal_id) = goal_id {
        require_text(goal_id, "goal_id")?;
    }
    Ok(())
}

fn canonical_required(value: &str, label: &str) -> Result<String, BoardError> {
    require_text(value, label)?;
    canonical_utc_millis(value, label)
}

fn canonical_optional(value: Option<&str>, label: &str) -> Result<Option<String>, BoardError> {
    value.map(|raw| canonical_required(raw, label)).transpose()
}

pub(super) fn validate_new(rec: &NewWorktreeRecord) -> Result<NewTimestamps, BoardError> {
    require_text(&rec.workspace_id, "workspace_id")?;
    require_text(&rec.worktree_id, "worktree_id")?;
    require_text(&rec.branch, "branch")?;
    validate_optional_ids(rec.process_id.as_deref(), rec.goal_id.as_deref())?;
    if rec.generation == Some(0) {
        return Err(BoardError::Validation("generation must be >= 1".into()));
    }
    validate_retention_pair(rec.retained_at.as_deref(), rec.expires_at.as_deref())?;
    if rec.state.is_retained() {
        if rec.retained_at.is_none() || rec.expires_at.is_none() {
            return Err(BoardError::Validation(
                "retained state requires retained_at and expires_at".into(),
            ));
        }
    } else if rec.retained_at.is_some() || rec.expires_at.is_some() {
        return Err(BoardError::Validation(
            "retention timestamps require a retained state".into(),
        ));
    }
    Ok(NewTimestamps {
        created_at: canonical_required(&rec.created_at, "created_at")?,
        updated_at: canonical_required(&rec.updated_at, "updated_at")?,
        retained_at: canonical_optional(rec.retained_at.as_deref(), "retained_at")?,
        expires_at: canonical_optional(rec.expires_at.as_deref(), "expires_at")?,
    })
}

pub(super) fn validate_transition(
    change: &WorktreeTransition,
) -> Result<TransitionTimestamps, BoardError> {
    require_text(&change.workspace_id, "workspace_id")?;
    require_text(&change.worktree_id, "worktree_id")?;
    validate_optional_ids(change.process_id.as_deref(), change.goal_id.as_deref())?;
    if change.generation == Some(0) {
        return Err(BoardError::Validation("generation must be >= 1".into()));
    }
    if let Some(branch) = &change.branch {
        require_text(branch, "branch")?;
    }
    validate_retention_pair(change.retained_at.as_deref(), change.expires_at.as_deref())?;
    if !change.next_state.is_retained()
        && (change.retained_at.is_some() || change.expires_at.is_some())
    {
        return Err(BoardError::Validation(
            "retention timestamps require a retained state".into(),
        ));
    }
    Ok(TransitionTimestamps {
        updated_at: canonical_required(&change.updated_at, "updated_at")?,
        retained_at: canonical_optional(change.retained_at.as_deref(), "retained_at")?,
        expires_at: canonical_optional(change.expires_at.as_deref(), "expires_at")?,
    })
}

/// 首次进入保留态写入 TTL；已存在时间戳严格保留原值，永不刷新。
pub(super) fn retention_values(
    existing: &WorktreeRecord,
    next_state: WorktreeRecordState,
    retained_at: Option<&str>,
    expires_at: Option<&str>,
) -> Result<(Option<String>, Option<String>), BoardError> {
    match (&existing.retained_at, &existing.expires_at) {
        (Some(retained_at), Some(expires_at)) => {
            Ok((Some(retained_at.clone()), Some(expires_at.clone())))
        }
        (None, None) => {
            if !next_state.is_retained() {
                return Ok((None, None));
            }
            let retained_at = retained_at.ok_or_else(|| {
                BoardError::Validation(
                    "retained_at is required when first entering a retained state".into(),
                )
            })?;
            let expires_at = expires_at.ok_or_else(|| {
                BoardError::Validation(
                    "expires_at is required when first entering a retained state".into(),
                )
            })?;
            Ok((Some(retained_at.to_owned()), Some(expires_at.to_owned())))
        }
        _ => Err(BoardError::Validation(
            "inconsistent retention timestamps on worktree record".into(),
        )),
    }
}
