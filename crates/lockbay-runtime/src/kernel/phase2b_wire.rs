use lockbay_core::ReviewFinding;
use lockbay_store::ProcessVerdictRecord;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnReviewRequest {
    #[serde(default)]
    pub target_process_id: Option<String>,
    #[serde(default)]
    pub verify_cmd: Option<String>,
    #[serde(default)]
    pub preset_id: Option<String>,
    #[serde(default)]
    pub model_name: Option<String>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub custom_cmd: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReviewFindingDto {
    pub severity: String,
    #[serde(default)]
    pub location: Option<String>,
    pub message: String,
}

impl From<ReviewFinding> for ReviewFindingDto {
    fn from(f: ReviewFinding) -> Self {
        Self {
            severity: f.severity,
            location: f.location,
            message: f.message,
        }
    }
}

impl From<ReviewFindingDto> for ReviewFinding {
    fn from(f: ReviewFindingDto) -> Self {
        Self {
            severity: f.severity,
            location: f.location,
            message: f.message,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubmitVerdictRequest {
    #[serde(default)]
    pub target_process_id: Option<String>,
    pub status: String,
    pub summary: String,
    #[serde(default)]
    pub findings: Vec<ReviewFindingDto>,
    #[serde(default)]
    pub snapshot_commit: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReviewVerdictView {
    pub verdict_id: String,
    pub goal_id: String,
    pub reviewer_process_id: String,
    pub target_process_id: Option<String>,
    pub status: String,
    pub summary: String,
    pub findings: Vec<ReviewFindingDto>,
    pub snapshot_commit: Option<String>,
    pub created_at: String,
}

impl From<ProcessVerdictRecord> for ReviewVerdictView {
    fn from(rec: ProcessVerdictRecord) -> Self {
        Self {
            verdict_id: rec.verdict_id,
            goal_id: rec.goal_id.to_string(),
            reviewer_process_id: rec.reviewer_process_id.to_string(),
            target_process_id: rec.target_process_id.map(|id| id.to_string()),
            status: rec.verdict.status.as_str().into(),
            summary: super::redaction::redact_text(&rec.verdict.summary),
            findings: rec
                .verdict
                .findings
                .into_iter()
                .map(|finding| ReviewFindingDto {
                    severity: finding.severity,
                    location: finding.location.map(|l| super::redaction::redact_text(&l)),
                    message: super::redaction::redact_text(&finding.message),
                })
                .collect(),
            snapshot_commit: rec.snapshot_commit,
            created_at: rec.created_at,
        }
    }
}

/// 既有调用方使用的别名，与 `ReviewVerdictView` 同型。
pub type VerdictView = ReviewVerdictView;

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MergeWorkerRequest {
    pub worker_process_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MergeWorkerResponse {
    pub worker_process_id: String,
    pub merged: bool,
    pub target_branch: String,
    pub merge_commit: Option<String>,
    pub conflicts: Vec<String>,
    pub detail: String,
    pub worktree_removed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct GcReport {
    pub stale_processes_reaped: usize,
    pub worktrees_removed: usize,
}
