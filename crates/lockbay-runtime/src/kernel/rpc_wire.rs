use super::{
    phase2_wire::ProcessAskView,
    phase2b_wire::VerdictView,
    wire::{GoalView, ProcessView},
};
use lockbay_store::{ProcessRecord, TranscriptEvent, usage::UsageAggregate};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TranscriptEventView {
    pub goal_id: String,
    pub seq: i64,
    pub process_id: String,
    pub kind: String,
    pub payload: Value,
    pub created_at: String,
}

impl From<TranscriptEvent> for TranscriptEventView {
    fn from(ev: TranscriptEvent) -> Self {
        let safe = super::redaction::project_payload_json(ev.kind, &ev.payload_json);
        let payload = serde_json::from_str::<Value>(&safe).unwrap_or(Value::Null);
        Self {
            goal_id: ev.goal_id.to_string(),
            seq: ev.seq,
            process_id: ev.process_id.to_string(),
            kind: ev.kind.as_str().into(),
            payload,
            created_at: ev.created_at,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct ProcessLogView {
    pub process_id: String,
    pub content: String,
    pub truncated: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct ProcessReviewView {
    pub process_id: String,
    pub content: String,
    pub truncated: bool,
    pub exit_summary: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProcessUsageView {
    pub process_id: String,
    pub goal_id: String,
    pub tokens: Option<String>,
    pub costs: BTreeMap<String, String>,
    pub requests: i64,
    pub missing_tokens: i64,
    pub missing_cost: i64,
    pub estimated_tokens_count: i64,
    pub estimated_cost_count: i64,
    pub pending: i64,
}

impl ProcessUsageView {
    pub fn from_process(proc: &ProcessRecord, usage: UsageAggregate) -> Self {
        Self::from_report(proc.process_id.to_string(), proc.goal_id.to_string(), usage)
    }

    pub fn from_report(process_id: String, goal_id: String, usage: UsageAggregate) -> Self {
        Self {
            process_id,
            goal_id,
            tokens: usage.tokens.map(|v| v.to_string()),
            costs: usage
                .costs
                .into_iter()
                .map(|(currency, minor)| (currency, minor.to_string()))
                .collect(),
            requests: usage.requests,
            missing_tokens: usage.missing_tokens,
            missing_cost: usage.missing_cost,
            estimated_tokens_count: usage.estimated_tokens_count,
            estimated_cost_count: usage.estimated_cost_count,
            pending: usage.pending,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct McpListRequest {
    pub server_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct McpCallBody {
    pub server_id: String,
    pub tool_name: String,
    #[serde(default)]
    pub arguments: Value,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReapRequest {
    #[serde(default)]
    pub exit_summary: Option<String>,
    #[serde(default)]
    pub failed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum KernelNotice {
    GoalUpdated {
        workspace_id: String,
        payload: GoalView,
    },
    ProcessUpdated {
        workspace_id: String,
        payload: ProcessView,
    },
    ProcessReaped {
        workspace_id: String,
        payload: ProcessView,
    },
    ProcessAskRequired {
        workspace_id: String,
        payload: ProcessAskView,
    },
    ReviewCompleted {
        workspace_id: String,
        payload: VerdictView,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{GoalId, ProcessId, TranscriptKind};

    #[test]
    fn legacy_transcript_events_are_projected_on_read() {
        let goal_id: GoalId = "goal-legacy1".parse().unwrap_or_else(|_| unreachable!());
        let process_id: ProcessId = "proc-legacy1".parse().unwrap_or_else(|_| unreachable!());
        let raw = r#"{"type":"status","event":"old","session_id":"SESSION_A","thread_id":"THREAD_A","cwd":"/home/x/KEY_A","unlisted":true,"secret_tokens":"SUFFIX_A","note":"Bearer SECRET_A","usage":{"tokens":5}}"#;
        let view = TranscriptEventView::from(TranscriptEvent {
            goal_id,
            seq: 1,
            process_id,
            kind: TranscriptKind::Status,
            payload_json: raw.to_owned(),
            created_at: "t".into(),
        });
        let text = serde_json::to_string(&view).unwrap_or_default();
        for forbidden in [
            "SESSION_A",
            "THREAD_A",
            "KEY_A",
            "SUFFIX_A",
            "SECRET_A",
            "unlisted",
        ] {
            assert!(!text.contains(forbidden), "leaked {forbidden}: {text}");
        }
        assert!(text.contains("[REDACTED]"), "{text}");
        assert!(text.contains("\"tokens\":5"), "{text}");
    }
}
