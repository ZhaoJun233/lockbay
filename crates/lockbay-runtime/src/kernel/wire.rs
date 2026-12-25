use lockbay_store::usage::{Charge, Limits};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod projection;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChargeDto {
    pub currency: String,
    pub minor: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LimitsDto {
    pub tokens: Option<i64>,
    pub cost: Option<ChargeDto>,
}

impl From<&Limits> for LimitsDto {
    fn from(value: &Limits) -> Self {
        Self {
            tokens: value.tokens,
            cost: value.cost.as_ref().map(|c| ChargeDto {
                currency: c.currency.clone(),
                minor: c.minor,
            }),
        }
    }
}

impl From<&LimitsDto> for Limits {
    fn from(value: &LimitsDto) -> Self {
        Self {
            tokens: value.tokens,
            cost: value.cost.as_ref().map(|c| Charge {
                currency: c.currency.clone(),
                minor: c.minor,
            }),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateGoalRequest {
    pub title: String,
    pub prompt: String,
    #[serde(default = "default_preset")]
    pub preset_id: String,
    #[serde(default)]
    pub model_name: Option<String>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub custom_cmd: Option<String>,
    #[serde(default = "default_permission")]
    pub permission_mode: String,
    #[serde(default = "default_isolation")]
    pub isolation_mode: String,
    #[serde(default)]
    pub reference_dirs: Vec<String>,
    #[serde(default)]
    pub usage_limits: Option<LimitsDto>,
    #[serde(default)]
    pub max_turns: Option<u32>,
    #[serde(default)]
    pub context_threshold_pct: Option<u8>,
    #[serde(default)]
    pub max_exec_ms: Option<u64>,
}

fn default_preset() -> String {
    super::drivers::default_preset_id().to_owned()
}
fn default_permission() -> String {
    "auto".into()
}
fn default_isolation() -> String {
    "worktree".into()
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GoalMessageRequest {
    pub content: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdatePermissionRequest {
    pub permission_mode: String,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct GoalView {
    pub goal_id: String,
    pub workspace_id: String,
    pub title: String,
    pub prompt: String,
    pub state: String,
    pub permission_mode: String,
    pub isolation_mode: String,
    pub generation: u32,
    pub model_name: Option<String>,
    pub reasoning_effort: Option<String>,
    pub reference_dirs: Vec<String>,
    pub usage_limits: LimitsDto,
    pub root_process_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub source_goal_id: Option<String>,
    #[serde(default)]
    pub can_resume: bool,
    #[serde(default)]
    pub resume_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProcessView {
    pub process_id: String,
    pub goal_id: String,
    pub parent_id: Option<String>,
    pub kind: String,
    pub state: String,
    pub isolation_mode: String,
    pub context_mode: String,
    pub cap_mask: u32,
    pub depth: u32,
    pub generation: u32,
    pub preset_id: String,
    pub model_name: Option<String>,
    pub reasoning_effort: Option<String>,
    pub worktree_path: Option<String>,
    pub snapshot_commit: Option<String>,
    pub exit_summary: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentOsPresetView {
    pub preset_id: String,
    pub label: String,
    pub executable: String,
    pub available: bool,
    pub resolved_path: Option<String>,
    pub model_name: Option<String>,
    pub reasoning_effort: Option<String>,
    pub default_cli_model: Option<String>,
    pub supported_reasoning_efforts: Vec<String>,
}

impl AgentOsPresetView {
    pub fn list() -> Vec<Self> {
        crate::discovery::cli_presets()
            .into_iter()
            .map(|p| {
                let (model_name, reasoning_effort) =
                    super::model::default_preset_model(p.preset_id);
                let default_cli_model =
                    super::model::default_cli_model(p.preset_id).map(str::to_owned);
                let supported = super::provider::supported_efforts(p.preset_id);
                Self {
                    preset_id: p.preset_id.to_owned(),
                    label: p.label.to_owned(),
                    executable: p.executable,
                    available: p.available,
                    resolved_path: p.resolved_path,
                    model_name,
                    reasoning_effort,
                    default_cli_model,
                    supported_reasoning_efforts: supported,
                }
            })
            .collect()
    }
}
