use crate::artifacts::{ArtifactError as E, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TeardownRequest {
    #[schemars(range(min = 1))]
    pub expected_revision: u64,
    #[schemars(regex(pattern = "^[ -~]{1,128}$"))]
    pub operation_id: String,
}
impl TeardownRequest {
    pub(super) fn validate(&self) -> Result<()> {
        if self.expected_revision == 0 {
            return Err(E::Invalid("expected_revision must be positive".into()));
        }
        if !(1..=128).contains(&self.operation_id.len())
            || !self.operation_id.bytes().all(|b| (32..=126).contains(&b))
        {
            return Err(E::Invalid(
                "operation_id must contain 1-128 printable ASCII characters".into(),
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Serialize, JsonSchema)]
pub struct TeardownResponse {
    pub worktree_id: String,
    #[schemars(regex(pattern = "^removed$"))]
    pub state: &'static str,
    #[schemars(range(min = 1))]
    pub revision: u64,
    #[schemars(regex(pattern = "^[ -~]{1,128}$"))]
    pub operation_id: String,
    pub already_removed: bool,
}
