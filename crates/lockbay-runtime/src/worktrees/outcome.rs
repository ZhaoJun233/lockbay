use super::{Merged, Worktree, WorktreePrepareHook, merge, tasks};
use crate::artifacts::ArtifactError as E;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MergeState {
    NotMerged,
    AlreadyMerged { head: String },
    Merged { merged_oid: String },
    HeadUnknown,
}

pub struct MergeReport {
    pub merged: Merged,
    pub conflicts: Vec<String>,
    pub state: MergeState,
}

#[derive(Debug, thiserror::Error)]
#[error("{state:?}: {source}")]
pub struct MergeFailure {
    pub state: MergeState,
    #[source]
    pub source: E,
}
impl From<E> for MergeFailure {
    fn from(source: E) -> Self {
        Self {
            state: MergeState::NotMerged,
            source,
        }
    }
}
impl From<MergeFailure> for E {
    fn from(failure: MergeFailure) -> Self {
        if failure.state == MergeState::NotMerged {
            failure.source
        } else {
            E::Conflict(failure.to_string())
        }
    }
}
impl Worktree {
    pub fn merge_with_hooks(
        &self,
        target_commit: Option<&str>,
        hooks: &[&dyn WorktreePrepareHook],
    ) -> Result<MergeReport, MergeFailure> {
        self.require()?;
        let _guard = tasks::Tasks::guard(self, false)?;
        merge::execute_detailed(self, target_commit, hooks)
    }
}
