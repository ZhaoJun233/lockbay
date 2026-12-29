use lockbay_core::WorkspaceId;
use std::{io, path::Path};

pub mod agent_sessions;
pub mod audit;
pub mod audit_reader;
mod blackboard;
mod execution;
mod file_lock;
pub mod goals;
mod migration;
mod migration_v2;
mod migration_v3;
mod migration_v4;
mod migration_validate;
mod migration_validate_legacy;
mod migration_validate_v2;
mod migration_validate_v3;
mod migration_validate_v4;
mod pool_health;
pub mod process_execs;
pub mod processes;
mod recovery;
mod registry;
mod task_record;
pub mod transcript;
pub mod transcript_page;
pub mod usage;
pub mod workspace_events;
mod workspace_lease;
pub mod worktree_records;
mod worktree_snapshot;
mod worktree_tasks;
pub use blackboard::Blackboard;
pub mod memory;
pub use execution::{Attempt, ExecutionTime, Step};
pub use goals::{GoalHandoffRecord, GoalRecord, NewGoal, NewGoalHandoff};
pub use pool_health::ConnectionHealth;
pub use process_execs::{
    ExecIdentityBind, ExecRecordKey, NewProcessExec, ProcessExecRecord, ProcessExecState,
};
pub use processes::{
    AskStatus, NewProcess, NewProcessAsk, NewProcessVerdict, ProcessAskRecord, ProcessRecord,
    ProcessStatePatch, ProcessVerdictRecord,
};
pub use recovery::{Interrupted, recover_interrupted};
pub use registry::{RegistryDisk, SavedRoots, StoreError, StoreErrorSummary};
pub use task_record::{BoardError, DesignAssets, NewTask, RetryPatch, TaskRecord, TaskStatus};
pub use transcript::{NewTranscriptEvent, TranscriptEvent};
pub use workspace_events::{
    BuiltWorkspaceEvent, EventPrunePolicy, EventPruneReport, WorkspaceAgentOsSnapshotData,
    WorkspaceAgentOsSnapshotMeta, WorkspaceEventPage, append_event_in_tx,
};
pub use workspace_lease::WorkspaceLease;
pub use worktree_records::{
    NewWorktreeRecord, WorktreeRecord, WorktreeRecordState, WorktreeTransition,
};
pub use worktree_tasks::{Binding, WorktreeTasks};

/// Physical directory identity in the legacy protocol's native UTF-8 spelling.
#[derive(Clone, Debug)]
pub struct WorkspaceRoot {
    id: WorkspaceId,
    path: String,
}

impl WorkspaceRoot {
    pub fn resolve(path: &Path) -> io::Result<Self> {
        let root = dunce::canonicalize(path)?;
        if !root.metadata()?.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                "workspace is not a directory",
            ));
        }
        let path = root.into_os_string().into_string().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "workspace path is not valid UTF-8",
            )
        })?;
        Ok(Self {
            id: WorkspaceId::for_resolved_root(&path),
            path,
        })
    }

    pub fn id(&self) -> &WorkspaceId {
        &self.id
    }

    pub fn path(&self) -> &str {
        &self.path
    }
}
