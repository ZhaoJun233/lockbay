mod artifacts;
mod audit;
mod child_env;
pub mod discovery;
pub mod files;
mod git_exec;
pub mod kernel;
pub mod manual;
pub mod mcp_hub;
pub mod personal;
pub mod preview;
mod pty;
mod registry;
mod session;
pub mod skills;
mod slots;
pub mod tasks;
mod wire;
mod workspace;
pub mod worktrees;

pub use artifacts::ArtifactError;

/// Tests that install or rely on the process-global panic hook must stay serialized.
#[cfg(test)]
pub(crate) static PANIC_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub use registry::{Change, Mutation, Registry, RegistryError};
pub struct Directory<'a> {
    pub data: &'a std::path::Path,
    pub legacy: Option<&'a std::path::Path>,
}
pub use session::WorkspaceAccess;
pub use slots::{AgentSlot, Agents};
pub use wire::{Closed, Health, Snapshot, WorkspaceInfo};
