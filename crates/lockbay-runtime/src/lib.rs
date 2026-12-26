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

/// Run the current libtest case with a private environment, including for its worker threads.
#[cfg(test)]
pub(crate) fn with_test_env(
    key: &str,
    value: impl AsRef<std::ffi::OsStr>,
    run: impl FnOnce() -> Result<(), Box<dyn std::error::Error>>,
) -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var_os(key).as_deref() == Some(value.as_ref()) {
        return run();
    }
    let thread = std::thread::current();
    let name = thread.name().ok_or("missing libtest case name")?;
    let output = std::process::Command::new(std::env::current_exe()?)
        .args(["--exact", name])
        .env(key, value)
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    if !output.status.success() || !stdout.contains("1 passed") {
        return Err(format!(
            "{name} failed in isolation ({}): {stdout}{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(())
}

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
