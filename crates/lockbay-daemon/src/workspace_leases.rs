use crate::{api::App, security::ApiError};
use axum::http::StatusCode;
use lockbay_core::WorkspaceId;
use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    process::Command,
    sync::Mutex,
};

/// 每个打开工作区单调递增的租约代次：打开/重开递增，focus 不改变代次。
#[derive(Default)]
pub(super) struct WorkspaceLeases {
    state: Mutex<LeaseState>,
}

#[derive(Default)]
struct LeaseState {
    next: u64,
    active: HashMap<String, u64>,
}

impl WorkspaceLeases {
    pub(super) fn activate(&self, ws_id: &str) -> Result<u64, String> {
        if ws_id.trim().is_empty() {
            return Err("workspace lease requires non-empty id".into());
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| "workspace lease table poisoned".to_owned())?;
        if let Some(generation) = state.active.get(ws_id) {
            return Ok(*generation);
        }
        state.next = state.next.saturating_add(1).max(1);
        let generation = state.next;
        state.active.insert(ws_id.to_owned(), generation);
        Ok(generation)
    }

    pub(super) fn current(&self, ws_id: &str) -> Result<u64, String> {
        let state = self
            .state
            .lock()
            .map_err(|_| "workspace lease table poisoned".to_owned())?;
        state
            .active
            .get(ws_id)
            .copied()
            .ok_or_else(|| format!("workspace {ws_id} has no active lease"))
    }

    pub(super) fn release(&self, ws_id: &str) {
        if let Ok(mut state) = self.state.lock() {
            state.active.remove(ws_id);
        }
    }

    /// 仅当当前活跃租约仍属于该代次时释放，避免误伤切代后的新租约。
    pub(super) fn release_generation(&self, ws_id: &str, generation: u64) -> bool {
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        if state.active.get(ws_id) != Some(&generation) {
            return false;
        }
        state.active.remove(ws_id);
        true
    }
}

/// 工作区打开目标：与 runtime `Registry::prepare_open` 的根路径解析保持一致，用于提交前对账。
#[derive(Clone)]
pub(super) struct OpenTarget {
    pub(super) id: String,
    pub(super) root: PathBuf,
}

impl App {
    pub(super) fn ensure_workspace_ready(&self, ws_id: &str, root: &Path) -> Result<(), ApiError> {
        let lease = self
            .leases
            .current(ws_id)
            .map_err(|msg| ApiError::new(StatusCode::CONFLICT, msg))?;
        self.kernel
            .ensure_workspace_reconciled(ws_id, lease, root)?;
        Ok(())
    }

    /// 锁外分配/复用租约并执行单次对账；失败时释放该代次租约并清理对账槽位。
    pub(super) fn reconcile_target(&self, ws_id: &str, root: &Path) -> Result<u64, ApiError> {
        let generation = self
            .leases
            .activate(ws_id)
            .map_err(|_| ApiError::internal())?;
        if let Err(err) = self
            .kernel
            .reconcile_workspace_once(ws_id, generation, root)
        {
            self.release_reconcile(ws_id, generation);
            return Err(err.into());
        }
        Ok(generation)
    }

    /// 仅当该代次租约仍活跃时清理，避免并发切代误删新状态。
    pub(super) fn release_reconcile(&self, ws_id: &str, generation: u64) {
        if self.leases.release_generation(ws_id, generation) {
            self.kernel.invalidate_workspace_reconcile(ws_id);
        }
    }
}

fn unc(path: &Path) -> bool {
    let raw = path.as_os_str().to_string_lossy();
    ["\\\\", "//", "\\/", "/\\"]
        .iter()
        .any(|prefix| raw.starts_with(prefix))
}

fn missing_directory(path: &Path) -> ApiError {
    let display = std::path::absolute(path).unwrap_or_else(|_| path.into());
    ApiError::new(
        StatusCode::NOT_FOUND,
        format!("Workspace directory not found: {}", display.display()),
    )
}

fn canonical_dir(path: &Path) -> io::Result<PathBuf> {
    let resolved = std::fs::canonicalize(path)?;
    if !resolved.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            "workspace is not a directory",
        ));
    }
    #[cfg(windows)]
    {
        let text = resolved.to_string_lossy();
        if let Some(rest) = text.strip_prefix(r"\\?\UNC\") {
            return Ok(PathBuf::from(format!(r"\\{rest}")));
        }
        if let Some(rest) = text.strip_prefix(r"\\?\") {
            return Ok(PathBuf::from(rest));
        }
    }
    Ok(resolved)
}

const GIT_ENV_ALLOW: &str = concat!(
    "PATH PATHEXT SYSTEMROOT WINDIR SYSTEMDRIVE COMSPEC PROGRAMDATA ",
    "PROGRAMFILES PROGRAMFILES(X86) PROGRAMW6432 COMMONPROGRAMFILES ",
    "COMMONPROGRAMFILES(X86) HOME USERPROFILE USERNAME USER HOMEDRIVE ",
    "HOMEPATH APPDATA LOCALAPPDATA TEMP TMP TMPDIR LANG LANGUAGE LC_ALL ",
    "LC_CTYPE LC_MESSAGES TZ TERM NO_COLOR GIT_ALLOW_PROTOCOL",
);

fn git_command() -> Command {
    let mut cmd = Command::new("git");
    cmd.env_clear().env("GIT_TERMINAL_PROMPT", "0");
    for (key, value) in std::env::vars_os() {
        let allowed = key.to_str().is_some_and(|name| {
            GIT_ENV_ALLOW
                .split_ascii_whitespace()
                .any(|k| name.eq_ignore_ascii_case(k))
        });
        if allowed {
            cmd.env(key, value);
        }
    }
    #[cfg(windows)]
    cmd.env("NoDefaultCurrentDirectoryInExePath", "1");
    cmd
}

fn git_toplevel(root: &Path) -> Option<(PathBuf, PathBuf)> {
    let output = git_command()
        .args([
            "-c",
            "core.quotepath=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgSign=false",
            "-c",
            "core.fsmonitor=false",
            "rev-parse",
            "--show-toplevel",
            "--git-common-dir",
        ])
        .current_dir(root)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&output.stdout);
    let mut lines = raw.trim().lines();
    let top = PathBuf::from(lines.next()?);
    let common = root.join(lines.next()?);
    Some((top, common))
}

/// 解析打开目标（物理路径 + git 顶层/工作树归并），失败显式返回错误。
pub(super) fn resolve_open_target(path: &Path) -> Result<OpenTarget, ApiError> {
    if unc(path) {
        return Err(unc_error(path));
    }
    let physical = canonical_dir(path).map_err(|_| missing_directory(path))?;
    if unc(&physical) {
        return Err(unc_error(&physical));
    }
    let effective = match git_toplevel(&physical) {
        Some((top, common)) => {
            let git_dir = canonical_dir(&common).map_err(|_| ApiError::internal())?;
            let main = git_dir.parent().filter(|main| {
                git_dir.ends_with(".git")
                    && [".harness", ".lockbay"]
                        .iter()
                        .any(|name| top.starts_with(main.join(name)))
            });
            match main {
                Some(main) => canonical_dir(main).map_err(|_| ApiError::internal())?,
                None => canonical_dir(&top).map_err(|_| ApiError::internal())?,
            }
        }
        None => physical,
    };
    let raw = effective.to_str().ok_or_else(ApiError::internal)?;
    Ok(OpenTarget {
        id: WorkspaceId::for_resolved_root(raw).to_string(),
        root: effective,
    })
}

fn unc_error(path: &Path) -> ApiError {
    ApiError::new(
        StatusCode::BAD_REQUEST,
        format!(
            "UNC network workspace path is not allowed: {}",
            path.display()
        ),
    )
}
