#[cfg(windows)]
use super::batch;
use crate::{
    artifacts::{ArtifactError as E, Result},
    discovery::{self, cli_presets},
};
use std::path::{Path, PathBuf};

/// 准备后的启动命令：Windows batch 场景 program 为 cmd.exe 且 raw_tail 非空。
pub(crate) struct PreparedCommand {
    pub program: PathBuf,
    pub argv: Vec<String>,
    pub raw_tail: Option<String>,
}

pub(crate) fn has_control(raw: &str) -> bool {
    raw.bytes().any(|b| b == 0 || b == b'\r' || b == b'\n')
}

/// 拒绝 UNC/设备路径与非本地 Windows 路径，先于任何文件系统探测。
pub(crate) fn reject_nonlocal_path_str(raw: &str) -> Result<()> {
    if raw.is_empty() {
        return Err(E::Invalid("empty executable path".into()));
    }
    if raw.starts_with("\\\\") || raw.starts_with("//") || raw.starts_with("\\??\\") {
        return Err(E::Forbidden(format!(
            "UNC or remote path is not allowed: {raw}"
        )));
    }
    #[cfg(windows)]
    {
        let bytes = raw.as_bytes();
        let local = bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && matches!(bytes[2], b'\\' | b'/');
        if !local {
            return Err(E::Forbidden(format!(
                "Non-local Windows path is not allowed: {raw}"
            )));
        }
    }
    Ok(())
}

pub(crate) fn resolve_preset_program(preset_id: &str) -> Result<PathBuf> {
    let resolved = cli_presets()
        .into_iter()
        .find(|preset| preset.preset_id == preset_id)
        .and_then(|preset| preset.resolved_path)
        .ok_or_else(|| E::Invalid(format!("CLI preset '{preset_id}' is not installed")))?;
    resolve_executable(Path::new(&resolved))
}

pub(crate) fn resolve_custom_exe(repo_root: &Path, first: &str) -> Result<PathBuf> {
    let candidate = Path::new(first);
    let found = if candidate.is_absolute() || candidate.components().count() > 1 {
        let joined = if candidate.is_absolute() {
            candidate.to_path_buf()
        } else {
            repo_root.join(candidate)
        };
        if let Some(raw) = joined.to_str() {
            reject_nonlocal_path_str(raw)?;
        }
        joined.is_file().then_some(joined)
    } else {
        discovery::find_executable(first)
    };
    let found = found.ok_or_else(|| E::Invalid(format!("Executable not found: {first}")))?;
    resolve_executable(&found)
}

/// Windows 优先解析 `.exe`/`.com`，随后才是受限 `.cmd`/`.bat`；非 Windows 原样返回。
pub(crate) fn resolve_executable(path: &Path) -> Result<PathBuf> {
    let raw = path
        .to_str()
        .ok_or_else(|| E::Invalid("Executable path has lossy encoding".into()))?;
    reject_nonlocal_path_str(raw)?;
    #[cfg(not(windows))]
    {
        let _ = raw;
        Ok(path.to_path_buf())
    }
    #[cfg(windows)]
    {
        let ext = path
            .extension()
            .and_then(|ext| ext.to_str())
            .map(|ext| ext.to_ascii_lowercase());
        if matches!(ext.as_deref(), Some("exe" | "com")) {
            return Ok(path.to_path_buf());
        }
        if let (Some(stem), Some(dir)) = (
            path.file_stem().and_then(|stem| stem.to_str()),
            path.parent(),
        ) {
            for ext in ["exe", "com", "cmd", "bat"] {
                let candidate = dir.join(format!("{stem}.{ext}"));
                if candidate.is_file() {
                    return Ok(candidate);
                }
            }
        }
        if batch::is_batch_path(path) {
            return Ok(path.to_path_buf());
        }
        if path.is_file() {
            return Err(E::Invalid(format!(
                "Unsupported Windows launcher (expected native executable or .cmd/.bat): {raw}"
            )));
        }
        Err(E::Invalid(format!("Executable not found: {raw}")))
    }
}

pub(crate) fn prepare_command(exe: &Path, args: &[String]) -> Result<PreparedCommand> {
    if args.iter().any(|arg| has_control(arg)) {
        return Err(E::Invalid(
            "process argument contains NUL or newline".into(),
        ));
    }
    let raw = exe
        .to_str()
        .ok_or_else(|| E::Invalid("Executable path has lossy encoding".into()))?;
    reject_nonlocal_path_str(raw)?;
    let exe =
        dunce::canonicalize(exe).map_err(|_| E::Invalid(format!("Executable not found: {raw}")))?;
    #[cfg(windows)]
    if batch::is_batch_path(&exe) {
        return batch::prepare_windows_batch(&exe, args);
    }
    Ok(PreparedCommand {
        program: exe,
        argv: args.to_vec(),
        raw_tail: None,
    })
}
