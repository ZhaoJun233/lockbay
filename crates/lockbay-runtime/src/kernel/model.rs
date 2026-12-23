use crate::{
    artifacts::{ArtifactError as E, Result},
    worktrees::Worktree,
};
use lockbay_core::{IsolationMode, ProcessId};
use std::path::PathBuf;

pub fn default_cli_model(preset_id: &str) -> Option<&'static str> {
    super::provider::default_cli_model(preset_id)
}

pub fn default_preset_model(preset_id: &str) -> (Option<String>, Option<String>) {
    let Ok(driver) = super::drivers::driver_for(preset_id) else {
        return (None, None);
    };
    let meta = driver.meta();
    (
        meta.display_model.map(str::to_owned),
        meta.default_effort.map(str::to_owned),
    )
}

/// 解析生效模型名：显式参数 > `custom_cmd` 内 `--model`/`-m` > 预设默认模型名。
/// 原始值先校验再采用，超长或含非法字符显式报错，绝不静默截断。
pub fn resolve_model_name(
    preset_id: &str,
    explicit: Option<&str>,
    custom_cmd: Option<&str>,
) -> Result<Option<String>> {
    if let Some(name) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return super::provider::validate_model_name(preset_id, explicit.unwrap_or(name)).map(Some);
    }
    if let Some(raw) = custom_cmd
        && let Ok(words) = split_command(raw)
        && let Some(found) = extract_flag(&words, &["--model", "-m"])
    {
        return super::provider::validate_model_name(preset_id, &found).map(Some);
    }
    Ok(default_preset_model(preset_id).0)
}

/// 解析并校验推理强度档位（如 `low / medium / high / xhigh`），显式非法值硬拒绝。
pub fn resolve_reasoning_effort(preset_id: &str, explicit: Option<&str>) -> Result<Option<String>> {
    match explicit {
        None => Ok(default_preset_model(preset_id).1),
        Some(raw) => {
            if raw.trim().is_empty() {
                return Err(E::Invalid(format!(
                    "Unsupported reasoning_effort '{raw}'; expected one of minimal/low/medium/high/xhigh/max"
                )));
            }
            super::provider::normalized_effort(raw).map(Some)
        }
    }
}

fn extract_flag(words: &[String], flags: &[&str]) -> Option<String> {
    let mut it = words.iter();
    while let Some(tok) = it.next() {
        for flag in flags {
            if tok == flag {
                return it
                    .next()
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty());
            }
            if let Some(val) = tok.strip_prefix(&format!("{flag}=")) {
                let trimmed = val.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_owned());
                }
            }
        }
    }
    None
}

pub(crate) fn split_command(raw: &str) -> Result<Vec<String>> {
    #[cfg(unix)]
    {
        shell_words::split(raw).map_err(|e| E::Invalid(format!("Invalid custom_cmd quoting: {e}")))
    }
    #[cfg(windows)]
    {
        let mut out = Vec::new();
        let mut word = String::new();
        let (mut quote, mut started) = (false, false);
        let mut chars = raw.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\\' if chars.peek() == Some(&'"') => {
                    chars.next();
                    word.push('"');
                    started = true;
                }
                '"' => {
                    quote = !quote;
                    started = true;
                }
                c if !quote && c.is_whitespace() => {
                    if started {
                        out.push(std::mem::take(&mut word));
                        started = false;
                    }
                }
                c => {
                    word.push(c);
                    started = true;
                }
            }
        }
        if quote {
            return Err(E::Invalid(
                "Invalid custom_cmd quoting: No closing quotation".into(),
            ));
        }
        if started {
            out.push(word);
        }
        Ok(out)
    }
}

pub(super) fn build_root_env(
    api_port: u16,
    cfg: &super::root_guard::RootConfig,
    proc_id: &lockbay_core::ProcessId,
) -> Vec<(String, String)> {
    let mut env = vec![
        (
            "LOCKBAY_API_URL".to_owned(),
            format!("http://127.0.0.1:{api_port}"),
        ),
        ("LOCKBAY_CLIENT_HEADER".to_owned(), "agent-kernel".into()),
        ("LOCKBAY_WORKSPACE_ID".to_owned(), cfg.workspace_id.clone()),
        ("LOCKBAY_GOAL_ID".to_owned(), cfg.goal_id.to_string()),
        ("LOCKBAY_PROCESS_ID".to_owned(), proc_id.to_string()),
        (
            "LOCKBAY_SKILLS_INDEX".to_owned(),
            cfg.skills_index_path.display().to_string(),
        ),
    ];
    if let Some(m) = &cfg.model_name {
        env.push(("LOCKBAY_MODEL_NAME".to_owned(), m.clone()));
    }
    if let Some(e) = &cfg.reasoning_effort {
        env.push(("LOCKBAY_REASONING_EFFORT".to_owned(), e.clone()));
    }
    if !super::provider::is_same_package_cli_available() {
        env.push(("LOCKBAY_KERNEL_CLI".to_owned(), "disabled".into()));
    }
    env
}

/// 为 Root 准备执行目录：Worktree 模式强制要求有效 Git 仓库且创建失败直接报错，绝不静默回退主仓。
pub(super) fn authorize_root_cfg(cfg: &super::root_guard::RootConfig) -> Result<()> {
    super::provider::authorize_root(&super::provider::RootPolicy {
        provider: &cfg.preset_id,
        role: lockbay_core::ProcessKind::Root,
        isolation: cfg.isolation_mode,
        permission: cfg.permission_mode,
        custom_script: cfg
            .custom_cmd
            .as_deref()
            .is_some_and(|cmd| !cmd.trim().is_empty()),
        trusted_custom_script: true,
        has_reference_dirs: !cfg.policy_gate.context().scope.reference_dirs().is_empty(),
    })
}

pub(super) fn record_root_worktree(
    board: &lockbay_store::Blackboard,
    cfg: &super::root_guard::RootConfig,
    proc_id: &ProcessId,
    generation: u32,
) -> Result<()> {
    let now = super::worktree_archive::now_utc_rfc3339()?;
    let base = super::worktree_archive::head_oid(&cfg.repo_root)?;
    let branch = format!("lockbay/{}", proc_id.as_str());
    super::worktree_archive::record_prepared_worktree(
        board,
        &super::worktree_archive::PreparedWorktreeSpec {
            workspace_id: &cfg.workspace_id,
            worktree_id: proc_id.as_str(),
            process_id: Some(proc_id.as_str()),
            goal_id: Some(cfg.goal_id.as_str()),
            generation: Some(generation),
            branch: Some(&branch),
            base_oid: base.as_deref(),
            now_rfc3339: &now,
        },
    )?;
    super::worktree_archive::mark_worktree_running(
        board,
        super::worktree_archive::WorktreeKey {
            workspace_id: &cfg.workspace_id,
            worktree_id: proc_id.as_str(),
        },
        &now,
    )?;
    Ok(())
}

pub(super) fn prepare_cwd(
    cfg: &super::root_guard::RootConfig,
    proc_id: &ProcessId,
) -> Result<(PathBuf, Option<String>, Option<Worktree>)> {
    if cfg.isolation_mode == IsolationMode::Worktree {
        if !cfg.repo_root.join(".git").exists() {
            return Err(E::Invalid(
                "worktree isolation requires a Git repository".into(),
            ));
        }
        let wt = Worktree::locate(&cfg.repo_root, proc_id.as_safe_id())?;
        wt.create(None)?;
        let path = wt.planned_path().to_path_buf();
        return Ok((path.clone(), Some(path.display().to_string()), Some(wt)));
    }
    Ok((cfg.repo_root.clone(), None, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_names_validate_raw_values_before_use() {
        assert_eq!(
            resolve_model_name("claude", Some("Claude Opus 4.6"), None)
                .ok()
                .flatten()
                .as_deref(),
            Some("Claude Opus 4.6")
        );
        let over = format!("{}!", "a".repeat(128));
        assert!(resolve_model_name("claude", Some(&over), None).is_err());
        assert!(resolve_model_name("claude", Some("bad model"), None).is_err());
        assert!(resolve_model_name("claude", Some("-rf"), None).is_err());
        assert_eq!(
            resolve_model_name("codex", None, Some("codex -m gpt-5.3-codex -c x=1"))
                .ok()
                .flatten()
                .as_deref(),
            Some("gpt-5.3-codex")
        );
        assert!(resolve_reasoning_effort("claude", Some("MINIMAL")).is_ok());
        assert!(resolve_reasoning_effort("claude", Some("turbo")).is_err());
    }
}
