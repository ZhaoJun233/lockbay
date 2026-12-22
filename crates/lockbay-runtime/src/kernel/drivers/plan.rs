use super::{
    InputMode, LaunchInput, LaunchPlan, TurnMode,
    exec_path::{self, PreparedCommand},
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::{model::split_command, provider},
};
use std::path::PathBuf;

pub(crate) struct PlanShape {
    pub input_mode: InputMode,
    pub turn_mode: TurnMode,
    pub resume_args: Vec<String>,
}

impl PlanShape {
    pub(crate) fn standard(resume_args: Vec<String>) -> Self {
        Self {
            input_mode: InputMode::StdinPrompt,
            turn_mode: TurnMode::SingleTurn,
            resume_args,
        }
    }
}

pub(crate) fn has_custom_cmd(input: &LaunchInput) -> bool {
    input
        .custom_cmd
        .as_deref()
        .is_some_and(|cmd| !cmd.trim().is_empty())
}

pub(crate) fn validate_slug(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(E::Invalid(
            "model_name must be a non-empty model slug up to 128 bytes".into(),
        ));
    }
    let first = trimmed.as_bytes()[0];
    if !first.is_ascii_alphanumeric() {
        return Err(E::Invalid(format!(
            "model_name must start with an alphanumeric character: '{trimmed}'"
        )));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':' | b'/' | b'@'))
    {
        return Err(E::Invalid(
            "model_name contains unsafe or non-slug characters".into(),
        ));
    }
    Ok(trimmed.to_owned())
}

pub(crate) fn normalize_effort(raw: &str) -> Result<String> {
    provider::normalized_effort(raw)
}

/// 解析模型参数：空值或预设展示名映射为默认 CLI slug，其余值按 slug 严格校验。
pub(crate) fn resolve_model(
    preset_id: &str,
    default_display: &str,
    raw: Option<&str>,
) -> Result<Option<String>> {
    let trimmed = raw.map(str::trim).filter(|s| !s.is_empty());
    match trimmed {
        None => Ok(provider::default_cli_model(preset_id).map(str::to_owned)),
        Some(model) if model.eq_ignore_ascii_case(default_display) => {
            Ok(provider::default_cli_model(preset_id).map(str::to_owned))
        }
        Some(model) => validate_slug(model).map(Some),
    }
}

pub(crate) fn validate_extra_env(extra: &[(String, String)]) -> Result<()> {
    provider::validate_extra_env(extra)?;
    if extra.iter().any(|(_, value)| value.contains('\0')) {
        return Err(E::Invalid("extra_env value contains NUL".into()));
    }
    Ok(())
}

pub(crate) fn safe_session_id(raw: Option<&str>) -> Option<&str> {
    let trimmed = raw?.trim();
    (!trimmed.is_empty()
        && trimmed.len() <= 128
        && !trimmed.starts_with('-')
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')))
    .then_some(trimmed)
}

/// 自定义命令启动计划（同时供 `custom` 预设与其它预设上的 custom_cmd 覆盖路径使用）。
pub(crate) fn custom_plan(input: &LaunchInput) -> Result<LaunchPlan> {
    validate_extra_env(&input.extra_env)?;
    let raw = input
        .custom_cmd
        .as_deref()
        .filter(|cmd| !cmd.trim().is_empty())
        .ok_or_else(|| E::Invalid("custom preset requires a non-empty custom_cmd".into()))?;
    let words = split_command(raw)?;
    let (first, rest) = words
        .split_first()
        .ok_or_else(|| E::Invalid("custom_cmd is empty".into()))?;
    let exe = exec_path::resolve_custom_exe(&input.repo_root, first)?;
    finish_plan(
        exe,
        rest.to_vec(),
        &input.extra_env,
        PlanShape::standard(Vec::new()),
    )
}

pub(crate) fn finish_plan(
    program: PathBuf,
    argv: Vec<String>,
    extra_env: &[(String, String)],
    shape: PlanShape,
) -> Result<LaunchPlan> {
    validate_extra_env(extra_env)?;
    let PreparedCommand {
        program,
        argv,
        raw_tail,
    } = exec_path::prepare_command(&program, &argv)?;
    Ok(LaunchPlan {
        program,
        argv,
        extra_env: extra_env.to_vec(),
        input_mode: shape.input_mode,
        resume_args: shape.resume_args,
        turn_mode: shape.turn_mode,
        raw_tail,
    })
}
