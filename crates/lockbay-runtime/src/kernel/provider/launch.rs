use super::{
    claude, codex, gemini,
    slug::{ALLOWED_EFFORTS, validate_effort, validate_model_slug},
    trust, version,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::model::default_preset_model,
};

pub(crate) fn default_cli_model(preset_id: &str) -> Option<&'static str> {
    match preset_id {
        "claude" => Some(claude::default_model()),
        "codex" => Some(codex::default_model()),
        "gemini" => Some(gemini::default_model()),
        _ => None,
    }
}

pub(crate) fn supported_efforts(preset_id: &str) -> Vec<String> {
    match preset_id {
        "claude" | "codex" | "gemini" => ALLOWED_EFFORTS.iter().map(|s| (*s).to_owned()).collect(),
        _ => Vec::new(),
    }
}

pub(crate) fn normalized_effort(raw: &str) -> Result<String> {
    validate_effort(raw)
}

pub(crate) fn validate_model_name(preset_id: &str, raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || raw.len() > 128 {
        return Err(E::Invalid(
            "model_name must be a non-empty model slug up to 128 bytes".into(),
        ));
    }
    let default_display = default_preset_model(preset_id).0;
    if default_display
        .as_deref()
        .is_some_and(|display| display.eq_ignore_ascii_case(trimmed))
    {
        return Ok(trimmed.to_owned());
    }
    validate_model_slug(trimmed)
}

pub(crate) fn probe_version(preset_id: &str, custom_script: bool) -> Option<String> {
    if custom_script {
        None
    } else {
        version::probe_provider_version(preset_id)
    }
}

pub(crate) fn derived_custom_script_trusted(custom_cmd: Option<&str>) -> bool {
    custom_cmd.is_some_and(trust::is_trusted_derived_custom_script)
}
