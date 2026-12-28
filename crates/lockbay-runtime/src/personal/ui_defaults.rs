use super::{
    Personal, config,
    permissions::{ensure_private_dir, reject_unsafe, write_temp_and_replace},
};
use crate::kernel::{CanonicalReadOnlyPath, paths::MAX_REFERENCE_DIRS};
use lockbay_core::{PermissionMode, SafeId};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

const FILE: &str = "ui-defaults.toml";
const OFFICIAL: [&str; 3] = ["claude", "codex", "gemini"];

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PresetDefaultOverride {
    model_name: Option<String>,
    reasoning_effort: Option<String>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UiDefaults {
    schema_version: u8,
    version: u64,
    selected_preset_id: Option<String>,
    preset_defaults: BTreeMap<String, PresetDefaultOverride>,
    #[schemars(with = "String")]
    default_permission_mode: PermissionMode,
    workspace_reference_dirs: BTreeMap<String, Vec<String>>,
}
impl Default for UiDefaults {
    fn default() -> Self {
        Self {
            schema_version: 1,
            version: 0,
            selected_preset_id: None,
            preset_defaults: BTreeMap::new(),
            default_permission_mode: PermissionMode::default(),
            workspace_reference_dirs: BTreeMap::new(),
        }
    }
}
fn selection<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Option<String>>, D::Error> {
    Option::deserialize(d).map(Some)
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DefaultsPatch {
    version: u64,
    schema_version: Option<u8>,
    #[serde(default, deserialize_with = "selection")]
    selected_preset_id: Option<Option<String>>,
    #[serde(default)]
    preset_defaults: BTreeMap<String, PresetOverridePatch>,
    #[schemars(with = "Option<String>")]
    default_permission_mode: Option<PermissionMode>,
    #[serde(default)]
    workspace_reference_dirs: BTreeMap<String, Vec<String>>,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct PresetOverridePatch {
    #[serde(default, deserialize_with = "selection")]
    #[schemars(with = "Option<String>")]
    model_name: Option<Option<String>>,
    #[serde(default, deserialize_with = "selection")]
    #[schemars(with = "Option<String>")]
    reasoning_effort: Option<Option<String>>,
}
#[derive(Debug, thiserror::Error)]
pub enum UiDefaultsError {
    #[error("Invalid defaults")]
    Invalid,
    #[error("Defaults version conflict")]
    Conflict,
    #[error("Defaults unavailable")]
    Io(#[from] io::Error),
}
use UiDefaultsError::{Conflict, Invalid};
fn nonblank(s: String) -> Option<String> {
    let s = s.trim();
    (!s.is_empty()).then(|| s.to_owned())
}
impl UiDefaults {
    fn validate(&mut self) -> Result<(), UiDefaultsError> {
        self.selected_preset_id = self.selected_preset_id.take().and_then(nonblank);
        if self.schema_version != 1
            || self
                .selected_preset_id
                .as_deref()
                .is_some_and(|id| !OFFICIAL.contains(&id))
        {
            return Err(Invalid);
        }
        for (id, item) in &mut self.preset_defaults {
            if item
                .model_name
                .as_deref()
                .is_some_and(|s| s.chars().any(char::is_control))
            {
                return Err(Invalid);
            }
            item.model_name = item.model_name.take().and_then(nonblank);
            item.reasoning_effort = item.reasoning_effort.take().and_then(nonblank);
            if !OFFICIAL.contains(&id.as_str())
                || item.model_name.as_deref().is_some_and(|s| {
                    s.len() > 128
                        || !s.starts_with(|c: char| c.is_alphanumeric())
                        || !s
                            .chars()
                            .all(|c| c.is_alphanumeric() || " ._-:+/".contains(c))
                        || s.contains("..")
                        || s.split('/').any(|part| matches!(part.trim(), "" | "."))
                        || s.contains(":/")
                })
                || item
                    .reasoning_effort
                    .as_deref()
                    .is_some_and(|s| !matches!(s, "low" | "medium" | "high" | "xhigh"))
            {
                return Err(Invalid);
            }
        }
        for (id, dirs) in &self.workspace_reference_dirs {
            if id.parse::<SafeId>().is_err()
                || dirs.len() > MAX_REFERENCE_DIRS
                || dirs.iter().any(|s| {
                    !Path::new(s).is_absolute() || s.len() > 4096 || s.chars().any(char::is_control)
                })
            {
                return Err(Invalid);
            }
        }
        Ok(())
    }
    fn apply(
        &mut self,
        p: DefaultsPatch,
        roots: &BTreeMap<String, PathBuf>,
    ) -> Result<(), UiDefaultsError> {
        if p.version != self.version {
            return Err(Conflict);
        }
        if p.schema_version.is_some_and(|v| v != 1) {
            return Err(Invalid);
        }
        if let Some(id) = p.selected_preset_id {
            self.selected_preset_id = id;
        }
        if let Some(mode) = p.default_permission_mode {
            self.default_permission_mode = mode;
        }
        for (id, patch) in p.preset_defaults {
            if !OFFICIAL.contains(&id.as_str()) {
                return Err(Invalid);
            }
            let value = self
                .preset_defaults
                .entry(id)
                .or_insert(PresetDefaultOverride {
                    model_name: None,
                    reasoning_effort: None,
                });
            if let Some(model_name) = patch.model_name {
                value.model_name = model_name;
            }
            if let Some(reasoning_effort) = patch.reasoning_effort {
                value.reasoning_effort = reasoning_effort;
            }
        }
        for (id, values) in p.workspace_reference_dirs {
            let root = roots.get(&id).ok_or(Invalid)?;
            if values.len() > MAX_REFERENCE_DIRS {
                return Err(Invalid);
            }
            let mut dirs = Vec::new();
            for raw in values {
                if !Path::new(&raw).is_absolute()
                    || raw.len() > 4096
                    || raw.chars().any(char::is_control)
                {
                    return Err(Invalid);
                }
                let dir =
                    CanonicalReadOnlyPath::resolve(Path::new(&raw), root).map_err(|_| Invalid)?;
                let name = dir.as_path().to_str().ok_or(Invalid)?.to_owned();
                if !dirs.contains(&name) {
                    dirs.push(name);
                }
            }
            self.workspace_reference_dirs.insert(id, dirs);
        }
        self.version = self.version.checked_add(1).ok_or(Conflict)?;
        self.validate()
    }
}
impl Personal {
    pub fn memory_limit(&self) -> Option<usize> {
        self.settings.memory_limit
    }
    pub fn logs_dir(&self) -> PathBuf {
        self.data_dir.join("logs")
    }
    pub fn ui_defaults(&self) -> Result<UiDefaults, UiDefaultsError> {
        reject_unsafe(&self.data_dir, true)?;
        let mut value = config::read_defaults(&self.data_dir.join(FILE))?.unwrap_or_default();
        value.validate()?;
        Ok(value)
    }
    /// Only saves draft preferences, never mutates a Goal or a running CLI.
    pub fn patch_defaults(
        &self,
        p: DefaultsPatch,
        roots: &BTreeMap<String, PathBuf>,
    ) -> Result<UiDefaults, UiDefaultsError> {
        let _lock = self
            .defaults_lock
            .lock()
            .map_err(|_| io::Error::other("defaults lock"))?;
        let mut value = self.ui_defaults()?;
        value.apply(p, roots)?;
        let text = toml::to_string(&value).map_err(|_| Invalid)?;
        if text.len() > 65536 {
            return Err(Invalid);
        }
        ensure_private_dir(&self.data_dir)?;
        let target = self.data_dir.join(FILE);
        reject_unsafe(&target, false)?;
        let tmp = self.data_dir.join(format!(
            ".ui-defaults.{}.tmp",
            uuid::Uuid::new_v4().simple()
        ));
        if let Err(e) = write_temp_and_replace(&tmp, &target, &text) {
            let _ = fs::remove_file(tmp);
            return Err(e.into());
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_model_ids_accept_namespaces_but_reject_path_syntax() {
        for (name, valid) in [
            ("sample/fleet/xyz-1.2-alpha", true),
            ("anthropic/claude-opus-4-6", true),
            ("vendor/sample/fleet/widget-2-beta", true),
            ("Claude Opus 4.6", true),
            ("../bad", false),
            ("a/../b", false),
            ("/leading", false),
            ("trailing/", false),
            ("a//b", false),
            (r"a\b", false),
            ("a\n", false),
            ("a\tb", false),
            ("C:/bad", false),
            ("a/./b", false),
            (&"a".repeat(129), false),
        ] {
            let mut defaults = UiDefaults::default();
            defaults.preset_defaults.insert(
                "claude".into(),
                PresetDefaultOverride {
                    model_name: Some(name.into()),
                    reasoning_effort: None,
                },
            );
            assert_eq!(defaults.validate().is_ok(), valid, "{name:?}");
        }
    }
}
