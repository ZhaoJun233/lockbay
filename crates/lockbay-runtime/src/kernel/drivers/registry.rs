use super::{
    AgentDriver, claude::ClaudeDriver, codex::CodexDriver, custom::CustomDriver,
    gemini::GeminiDriver, shell::ShellDriver,
};
use crate::artifacts::{ArtifactError as E, Result};
use std::sync::Arc;

/// 仓库默认 provider 预设（仅 drivers 层持有字面量）。
pub fn default_preset_id() -> &'static str {
    "claude"
}

/// 按 preset_id 返回统一 Driver 端口，消除编排层 `match preset_id` 字面量分支。
pub fn driver_for(preset: &str) -> Result<Arc<dyn AgentDriver>> {
    match preset {
        "claude" => Ok(Arc::new(ClaudeDriver)),
        "codex" => Ok(Arc::new(CodexDriver)),
        "gemini" => Ok(Arc::new(GeminiDriver)),
        "shell" => Ok(Arc::new(ShellDriver)),
        "custom" => Ok(Arc::new(CustomDriver)),
        other => Err(E::Invalid(format!("Unsupported preset_id '{other}'"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::drivers::{DriverFrame, LaunchInput};
    use lockbay_core::{ExecKey, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind};
    use std::path::PathBuf;

    const PRESETS: [&str; 5] = ["claude", "codex", "gemini", "shell", "custom"];

    fn key() -> ExecKey {
        let goal_id: GoalId = "goal-1"
            .parse()
            .unwrap_or_else(|e| panic!("bad goal id: {e}"));
        let process_id: ProcessId = "proc-1"
            .parse()
            .unwrap_or_else(|e| panic!("bad process id: {e}"));
        ExecKey::new(goal_id, process_id, 1, 1)
    }

    fn input(preset_id: &str, custom_cmd: Option<String>) -> LaunchInput {
        LaunchInput {
            preset_id: preset_id.to_owned(),
            repo_root: PathBuf::from("."),
            model_name: None,
            reasoning_effort: None,
            custom_cmd,
            permission: PermissionMode::Auto,
            role: ProcessKind::Root,
            isolation: IsolationMode::Worktree,
            session_id: None,
            extra_env: Vec::new(),
        }
    }

    fn temp_exe(dir: &tempfile::TempDir) -> PathBuf {
        let name = if cfg!(windows) { "tool.exe" } else { "tool" };
        let path = dir.path().join(name);
        let _ = std::fs::write(&path, "MZ");
        path
    }

    #[test]
    fn registry_resolves_all_five_presets_and_rejects_unknown() {
        for preset in PRESETS {
            let driver = driver_for(preset).unwrap_or_else(|e| panic!("{preset}: {e}"));
            let mut decoder = driver.decoder(key());
            let events = decoder
                .push(DriverFrame::SafeStdout("hello"))
                .unwrap_or_else(|e| panic!("{preset}: {e}"));
            assert!(!events.is_empty(), "{preset}");
            assert!(events.iter().all(|event| event.is_display_safe()));
        }
        assert!(driver_for("unknown").is_err());
    }

    #[test]
    fn all_presets_decode_private_usage_from_raw_frames() {
        let cases = [
            (
                "claude",
                r#"{"type":"assistant","session_id":"s-1","message":{"usage":{"input_tokens":10,"output_tokens":2}}}"#,
            ),
            (
                "codex",
                r#"{"type":"turn.completed","usage":{"input_tokens":4,"output_tokens":1}}"#,
            ),
            (
                "gemini",
                r#"{"type":"result","status":"success","stats":{"total_tokens":9}}"#,
            ),
            (
                "shell",
                r#"{"type":"usage","tokens":3,"cost_minor":0,"currency":"USD"}"#,
            ),
            (
                "custom",
                r#"{"type":"usage","tokens":3,"cost_minor":0,"currency":"USD"}"#,
            ),
        ];
        for (preset, line) in cases {
            let driver = driver_for(preset).unwrap_or_else(|e| panic!("{preset}: {e}"));
            let mut decoder = driver.decoder(key());
            let events = decoder
                .push(DriverFrame::RawStdout(line))
                .unwrap_or_else(|e| panic!("{preset}: {e}"));
            assert!(
                events
                    .iter()
                    .any(|event| matches!(event, lockbay_core::DriverEvent::Usage(_))),
                "{preset}: {events:?}"
            );
            assert!(
                events.iter().all(|event| event.is_private()),
                "{preset}: {events:?}"
            );
        }
    }

    #[test]
    fn all_presets_reject_reserved_env_and_accept_custom_override() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let exe = temp_exe(&dir);
        let command = format!("\"{}\" arg1", exe.display());
        for preset in PRESETS {
            let mut reserved = input(preset, Some(command.clone()));
            reserved.extra_env = vec![("LOCKBAY_PROC_TOKEN".into(), "x".into())];
            let driver = driver_for(preset).unwrap_or_else(|e| panic!("{preset}: {e}"));
            let error = driver
                .plan(&reserved)
                .err()
                .unwrap_or_else(|| panic!("{preset} must reject reserved env"));
            assert!(error.to_string().contains("reserved"), "{preset}: {error}");

            let plan = driver
                .plan(&input(preset, Some(command.clone())))
                .unwrap_or_else(|e| panic!("{preset} custom plan failed: {e}"));
            assert_eq!(plan.argv, vec!["arg1"], "{preset}");
            assert_eq!(
                plan.program,
                dunce::canonicalize(&exe).unwrap_or_else(|e| panic!("{e}")),
                "{preset}"
            );
        }
    }
}
