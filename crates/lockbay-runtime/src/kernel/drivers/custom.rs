use super::{
    AgentDriver, DriverDecoder, DriverMeta, LaunchInput, LaunchPlan, LineDecoder, Protocol, plan,
};
use crate::artifacts::Result;
use lockbay_core::ExecKey;

pub(crate) struct CustomDriver;

impl AgentDriver for CustomDriver {
    fn plan(&self, input: &LaunchInput) -> Result<LaunchPlan> {
        plan::custom_plan(input)
    }

    fn decoder(&self, key: ExecKey) -> Box<dyn DriverDecoder> {
        Box::new(LineDecoder::new(Protocol::Custom, key))
    }

    fn meta(&self) -> DriverMeta {
        DriverMeta {
            custom_preset: true,
            ..DriverMeta::NONE
        }
    }

    fn resume_config_error(
        &self,
        _has_prompt: bool,
        custom_cmd: Option<&str>,
    ) -> Option<&'static str> {
        if custom_cmd.is_none_or(|cmd| cmd.trim().is_empty()) {
            Some("resume_missing_config: custom goal requires explicit custom_cmd")
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::drivers::{InputMode, TurnMode};
    use lockbay_core::{IsolationMode, PermissionMode, ProcessKind};
    use std::path::PathBuf;

    fn input(custom_cmd: Option<String>) -> LaunchInput {
        LaunchInput {
            preset_id: "custom".into(),
            repo_root: PathBuf::from("."),
            model_name: None,
            reasoning_effort: None,
            custom_cmd,
            permission: PermissionMode::Auto,
            role: ProcessKind::Root,
            isolation: IsolationMode::SharedReadWrite,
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
    fn custom_requires_non_empty_command() {
        for req in [input(None), input(Some("   ".into()))] {
            let error = CustomDriver
                .plan(&req)
                .err()
                .unwrap_or_else(|| panic!("empty custom_cmd must be rejected"));
            assert!(error.to_string().contains("custom_cmd"), "{error}");
        }
    }

    #[test]
    fn custom_plan_resolves_exe_argv_and_preserves_allowed_env() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let exe = temp_exe(&dir);
        let mut req = input(Some(format!("\"{}\" --mode fast", exe.display())));
        req.extra_env = vec![("LOCKBAY_CONTEXT_MODE".into(), "fresh".into())];
        let plan = CustomDriver
            .plan(&req)
            .unwrap_or_else(|e| panic!("plan failed: {e}"));
        assert_eq!(
            plan.program,
            dunce::canonicalize(&exe).unwrap_or_else(|e| panic!("{e}"))
        );
        assert_eq!(plan.argv, vec!["--mode", "fast"]);
        assert_eq!(plan.input_mode, InputMode::StdinPrompt);
        assert_eq!(plan.turn_mode, TurnMode::SingleTurn);
        assert!(plan.resume_args.is_empty());
        assert_eq!(plan.extra_env, req.extra_env);
    }

    #[test]
    fn custom_rejects_reserved_env_and_control_characters() {
        let mut reserved = input(Some("tool".into()));
        reserved.extra_env = vec![("LOCKBAY_TOKEN".into(), "x".into())];
        let error = CustomDriver
            .plan(&reserved)
            .err()
            .unwrap_or_else(|| panic!("reserved env must be rejected"));
        assert!(error.to_string().contains("reserved"), "{error}");

        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let exe = temp_exe(&dir);
        let control = input(Some(format!("\"{}\" \"bad\narg\"", exe.display())));
        assert!(CustomDriver.plan(&control).is_err());
    }
}
