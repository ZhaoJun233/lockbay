use super::{
    AgentDriver, DriverDecoder, DriverMeta, InputMode, LaunchInput, LaunchPlan, LineDecoder,
    Protocol, TurnMode, exec_path, plan, plan::PlanShape,
};
use crate::artifacts::Result;
use lockbay_core::ExecKey;

pub(crate) struct ShellDriver;

impl AgentDriver for ShellDriver {
    fn plan(&self, input: &LaunchInput) -> Result<LaunchPlan> {
        if plan::has_custom_cmd(input) {
            return plan::custom_plan(input);
        }
        plan::validate_extra_env(&input.extra_env)?;
        let program = exec_path::resolve_preset_program("shell")?;
        plan::finish_plan(
            program,
            Vec::new(),
            &input.extra_env,
            PlanShape {
                input_mode: InputMode::StdinShell,
                turn_mode: TurnMode::Interactive,
                resume_args: Vec::new(),
            },
        )
    }

    fn decoder(&self, key: ExecKey) -> Box<dyn DriverDecoder> {
        Box::new(LineDecoder::new(Protocol::Custom, key))
    }

    fn meta(&self) -> DriverMeta {
        DriverMeta {
            command_policy: true,
            ..DriverMeta::NONE
        }
    }

    fn resume_config_error(
        &self,
        has_prompt: bool,
        _custom_cmd: Option<&str>,
    ) -> Option<&'static str> {
        (!has_prompt).then_some(
            "resume_missing_config: shell goal history cannot be replayed; supply an explicit prompt",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{IsolationMode, PermissionMode, ProcessKind};
    use std::path::PathBuf;

    fn input(custom_cmd: Option<String>) -> LaunchInput {
        LaunchInput {
            preset_id: "shell".into(),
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
    fn shell_custom_override_resolves_executable_argv_and_extra_env() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let exe = temp_exe(&dir);
        let command = format!("\"{}\" alpha beta", exe.display());
        let mut req = input(Some(command));
        req.extra_env = vec![("LOCKBAY_CONTEXT_MODE".into(), "fresh".into())];
        let plan = ShellDriver
            .plan(&req)
            .unwrap_or_else(|e| panic!("plan failed: {e}"));
        assert_eq!(
            plan.program,
            dunce::canonicalize(&exe).unwrap_or_else(|e| panic!("{e}"))
        );
        assert_eq!(plan.argv, vec!["alpha", "beta"]);
        assert_eq!(plan.input_mode, InputMode::StdinPrompt);
        assert_eq!(plan.turn_mode, TurnMode::SingleTurn);
        assert!(plan.resume_args.is_empty());
        assert_eq!(
            plan.extra_env,
            vec![("LOCKBAY_CONTEXT_MODE".to_owned(), "fresh".to_owned())]
        );
    }

    #[test]
    fn shell_preset_plan_is_interactive_or_reports_missing() {
        match ShellDriver.plan(&input(None)) {
            Ok(plan) => {
                assert!(plan.argv.is_empty());
                assert_eq!(plan.input_mode, InputMode::StdinShell);
                assert_eq!(plan.turn_mode, TurnMode::Interactive);
                assert!(plan.resume_args.is_empty());
            }
            Err(error) => assert!(error.to_string().contains("not installed"), "{error}"),
        }
    }

    #[test]
    fn shell_rejects_reserved_extra_env() {
        let mut req = input(None);
        req.extra_env = vec![("LOCKBAY_PROC_TOKEN".into(), "x".into())];
        let error = ShellDriver
            .plan(&req)
            .err()
            .unwrap_or_else(|| panic!("reserved env must be rejected"));
        assert!(error.to_string().contains("reserved"), "{error}");
    }
}
