use super::{
    AgentDriver, DriverDecoder, DriverMeta, LaunchInput, LaunchPlan, LineDecoder, Protocol,
    exec_path, plan, plan::PlanShape,
};
use crate::artifacts::Result;
use lockbay_core::{ExecKey, PermissionMode};

pub(crate) struct ClaudeDriver;

impl AgentDriver for ClaudeDriver {
    fn plan(&self, input: &LaunchInput) -> Result<LaunchPlan> {
        if plan::has_custom_cmd(input) {
            return plan::custom_plan(input);
        }
        plan::validate_extra_env(&input.extra_env)?;
        let (argv, resume_args) = build_argv(input)?;
        let program = exec_path::resolve_preset_program("claude")?;
        plan::finish_plan(
            program,
            argv,
            &input.extra_env,
            PlanShape::standard(resume_args),
        )
    }

    fn decoder(&self, key: ExecKey) -> Box<dyn DriverDecoder> {
        Box::new(LineDecoder::new(Protocol::Claude, key))
    }

    fn meta(&self) -> DriverMeta {
        DriverMeta {
            display_model: Some("Claude Opus 4.6"),
            default_effort: Some("high"),
            turn_scoped_native: true,
            ..DriverMeta::NONE
        }
    }
}

pub(crate) fn build_argv(input: &LaunchInput) -> Result<(Vec<String>, Vec<String>)> {
    let model = plan::resolve_model("claude", "Claude Opus 4.6", input.model_name.as_deref())?;
    let effort = input
        .reasoning_effort
        .as_deref()
        .map(plan::normalize_effort)
        .transpose()?;
    let mut argv = args(model.as_deref(), effort.as_deref(), input.permission)?;
    let resume = apply_resume(&mut argv, input.session_id.as_deref());
    Ok((argv, resume))
}

/// Claude Code `--print --output-format stream-json` 锁定旗标序列。
pub(crate) fn args(
    model: Option<&str>,
    effort: Option<&str>,
    permission: PermissionMode,
) -> Result<Vec<String>> {
    let mut argv = vec![
        "--print".to_owned(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--verbose".to_owned(),
    ];
    if let Some(model) = model {
        argv.push("--model".to_owned());
        argv.push(plan::validate_slug(model)?);
    }
    if let Some(effort) = effort {
        argv.push("--effort".to_owned());
        argv.push(plan::normalize_effort(effort)?);
    }
    let (mode, prompts) = match permission {
        PermissionMode::Ask => ("manual", Some("none")),
        PermissionMode::AcceptEdits => ("acceptEdits", Some("none")),
        PermissionMode::Auto => ("auto", Some("none")),
        PermissionMode::FullAccess => ("bypassPermissions", None),
    };
    argv.push("--permission-mode".to_owned());
    argv.push(mode.to_owned());
    if let Some(prompts) = prompts {
        argv.push("--permission-prompts".to_owned());
        argv.push(prompts.to_owned());
    }
    Ok(argv)
}

pub(crate) fn apply_resume(argv: &mut Vec<String>, session_id: Option<&str>) -> Vec<String> {
    let Some(session) = plan::safe_session_id(session_id) else {
        return Vec::new();
    };
    let resume = vec!["--resume".to_owned(), session.to_owned()];
    argv.extend(resume.clone());
    resume
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{IsolationMode, ProcessKind};
    use std::path::PathBuf;

    fn input(
        model: Option<&str>,
        effort: Option<&str>,
        permission: PermissionMode,
        session: Option<&str>,
    ) -> LaunchInput {
        LaunchInput {
            preset_id: "claude".into(),
            repo_root: PathBuf::from("."),
            model_name: model.map(str::to_owned),
            reasoning_effort: effort.map(str::to_owned),
            custom_cmd: None,
            permission,
            role: ProcessKind::Root,
            isolation: IsolationMode::Worktree,
            session_id: session.map(str::to_owned),
            extra_env: Vec::new(),
        }
    }

    #[test]
    fn claude_argv_matches_stream_json_flags_and_permission_modes() {
        let (argv, resume) = build_argv(&input(
            Some("Claude Opus 4.6"),
            Some("HIGH"),
            PermissionMode::Ask,
            None,
        ))
        .unwrap_or_else(|e| panic!("build argv failed: {e}"));
        assert_eq!(
            argv,
            vec![
                "--print",
                "--output-format",
                "stream-json",
                "--verbose",
                "--model",
                "claude-opus-4-6",
                "--effort",
                "high",
                "--permission-mode",
                "manual",
                "--permission-prompts",
                "none",
            ]
        );
        assert!(resume.is_empty());

        let (bypass, _) = build_argv(&input(None, None, PermissionMode::FullAccess, None))
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(
            bypass
                .windows(2)
                .any(|window| window == ["--permission-mode", "bypassPermissions"])
        );
        assert!(!bypass.iter().any(|arg| arg == "--permission-prompts"));
        assert!(
            bypass
                .windows(2)
                .any(|window| window == ["--model", "claude-opus-4-6"])
        );
    }

    #[test]
    fn claude_resume_args_require_safe_session_id() {
        let (argv, resume) = build_argv(&input(None, None, PermissionMode::Auto, Some("sess-123")))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(resume, vec!["--resume", "sess-123"]);
        assert_eq!(&argv[argv.len() - 2..], ["--resume", "sess-123"]);

        let (argv, resume) = build_argv(&input(None, None, PermissionMode::Auto, Some("--evil")))
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(resume.is_empty());
        assert!(!argv.iter().any(|arg| arg == "--resume"));
    }

    #[test]
    fn claude_rejects_reserved_extra_env_before_launch_resolution() {
        let mut req = input(None, None, PermissionMode::Auto, None);
        req.extra_env = vec![("LOCKBAY_PROC_TOKEN".into(), "x".into())];
        let error = ClaudeDriver
            .plan(&req)
            .err()
            .unwrap_or_else(|| panic!("reserved env must be rejected"));
        assert!(error.to_string().contains("reserved"), "{error}");
        req.extra_env = vec![("path".into(), "/evil".into())];
        assert!(ClaudeDriver.plan(&req).is_err());
    }
}
