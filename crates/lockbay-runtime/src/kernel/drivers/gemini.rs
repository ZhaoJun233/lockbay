use super::{
    AgentDriver, DriverDecoder, DriverMeta, LaunchInput, LaunchPlan, LineDecoder, Protocol,
    exec_path, plan, plan::PlanShape,
};
use crate::artifacts::Result;
use lockbay_core::ExecKey;

pub(crate) struct GeminiDriver;

impl AgentDriver for GeminiDriver {
    fn plan(&self, input: &LaunchInput) -> Result<LaunchPlan> {
        if plan::has_custom_cmd(input) {
            return plan::custom_plan(input);
        }
        plan::validate_extra_env(&input.extra_env)?;
        let (argv, resume_args) = build_argv(input)?;
        let program = exec_path::resolve_preset_program("gemini")?;
        plan::finish_plan(
            program,
            argv,
            &input.extra_env,
            PlanShape::standard(resume_args),
        )
    }

    fn decoder(&self, key: ExecKey) -> Box<dyn DriverDecoder> {
        Box::new(LineDecoder::new(Protocol::Gemini, key))
    }

    fn meta(&self) -> DriverMeta {
        DriverMeta {
            display_model: Some("Gemini 2.5 Pro"),
            default_effort: Some("medium"),
            turn_scoped_native: true,
            ..DriverMeta::NONE
        }
    }
}

pub(crate) fn build_argv(input: &LaunchInput) -> Result<(Vec<String>, Vec<String>)> {
    let model = plan::resolve_model("gemini", "Gemini 2.5 Pro", input.model_name.as_deref())?;
    let effort = input
        .reasoning_effort
        .as_deref()
        .map(plan::normalize_effort)
        .transpose()?;
    let mut argv = args(model.as_deref(), effort.as_deref())?;
    let resume = apply_resume(&mut argv, input.session_id.as_deref());
    Ok((argv, resume))
}

/// Gemini 权限旗标尚未验证：不追加任何权限参数，由能力预检门禁 fail-closed。
pub(crate) fn args(model: Option<&str>, effort: Option<&str>) -> Result<Vec<String>> {
    let mut argv = vec!["--output-format".to_owned(), "stream-json".to_owned()];
    if let Some(model) = model {
        argv.push("--model".to_owned());
        argv.push(plan::validate_slug(model)?);
    }
    if let Some(effort) = effort {
        argv.push("--reasoning-effort".to_owned());
        argv.push(plan::normalize_effort(effort)?);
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
    use lockbay_core::{IsolationMode, PermissionMode, ProcessKind};
    use std::path::PathBuf;

    fn input(
        model: Option<&str>,
        effort: Option<&str>,
        permission: PermissionMode,
        session: Option<&str>,
    ) -> LaunchInput {
        LaunchInput {
            preset_id: "gemini".into(),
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
    fn gemini_argv_omits_unverified_permission_flags_and_supports_resume() {
        let (auto, resume) = build_argv(&input(None, Some("medium"), PermissionMode::Auto, None))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            auto,
            vec![
                "--output-format",
                "stream-json",
                "--model",
                "gemini-2.5-pro",
                "--reasoning-effort",
                "medium",
            ]
        );
        assert!(resume.is_empty());
        let (full, _) = build_argv(&input(None, None, PermissionMode::FullAccess, None))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(full, auto[..full.len()].to_vec());
        assert!(!full.iter().any(|arg| arg.contains("permission")));

        let (resumed, resume) =
            build_argv(&input(None, None, PermissionMode::Auto, Some("g-sess-1")))
                .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(resume, vec!["--resume", "g-sess-1"]);
        assert_eq!(&resumed[resumed.len() - 2..], ["--resume", "g-sess-1"]);
    }

    #[test]
    fn gemini_rejects_reserved_extra_env() {
        let mut req = input(None, None, PermissionMode::Auto, None);
        req.extra_env = vec![("LOCKBAY_API_URL".into(), "http://evil".into())];
        let error = GeminiDriver
            .plan(&req)
            .err()
            .unwrap_or_else(|| panic!("reserved env must be rejected"));
        assert!(error.to_string().contains("reserved"), "{error}");
    }
}
