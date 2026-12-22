use super::{
    AgentDriver, DriverDecoder, DriverMeta, LaunchInput, LaunchPlan, LineDecoder, Protocol,
    exec_path, plan, plan::PlanShape,
};
use crate::artifacts::Result;
use lockbay_core::{ExecKey, PermissionMode};

pub(crate) struct CodexDriver;

impl AgentDriver for CodexDriver {
    fn plan(&self, input: &LaunchInput) -> Result<LaunchPlan> {
        if plan::has_custom_cmd(input) {
            return plan::custom_plan(input);
        }
        plan::validate_extra_env(&input.extra_env)?;
        let (argv, resume_args) = build_argv(input)?;
        let program = exec_path::resolve_preset_program("codex")?;
        plan::finish_plan(
            program,
            argv,
            &input.extra_env,
            PlanShape::standard(resume_args),
        )
    }

    fn decoder(&self, key: ExecKey) -> Box<dyn DriverDecoder> {
        Box::new(LineDecoder::new(Protocol::Codex, key))
    }

    fn meta(&self) -> DriverMeta {
        DriverMeta {
            display_model: Some("GPT-5.3-Codex"),
            default_effort: Some("xhigh"),
            turn_scoped_native: true,
            ..DriverMeta::NONE
        }
    }
}

pub(crate) fn build_argv(input: &LaunchInput) -> Result<(Vec<String>, Vec<String>)> {
    let model = plan::resolve_model("codex", "GPT-5.3-Codex", input.model_name.as_deref())?;
    let effort = input
        .reasoning_effort
        .as_deref()
        .map(plan::normalize_effort)
        .transpose()?;
    let mut argv = args(model.as_deref(), effort.as_deref(), input.permission)?;
    let resume = apply_resume(&mut argv, input.session_id.as_deref());
    Ok((argv, resume))
}

/// Codex CLI `exec --json` 锁定旗标；`-c sandbox_mode` 在 exec 与 exec resume 均可用。
pub(crate) fn args(
    model: Option<&str>,
    effort: Option<&str>,
    permission: PermissionMode,
) -> Result<Vec<String>> {
    let mut argv = vec!["exec".to_owned(), "--json".to_owned()];
    if let Some(model) = model {
        argv.push("--model".to_owned());
        argv.push(plan::validate_slug(model)?);
    }
    if let Some(effort) = effort {
        argv.push("-c".to_owned());
        argv.push(format!(
            "model_reasoning_effort={}",
            plan::normalize_effort(effort)?
        ));
    }
    match permission {
        PermissionMode::Ask => argv.extend(["-c".to_owned(), "sandbox_mode=read-only".to_owned()]),
        PermissionMode::Auto => {
            argv.extend(["-c".to_owned(), "sandbox_mode=workspace-write".to_owned()])
        }
        PermissionMode::FullAccess => {
            argv.push("--dangerously-bypass-approvals-and-sandbox".to_owned());
        }
        PermissionMode::AcceptEdits => {
            // 能力门禁拒绝该组合；保留不升级权限的回退值。
            argv.extend(["-c".to_owned(), "sandbox_mode=read-only".to_owned()]);
        }
    }
    Ok(argv)
}

pub(crate) fn apply_resume(argv: &mut Vec<String>, session_id: Option<&str>) -> Vec<String> {
    let Some(session) = plan::safe_session_id(session_id) else {
        return Vec::new();
    };
    let resume = vec!["resume".to_owned(), session.to_owned()];
    if argv.first().map(String::as_str) == Some("exec") {
        argv.splice(1..1, resume.clone());
    } else {
        argv.extend(resume.clone());
    }
    resume
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{IsolationMode, ProcessKind};
    use std::path::PathBuf;

    fn input(model: Option<&str>, effort: Option<&str>, permission: PermissionMode) -> LaunchInput {
        LaunchInput {
            preset_id: "codex".into(),
            repo_root: PathBuf::from("."),
            model_name: model.map(str::to_owned),
            reasoning_effort: effort.map(str::to_owned),
            custom_cmd: None,
            permission,
            role: ProcessKind::Root,
            isolation: IsolationMode::Worktree,
            session_id: None,
            extra_env: Vec::new(),
        }
    }

    #[test]
    fn codex_argv_matches_exec_json_and_sandbox_mapping() {
        let (argv, _) = build_argv(&input(None, Some("xhigh"), PermissionMode::Auto))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            argv,
            vec![
                "exec",
                "--json",
                "--model",
                "gpt-5.3-codex",
                "-c",
                "model_reasoning_effort=xhigh",
                "-c",
                "sandbox_mode=workspace-write",
            ]
        );
        let (ask, _) =
            build_argv(&input(None, None, PermissionMode::Ask)).unwrap_or_else(|e| panic!("{e}"));
        assert!(
            ask.windows(2)
                .any(|window| window == ["-c", "sandbox_mode=read-only"])
        );
        let (full, _) = build_argv(&input(None, None, PermissionMode::FullAccess))
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(
            full.iter()
                .any(|arg| arg == "--dangerously-bypass-approvals-and-sandbox")
        );
        for permission in [
            PermissionMode::Ask,
            PermissionMode::AcceptEdits,
            PermissionMode::Auto,
            PermissionMode::FullAccess,
        ] {
            let (args, _) =
                build_argv(&input(None, None, permission)).unwrap_or_else(|e| panic!("{e}"));
            assert!(
                !args.iter().any(|arg| arg == "-s" || arg == "--sandbox"),
                "{args:?}"
            );
        }
    }

    #[test]
    fn codex_resume_splices_after_exec_and_validates_session() {
        let mut argv =
            args(None, Some("high"), PermissionMode::Auto).unwrap_or_else(|e| panic!("{e}"));
        let resume = apply_resume(&mut argv, Some("sess-123"));
        assert_eq!(resume, vec!["resume", "sess-123"]);
        assert_eq!(&argv[..4], ["exec", "resume", "sess-123", "--json"]);
        assert!(apply_resume(&mut argv, Some("-bad")).is_empty());

        let mut req = input(None, None, PermissionMode::Auto);
        req.session_id = Some("sess-9".into());
        let (argv, resume) = build_argv(&req).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(resume, vec!["resume", "sess-9"]);
        assert_eq!(argv.get(1).map(String::as_str), Some("resume"));
    }

    #[test]
    fn codex_rejects_reserved_extra_env() {
        let mut req = input(None, None, PermissionMode::Auto);
        req.extra_env = vec![("LOCKBAY_PROCESS_ID".into(), "proc-x".into())];
        let error = CodexDriver
            .plan(&req)
            .err()
            .unwrap_or_else(|| panic!("reserved env must be rejected"));
        assert!(error.to_string().contains("reserved"), "{error}");
    }
}
