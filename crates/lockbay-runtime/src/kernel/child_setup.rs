use super::{
    drivers,
    model::{resolve_model_name, resolve_reasoning_effort},
    provider,
    service::KernelInner,
    token::ProcessClaims,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    skills::{SkillRegistry, write_index_file},
    worktrees::Worktree,
};
use lockbay_core::{ProcessId, ProcessKind};
use lockbay_store::ProcessRecord;
use std::path::{Path, PathBuf};

pub(super) struct ResolvedChildSpec {
    pub preset_id: String,
    pub model_name: Option<String>,
    pub reasoning_effort: Option<String>,
}

pub(super) struct ChildLaunchRequest<'a> {
    pub preset_override: Option<String>,
    pub model_name: Option<String>,
    pub reasoning_effort: Option<String>,
    pub custom_cmd: Option<&'a str>,
}

pub(super) fn resolve_child_spec(
    _repo_root: &Path,
    parent: &ProcessRecord,
    req: ChildLaunchRequest<'_>,
) -> Result<ResolvedChildSpec> {
    let inherited = req
        .preset_override
        .as_deref()
        .is_none_or(|preset| preset == parent.preset_id);
    let preset_id = req
        .preset_override
        .unwrap_or_else(|| parent.preset_id.clone());
    drivers::driver_for(&preset_id)?;
    // 跨供应商派生重置隐式继承，避免把父供应商模型/推理档位传给子供应商。
    let (parent_model, parent_effort) = if inherited {
        (
            parent.model_name.as_deref(),
            parent.reasoning_effort.as_deref(),
        )
    } else {
        (None, None)
    };
    let model_name = resolve_model_name(
        &preset_id,
        req.model_name.as_deref().or(parent_model),
        req.custom_cmd,
    )?;
    let reasoning_effort = resolve_reasoning_effort(
        &preset_id,
        req.reasoning_effort.as_deref().or(parent_effort),
    )?;
    Ok(ResolvedChildSpec {
        preset_id,
        model_name,
        reasoning_effort,
    })
}

pub(super) fn prepare_child_cwd(
    kind: ProcessKind,
    repo_root: &Path,
    proc_id: &ProcessId,
) -> Result<(PathBuf, Option<String>, Option<Worktree>)> {
    if kind == ProcessKind::Worker {
        if !repo_root.join(".git").exists() {
            return Err(E::Invalid(
                "worker worktree isolation requires a Git repository".into(),
            ));
        }
        let wt = Worktree::locate(repo_root, proc_id.as_safe_id())?;
        wt.create(None)?;
        let path = wt.planned_path().to_path_buf();
        return Ok((path.clone(), Some(path.display().to_string()), Some(wt)));
    }
    Ok((repo_root.to_path_buf(), None, None))
}

pub(super) fn ensure_skills_index(inner: &KernelInner, repo_root: &Path, goal_id: &str) -> PathBuf {
    let skills_index = repo_root
        .join(".lockbay/runtime")
        .join(goal_id)
        .join("skills-index.json");
    if !skills_index.is_file()
        && let Ok(reg) = SkillRegistry::load(&inner.data_dir, Some(repo_root))
    {
        let mut index = reg.index();
        if !provider::is_same_package_cli_available() {
            index.skills.retain(|s| s.id != "lockbay.kernel");
        }
        let _ = write_index_file(&index, &skills_index);
    }
    skills_index
}

pub(super) fn build_child_env(
    inner: &KernelInner,
    claims: &ProcessClaims,
    proc_id: &ProcessId,
    meta: (ProcessKind, &ResolvedChildSpec, &Path),
) -> Vec<(String, String)> {
    let (kind, spec, skills_index) = meta;
    let mut env = vec![
        (
            "LOCKBAY_API_URL".to_owned(),
            format!("http://127.0.0.1:{}", inner.api_port),
        ),
        ("LOCKBAY_CLIENT_HEADER".to_owned(), "agent-kernel".into()),
        (
            "LOCKBAY_WORKSPACE_ID".to_owned(),
            claims.workspace_id.clone(),
        ),
        ("LOCKBAY_GOAL_ID".to_owned(), claims.goal_id.to_string()),
        ("LOCKBAY_PROCESS_ID".to_owned(), proc_id.to_string()),
        (
            "LOCKBAY_PARENT_PROCESS_ID".to_owned(),
            claims.process_id.to_string(),
        ),
        ("LOCKBAY_PROCESS_KIND".to_owned(), kind.as_str().into()),
        (
            "LOCKBAY_SKILLS_INDEX".to_owned(),
            skills_index.display().to_string(),
        ),
    ];
    if let Some(m) = &spec.model_name {
        env.push(("LOCKBAY_MODEL_NAME".to_owned(), m.clone()));
    }
    if let Some(e) = &spec.reasoning_effort {
        env.push(("LOCKBAY_REASONING_EFFORT".to_owned(), e.clone()));
    }
    if !provider::is_same_package_cli_available() {
        env.push(("LOCKBAY_KERNEL_CLI".to_owned(), "disabled".into()));
    }
    env
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{CapMask, ContextMode, IsolationMode, ProcessState};

    fn parent_record() -> ProcessRecord {
        ProcessRecord {
            process_id: "proc-parent1".parse().unwrap_or_else(|_| unreachable!()),
            goal_id: "goal-test1".parse().unwrap_or_else(|_| unreachable!()),
            parent_id: None,
            kind: ProcessKind::Root,
            state: ProcessState::Running,
            isolation_mode: IsolationMode::Worktree,
            context_mode: ContextMode::Persistent,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            depth: 0,
            generation: 1,
            preset_id: "claude".into(),
            model_name: Some("Claude Opus 4.6".into()),
            reasoning_effort: Some("high".into()),
            worktree_path: None,
            snapshot_commit: None,
            exit_summary: None,
            created_at: "2025-01-01".into(),
            updated_at: "2025-01-01".into(),
        }
    }

    #[test]
    fn cross_provider_child_resets_inherited_model_and_effort() {
        let parent = parent_record();
        let custom = Some("git --version");
        let spec = resolve_child_spec(
            Path::new("."),
            &parent,
            ChildLaunchRequest {
                preset_override: Some("codex".into()),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: custom,
            },
        );
        let Some(spec) = spec.ok() else {
            panic!("cross-provider resolve failed");
        };
        assert_eq!(spec.preset_id, "codex");
        assert_eq!(spec.model_name.as_deref(), Some("GPT-5.3-Codex"));
        assert_eq!(spec.reasoning_effort.as_deref(), Some("xhigh"));

        let same = resolve_child_spec(
            Path::new("."),
            &parent,
            ChildLaunchRequest {
                preset_override: Some("claude".into()),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: custom,
            },
        );
        let Some(same) = same.ok() else {
            panic!("same-provider resolve failed");
        };
        assert_eq!(same.model_name.as_deref(), Some("Claude Opus 4.6"));
        assert_eq!(same.reasoning_effort.as_deref(), Some("high"));
    }
}
