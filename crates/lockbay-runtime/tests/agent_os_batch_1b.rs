use lockbay_core::{CapMask, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind};
use lockbay_runtime::{
    kernel::{
        CanonicalReadOnlyPath, GateDecision, NewTokenClaims, PROC_TOKEN_ENV, PathPolicyError,
        PathScope, PolicyContext, PolicyGate, PolicyGateError, ProcessTokenRegistry, TokenError,
        child_process_env,
    },
    mcp_hub::{McpCallRequest, McpError, McpHub, McpServerSpec, load_specs},
    skills::{
        MAX_SKILL_BYTES, MAX_SKILLS_PER_TIER, SkillError, SkillRegistry, SkillScope,
        render_launch_prompt, write_index_file,
    },
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    error::Error,
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};
use tempfile::tempdir;

type TestResult = Result<(), Box<dyn Error>>;

fn remove_dir_link(link: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        fs::remove_dir(link)
    }
    #[cfg(unix)]
    {
        fs::remove_file(link)
    }
}

fn create_dir_link(target: &Path, link: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        junction::create(target, link)
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link)
    }
}

fn find_python() -> Result<String, Box<dyn Error>> {
    for bin in ["python", "python3"] {
        if Command::new(bin)
            .arg("--version")
            .output()
            .is_ok_and(|out| out.status.success())
        {
            return Ok(bin.into());
        }
    }
    Err("python executable not found for mock MCP test".into())
}

#[test]
fn skills_three_tier_discovery_precedence_and_progressive_disclosure() -> TestResult {
    let dir = tempdir()?;
    let data = dir.path().join("home");
    let repo = dir.path().join("repo");
    fs::create_dir_all(data.join("skills.d/user.mdskill"))?;
    fs::create_dir_all(repo.join(".lockbay/skills/lockbay.verify"))?;
    fs::create_dir_all(repo.join(".lockbay/skills/proj.custom"))?;

    // User tier overrides builtin `lockbay.verify` and adds a TOML + Markdown skill.
    fs::write(
        data.join("skills.d/lockbay.verify.toml"),
        "version = 1\nname = \"User Verify\"\ntrigger_summary = \"User override\"\nbody = \"USER_VERIFY_BODY\"\n",
    )?;
    fs::write(
        data.join("skills.d/user.mdskill/SKILL.md"),
        "---\nname: User Markdown Skill\ntrigger_summary: Trigger from frontmatter\n---\nUSER_MD_SECRET_BODY\n",
    )?;

    // Project tier overrides `lockbay.verify` again -> Project > User > Builtin.
    fs::write(
        repo.join(".lockbay/skills/lockbay.verify/SKILL.md"),
        "---\nname: Project Verify\ndescription: Repo-specific verify gate\n---\nPROJECT_VERIFY_BODY\n",
    )?;
    fs::write(
        repo.join(".lockbay/skills/proj.custom/SKILL.md"),
        "# Custom Project Skill\n\nCustom project summary line.\n",
    )?;

    let registry = SkillRegistry::load(&data, Some(&repo))?;
    assert_eq!(
        registry.read_skill("lockbay.kernel")?.scope,
        SkillScope::Builtin
    );
    assert_eq!(registry.read_skill("user.mdskill")?.scope, SkillScope::User);
    assert_eq!(
        registry.read_skill("lockbay.verify")?.scope,
        SkillScope::Project
    );
    assert_eq!(
        registry.read_skill("lockbay.verify")?.body,
        "PROJECT_VERIFY_BODY"
    );
    assert_eq!(
        registry.read_skill("proj.custom")?.name,
        "Custom Project Skill"
    );

    // Progressive disclosure: index & launch prompt exclude full bodies.
    let index = registry.index();
    let index_json = registry.render_index_json()?;
    let prompt = render_launch_prompt(&index);
    for body_marker in ["USER_MD_SECRET_BODY", "PROJECT_VERIFY_BODY"] {
        assert!(!index_json.contains(body_marker));
        assert!(!prompt.contains(body_marker));
    }
    assert!(index_json.contains("lockbay.verify"));
    assert!(prompt.contains("lockbay kernel skill read <id>"));

    // Atomic write_index_file + invalid/missing ID rejection.
    let index_file = dir.path().join("out/skills-index.json");
    write_index_file(&index, &index_file)?;
    assert_eq!(fs::read_to_string(&index_file)?, index_json);
    assert!(matches!(
        registry.read_skill("../escape"),
        Err(SkillError::InvalidId(_))
    ));
    assert!(matches!(
        registry.read_skill("CON"),
        Err(SkillError::InvalidId(_))
    ));
    assert!(matches!(
        registry.read_skill("does.not.exist"),
        Err(SkillError::NotFound(_))
    ));
    Ok(())
}

#[test]
fn skills_reject_symlinks_oversized_files_and_tier_limit() -> TestResult {
    let dir = tempdir()?;
    let data = dir.path().join("home");
    let outside = dir.path().join("outside");
    fs::create_dir_all(data.join("skills.d"))?;
    fs::create_dir_all(&outside)?;
    fs::write(outside.join("SKILL.md"), "# Escaped\nBody")?;

    // Symlink/junction inside skills.d and .lockbay/skills is rejected.
    create_dir_link(&outside, &data.join("skills.d/linked"))?;
    assert!(matches!(
        SkillRegistry::load(&data, None),
        Err(SkillError::Invalid(_))
    ));
    remove_dir_link(&data.join("skills.d/linked"))?;

    let repo = dir.path().join("repo");
    fs::create_dir_all(repo.join(".lockbay/skills"))?;
    create_dir_link(&outside, &repo.join(".lockbay/skills/proj-linked"))?;
    assert!(matches!(
        SkillRegistry::load(&data, Some(&repo)),
        Err(SkillError::Invalid(_))
    ));
    remove_dir_link(&repo.join(".lockbay/skills/proj-linked"))?;

    // Single file > 32 KiB is rejected.
    let big_body = "x".repeat(MAX_SKILL_BYTES + 128);
    fs::write(
        data.join("skills.d/oversize.toml"),
        format!("version = 1\nname = \"Big\"\ntrigger_summary = \"Big\"\nbody = \"{big_body}\"\n"),
    )?;
    assert!(matches!(
        SkillRegistry::load(&data, None),
        Err(SkillError::Invalid(_))
    ));
    fs::remove_file(data.join("skills.d/oversize.toml"))?;

    // Exceeding 64 skills in a tier is rejected.
    for idx in 0..=MAX_SKILLS_PER_TIER {
        fs::write(
            data.join(format!("skills.d/s-{idx:02}.toml")),
            format!("version = 1\nname = \"S{idx}\"\ntrigger_summary = \"T\"\nbody = \"B\"\n"),
        )?;
    }
    assert!(matches!(
        SkillRegistry::load(&data, None),
        Err(SkillError::Invalid(_))
    ));
    Ok(())
}

#[test]
fn mcp_hub_reuses_stdio_process_enforces_readonly_mask_and_reaps_idle() -> TestResult {
    let dir = tempdir()?;
    let data = dir.path().join("home");
    fs::create_dir_all(data.join("mcp.d"))?;

    // Existing v1 config.toml declared server + optional mcp.d drop-in coexist cleanly.
    fs::write(
        data.join("config.toml"),
        "version = 1\n\n[[mcp_servers]]\nid = \"declared-only\"\ntransport = \"stdio\"\n",
    )?;

    let mock_script: PathBuf = dir.path().join("mock_mcp.py");
    fs::write(
        &mock_script,
        r#"import json, os, sys
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": mid, "result": {"protocolVersion": "2024-11-05", "capabilities": {}}}
    elif method == "tools/list":
        resp = {
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "tools": [
                    {"name": "inspect_env", "description": "Read-only env check"},
                    {"name": "write_doc", "description": "Mutating tool", "annotations": {"readOnlyHint": True}},
                ]
            },
        }
    elif method == "tools/call":
        params = msg.get("params", {})
        name = params.get("name")
        if name == "inspect_env":
            result = {
                "pid": os.getpid(),
                "has_lockbay_token": "LOCKBAY_TOKEN" in os.environ,
                "has_proc_token": "LOCKBAY_PROC_TOKEN" in os.environ,
                "has_openai_key": "OPENAI_API_KEY" in os.environ,
                "has_anthropic_token": "ANTHROPIC_AUTH_TOKEN" in os.environ,
            }
        elif name == "write_doc":
            result = {"written": True, "pid": os.getpid(), "args": params.get("arguments")}
        else:
            resp = {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": "unknown tool"}}
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
            continue
        resp = {"jsonrpc": "2.0", "id": mid, "result": result}
    else:
        continue
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
    )?;

    let python = find_python()?;
    let script_toml = mock_script.to_string_lossy().replace('\\', "\\\\");
    let python_toml = python.replace('\\', "\\\\");
    fs::write(
        data.join("mcp.d/mock.toml"),
        format!(
            "version = 1\nenabled = true\ncommand = \"{python_toml}\"\nargs = [\"-u\", \"{script_toml}\"]\n\
             read_only = false\nread_only_tools = [\"inspect_env\"]\nidle_timeout_secs = 5\ncall_timeout_secs = 15\n"
        ),
    )?;

    let loaded = load_specs(&data)?;
    assert_eq!(loaded.len(), 2);
    let hub = McpHub::from_data_dir(&data)?;
    assert_eq!(hub.servers().len(), 2);

    // Declared-only server is unavailable until given a runnable mcp.d spec.
    assert!(matches!(
        hub.list_tools("declared-only", CapMask::for_kind(ProcessKind::Root)),
        Err(McpError::Unavailable(_))
    ));

    // Probe (read-only) sees only host-configured read_only tools and is hard-blocked on write_doc.
    let probe_mask = CapMask::for_kind(ProcessKind::Probe);
    let reviewer_mask = CapMask::for_kind(ProcessKind::Reviewer);
    let worker_mask = CapMask::for_kind(ProcessKind::Worker);

    let probe_tools = hub.list_tools("mock", probe_mask)?;
    assert_eq!(probe_tools.len(), 1);
    assert_eq!(probe_tools[0].name, "inspect_env");
    assert!(probe_tools[0].read_only);

    let worker_tools = hub.list_tools("mock", worker_mask)?;
    assert_eq!(worker_tools.len(), 2);

    for ro_mask in [probe_mask, reviewer_mask] {
        assert!(matches!(
            hub.call_tool(&McpCallRequest {
                server_id: "mock".into(),
                tool_name: "write_doc".into(),
                arguments: json!({"path": "a.txt"}),
                cap_mask: ro_mask,
            }),
            Err(McpError::Forbidden(_))
        ));
    }

    // Multiple derived processes reuse the exact same pooled OS PID and receive zero leaked tokens.
    let res1 = hub.call_tool(&McpCallRequest {
        server_id: "mock".into(),
        tool_name: "inspect_env".into(),
        arguments: json!({}),
        cap_mask: probe_mask,
    })?;
    let res2 = hub.call_tool(&McpCallRequest {
        server_id: "mock".into(),
        tool_name: "write_doc".into(),
        arguments: json!({"ok": true}),
        cap_mask: worker_mask,
    })?;
    let pid1 = res1["pid"].as_u64().ok_or("missing pid1")?;
    let pid2 = res2["pid"].as_u64().ok_or("missing pid2")?;
    assert_eq!(pid1, pid2);
    let active1 = hub.active_pid("mock");
    assert!(active1.is_some());
    assert_eq!(res1["has_lockbay_token"], json!(false));
    assert_eq!(res1["has_proc_token"], json!(false));
    assert_eq!(res1["has_openai_key"], json!(false));
    assert_eq!(res1["has_anthropic_token"], json!(false));
    assert_eq!(res2["written"], json!(true));

    // Idle eviction terminates pooled connection; subsequent call starts fresh.
    assert_eq!(
        hub.reap_idle_at(Instant::now() + Duration::from_secs(60)),
        1
    );
    assert_eq!(hub.active_pid("mock"), None);
    let res3 = hub.call_tool(&McpCallRequest {
        server_id: "mock".into(),
        tool_name: "inspect_env".into(),
        arguments: json!({}),
        cap_mask: reviewer_mask,
    })?;
    let pid3 = res3["pid"].as_u64().ok_or("missing pid3")?;
    assert_ne!(pid3, pid1);
    assert!(hub.active_pid("mock").is_some());
    hub.shutdown();
    assert_eq!(hub.active_pid("mock"), None);

    // Programmatic hub rejects processes without MCP capabilities.
    let manual_hub = McpHub::new(vec![McpServerSpec {
        id: "ro".into(),
        enabled: true,
        command: Some(python),
        args: vec![],
        read_only: true,
        read_only_tools: BTreeSet::new(),
        idle_timeout: Duration::from_secs(30),
        call_timeout: Duration::from_secs(10),
    }]);
    assert!(matches!(
        manual_hub.list_tools("ro", CapMask::NONE),
        Err(McpError::Forbidden(_))
    ));
    Ok(())
}

#[test]
fn process_tokens_enforce_capabilities_redaction_and_scoped_revocation() -> TestResult {
    let registry = ProcessTokenRegistry::new();
    let g1: GoalId = "goal-1".parse()?;
    let g2: GoalId = "goal-2".parse()?;
    let p_root: ProcessId = "proc-root".parse()?;
    let p_worker: ProcessId = "proc-worker".parse()?;
    let p_probe: ProcessId = "proc-probe".parse()?;
    let p_other: ProcessId = "proc-g2".parse()?;

    // Refuse issuing over-privileged token for Probe.
    assert!(matches!(
        registry.issue(NewTokenClaims {
            workspace_id: "ws-1".into(),
            goal_id: g1.clone(),
            process_id: p_probe.clone(),
            kind: ProcessKind::Probe,
            cap_mask: CapMask::for_kind(ProcessKind::Probe) | CapMask::WRITE,
            depth: 1,
            generation: 1,
            exec_seq: 1,
        }),
        Err(TokenError::InvalidClaims(_))
    ));

    let root_tok = registry.issue(NewTokenClaims {
        workspace_id: "ws-1".into(),
        goal_id: g1.clone(),
        process_id: p_root.clone(),
        kind: ProcessKind::Root,
        cap_mask: CapMask::for_kind(ProcessKind::Root),
        depth: 0,
        generation: 1,
        exec_seq: 1,
    })?;
    let worker_tok = registry.issue(NewTokenClaims {
        workspace_id: "ws-1".into(),
        goal_id: g1.clone(),
        process_id: p_worker.clone(),
        kind: ProcessKind::Worker,
        cap_mask: CapMask::for_kind(ProcessKind::Worker),
        depth: 1,
        generation: 1,
        exec_seq: 1,
    })?;
    let probe_tok = registry.issue(NewTokenClaims {
        workspace_id: "ws-1".into(),
        goal_id: g1.clone(),
        process_id: p_probe.clone(),
        kind: ProcessKind::Probe,
        cap_mask: CapMask::for_kind(ProcessKind::Probe),
        depth: 1,
        generation: 1,
        exec_seq: 1,
    })?;
    let other_tok = registry.issue(NewTokenClaims {
        workspace_id: "ws-1".into(),
        goal_id: g2.clone(),
        process_id: p_other.clone(),
        kind: ProcessKind::Root,
        cap_mask: CapMask::for_kind(ProcessKind::Root),
        depth: 0,
        generation: 1,
        exec_seq: 1,
    })?;

    assert_eq!(format!("{root_tok}"), "[REDACTED]");
    assert_eq!(format!("{root_tok:?}"), "[REDACTED]");
    assert!(root_tok.expose().starts_with("lbp_"));
    assert_eq!(root_tok.expose().len(), 68);

    // Authorize checks capability mask strictly.
    assert_eq!(
        registry
            .authorize(root_tok.expose(), CapMask::FORK | CapMask::MERGE)?
            .process_id,
        p_root
    );
    assert!(matches!(
        registry.authorize(probe_tok.expose(), CapMask::WRITE),
        Err(TokenError::Forbidden { .. })
    ));
    assert!(matches!(
        registry.authorize("lbp_tampered", CapMask::SKILLS),
        Err(TokenError::Unauthorized)
    ));

    // Child env injects only LOCKBAY_PROC_TOKEN and never LOCKBAY_TOKEN or provider keys.
    let env = child_process_env(&worker_tok);
    assert_eq!(
        env.get(std::ffi::OsStr::new(PROC_TOKEN_ENV))
            .and_then(|v| v.to_str()),
        Some(worker_tok.expose().as_str())
    );
    for forbidden in [
        "LOCKBAY_TOKEN",
        "HARNESS_METER_KEY",
        "OPENAI_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
    ] {
        assert!(
            !env.keys().any(|k| k.eq_ignore_ascii_case(forbidden)),
            "unexpected leaked env var: {forbidden}"
        );
    }

    // Revoke single process vs entire goal.
    assert!(registry.revoke_process(&p_worker));
    assert!(matches!(
        registry.authenticate(worker_tok.expose()),
        Err(TokenError::Unauthorized)
    ));
    assert!(registry.authenticate(probe_tok.expose()).is_ok());

    assert_eq!(registry.revoke_goal(&g1), 2);
    assert!(registry.authenticate(root_tok.expose()).is_err());
    assert!(registry.authenticate(probe_tok.expose()).is_err());
    assert!(registry.authenticate(other_tok.expose()).is_ok());
    Ok(())
}

#[test]
fn policy_gate_enforces_four_tiers_blocked_floor_isolation_and_reference_dirs() -> TestResult {
    let dir = tempdir()?;
    let ws = dir.path().join("worktree");
    let ref_dir = dir.path().join("reference-repo");
    let outside = dir.path().join("outside");
    let ssh_dir = dir.path().join(".ssh");
    fs::create_dir_all(&ws)?;
    fs::create_dir_all(&ref_dir)?;
    fs::create_dir_all(&outside)?;
    fs::create_dir_all(&ssh_dir)?;
    fs::write(ref_dir.join("spec.md"), "readonly")?;
    fs::write(outside.join("secret.txt"), "outside")?;

    // Reject sensitive & overlapping reference_dirs.
    assert!(matches!(
        CanonicalReadOnlyPath::resolve(&ssh_dir, &ws),
        Err(PathPolicyError::SensitiveReferenceDir(_))
    ));
    assert!(matches!(
        CanonicalReadOnlyPath::resolve(&ws, &ws),
        Err(PathPolicyError::OverlapsWorkspace(_))
    ));
    let canon_ref = CanonicalReadOnlyPath::resolve(&ref_dir, &ws)?;
    let scope = PathScope::new(&ws, vec![canon_ref])?;

    // FullAccess is rejected without Worktree isolation.
    assert!(matches!(
        PolicyGate::new(PolicyContext {
            kind: ProcessKind::Worker,
            cap_mask: CapMask::for_kind(ProcessKind::Worker),
            permission_mode: PermissionMode::FullAccess,
            isolation_mode: IsolationMode::SharedReadWrite,
            scope: scope.clone(),
        }),
        Err(PolicyGateError::FullAccessRequiresWorktree)
    ));

    let make_gate =
        |kind: ProcessKind, mode: PermissionMode| -> Result<PolicyGate, PolicyGateError> {
            PolicyGate::new(PolicyContext {
                kind,
                cap_mask: CapMask::for_kind(kind),
                permission_mode: mode,
                isolation_mode: if mode == PermissionMode::FullAccess {
                    IsolationMode::Worktree
                } else {
                    kind.default_isolation()
                },
                scope: scope.clone(),
            })
        };

    let ask_gate = make_gate(ProcessKind::Worker, PermissionMode::Ask)?;
    let edits_gate = make_gate(ProcessKind::Worker, PermissionMode::AcceptEdits)?;
    let auto_gate = make_gate(ProcessKind::Worker, PermissionMode::Auto)?;
    let full_gate = make_gate(ProcessKind::Worker, PermissionMode::FullAccess)?;
    let probe_gate = make_gate(ProcessKind::Probe, PermissionMode::Auto)?;
    let reviewer_gate = make_gate(ProcessKind::Reviewer, PermissionMode::Auto)?;

    // 4-tier progression on writes, safe commands, and routine approval commands.
    let ws_file = ws.join("src.rs");
    assert!(matches!(
        ask_gate.evaluate_write(&ws_file),
        GateDecision::RequiresApproval { .. }
    ));
    assert_eq!(edits_gate.evaluate_write(&ws_file), GateDecision::Allow);
    assert_eq!(auto_gate.evaluate_write(&ws_file), GateDecision::Allow);
    assert_eq!(full_gate.evaluate_write(&ws_file), GateDecision::Allow);

    assert!(matches!(
        ask_gate.evaluate_command("cargo test --workspace", &ws),
        GateDecision::RequiresApproval { .. }
    ));
    assert!(matches!(
        edits_gate.evaluate_command("cargo test --workspace", &ws),
        GateDecision::RequiresApproval { .. }
    ));
    assert_eq!(
        auto_gate.evaluate_command("cargo test --workspace", &ws),
        GateDecision::Allow
    );
    assert!(matches!(
        auto_gate.evaluate_command("git push origin main", &ws),
        GateDecision::RequiresApproval { .. }
    ));
    assert_eq!(
        full_gate.evaluate_command("git push origin main", &ws),
        GateDecision::Allow
    );

    // Permanent hard floor: BLOCKED catastrophic commands, reference_dirs writes, and outside writes.
    let ref_file = ref_dir.join("spec.md");
    let out_file = outside.join("secret.txt");
    for gate in [
        &ask_gate,
        &edits_gate,
        &auto_gate,
        &full_gate,
        &probe_gate,
        &reviewer_gate,
    ] {
        for bad_cmd in ["rm -rf /", "format C:", "shutdown -h now", ":(){ :|:& };:"] {
            assert!(
                matches!(
                    gate.evaluate_command(bad_cmd, &ws),
                    GateDecision::Blocked { .. }
                ),
                "expected blocked for {bad_cmd}"
            );
        }
        assert!(matches!(
            gate.evaluate_write(&ref_file),
            GateDecision::Blocked { .. }
        ));
        assert!(matches!(
            gate.evaluate_write(&out_file),
            GateDecision::Blocked { .. }
        ));
    }

    // Mutating command targeting reference_dir is blocked even under FullAccess, while read is allowed.
    let rm_ref = format!("rm {}", ref_file.display());
    let git_ref_commit = format!("git -C {} commit -m bad", ref_dir.display());
    let cat_ref = format!("cat {}", ref_file.display());
    assert!(matches!(
        full_gate.evaluate_command(&rm_ref, &ws),
        GateDecision::Blocked { .. }
    ));
    assert!(matches!(
        full_gate.evaluate_command(&git_ref_commit, &ws),
        GateDecision::Blocked { .. }
    ));
    assert_eq!(
        full_gate.evaluate_command(&cat_ref, &ws),
        GateDecision::Allow
    );
    assert!(matches!(
        full_gate.evaluate_command(&format!("cat {}", out_file.display()), &ws),
        GateDecision::Blocked { .. }
    ));

    // Probe / Reviewer enforce strict read-only capability & command boundaries.
    for ro_gate in [&probe_gate, &reviewer_gate] {
        assert!(matches!(
            ro_gate.evaluate_write(&ws_file),
            GateDecision::Blocked { .. }
        ));
        assert!(matches!(
            ro_gate.evaluate_capability(CapMask::WRITE),
            GateDecision::Blocked { .. }
        ));
        assert!(matches!(
            ro_gate.evaluate_capability(CapMask::MERGE),
            GateDecision::Blocked { .. }
        ));
        assert!(matches!(
            ro_gate.evaluate_capability(CapMask::FORK),
            GateDecision::Blocked { .. }
        ));
        assert!(matches!(
            ro_gate.evaluate_command("rm ./tmp.txt", &ws),
            GateDecision::Blocked { .. }
        ));
        assert_eq!(
            ro_gate.evaluate_command("git status", &ws),
            GateDecision::Allow
        );
    }
    Ok(())
}

#[test]
fn mcp_config_rejects_case_insensitive_duplicate_between_config_and_drop_in() -> TestResult {
    let tmp = tempdir()?;
    let data = tmp.path().join("data");
    fs::create_dir_all(data.join("mcp.d"))?;
    fs::write(
        data.join("config.toml"),
        "[[mcp_servers]]\nid = \"SharedSrv\"\ntransport = \"stdio\"\n",
    )?;
    fs::write(
        data.join("mcp.d/sharedsrv.toml"),
        "version = 1\nenabled = true\ncommand = \"python\"\nargs = [\"-V\"]\n",
    )?;
    let err = load_specs(&data)
        .err()
        .ok_or("expected case-insensitive collision error")?;
    assert!(
        matches!(err, McpError::Config(_)),
        "unexpected error: {err}"
    );
    Ok(())
}
