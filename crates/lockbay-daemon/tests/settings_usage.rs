mod common;
use common::{Daemon, HttpRes, TestResult, init_repo};
use serde_json::{Value, json};
use std::{error::Error, fs, path::Path, process::Command};
const DEFAULTS: &str = "/api/settings/defaults";
const DIAG: &str = "/api/diagnostics";
const SIM: &str = "/api/policy/simulate";
fn check(res: HttpRes, code: u16) -> Result<Value, Box<dyn Error>> {
    assert_eq!(res.status, code, "{}", res.text);
    assert_eq!(res.headers["cache-control"], "no-store");
    res.json()
}
async fn get(d: &Daemon, path: &str) -> Result<Value, Box<dyn Error>> {
    check(d.req("GET", path, None, &[]).await?, 200)
}
async fn patch(d: &Daemon, body: Value, code: u16) -> Result<Value, Box<dyn Error>> {
    check(d.req("PATCH", DEFAULTS, Some(body), &[]).await?, code)
}
fn seed(path: &Path, script: &str) -> TestResult {
    let result=Command::new("python").args(["-B","-c","import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.executescript(sys.argv[2]); c.commit()"]).arg(path).arg(script).output()?;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    Ok(())
}
fn file_user_version(path: &Path) -> Result<u32, Box<dyn Error>> {
    let bytes = fs::read(path)?;
    assert!(bytes.len() >= 100, "short sqlite file");
    Ok(u32::from_be_bytes([
        bytes[60], bytes[61], bytes[62], bytes[63],
    ]))
}
const LEGACY_TASKS_V0: &str = "CREATE TABLE tasks(task_id TEXT PRIMARY KEY,title TEXT NOT NULL,\
prompt TEXT NOT NULL,verify_cmd TEXT,depends_on TEXT NOT NULL DEFAULT '[]',\
status TEXT NOT NULL DEFAULT 'PENDING',assigned_agent_id TEXT,worktree_id TEXT,\
worktree_path TEXT,base_commit TEXT,attempt_count INTEGER NOT NULL DEFAULT 0,\
summary_result TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL);\
INSERT INTO tasks(task_id,title,prompt,created_at,updated_at) \
VALUES('task-old','test','p','2025','2025');\
CREATE TABLE meter_limits(task TEXT PRIMARY KEY,tokens INTEGER CHECK(tokens>0),\
currency TEXT,minor INTEGER CHECK(minor>0),CHECK((currency IS NULL)=(minor IS NULL)));\
CREATE TABLE meter_requests(request_id TEXT PRIMARY KEY,task TEXT NOT NULL,\
attempt INTEGER NOT NULL CHECK(attempt>0),tokens INTEGER CHECK(tokens>=0),\
currency TEXT,minor INTEGER CHECK(minor>=0),CHECK((currency IS NULL)=(minor IS NULL)));\
INSERT INTO meter_requests VALUES('test','task-old',1,42,'EUR',13);";

#[tokio::test]
async fn cold_read_shows_legacy_v0_ledger_before_migration() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start_with_env(
        &repo,
        &dir.path().join("data"),
        &[("LOCKBAY_BUDGET_TICK_MS", "60000")],
    )
    .await?;
    let base = format!("/api/workspaces/{}", d.ws_id);
    let db = repo.join(".harness/blackboard.db");
    fs::create_dir_all(db.parent().ok_or("parent")?)?;
    seed(&db, LEGACY_TASKS_V0)?;
    let before = fs::read(&db)?;
    let page = get(&d, &format!("{base}/usage/summary")).await?;
    let ledger = &page["task_ledger"];
    assert_eq!(ledger["tasks_count"], 1);
    assert_eq!(ledger["totals"]["requests"], 1);
    assert_eq!(ledger["totals"]["tokens"], "42");
    assert_eq!(ledger["totals"]["costs"], json!({"EUR":"13"}));
    assert_eq!(ledger["tasks"][0]["task_id"], "task-old");
    assert_eq!(ledger["tasks"][0]["usage"]["tokens"], "42");
    assert_eq!(fs::read(&db)?, before, "legacy v0 read must not write");
    assert_eq!(file_user_version(&db)?, 0);
    d.stop().await
}

#[tokio::test]
async fn damaged_v0_objects_are_rejected_explicitly() -> TestResult {
    for (name, script) in [
        (
            "tasks_garbage",
            "CREATE TABLE tasks(garbage TEXT); INSERT INTO tasks VALUES('row');",
        ),
        ("goals_view", "CREATE VIEW goals AS SELECT 'x' AS broken;"),
    ] {
        let dir = tempfile::tempdir()?;
        let repo = dir.path().join("repo");
        init_repo(&repo)?;
        let d = Daemon::start_with_env(
            &repo,
            &dir.path().join("data"),
            &[("LOCKBAY_BUDGET_TICK_MS", "60000")],
        )
        .await?;
        let base = format!("/api/workspaces/{}", d.ws_id);
        let db = repo.join(".harness/blackboard.db");
        fs::create_dir_all(db.parent().ok_or("parent")?)?;
        seed(&db, script)?;
        let before = fs::read(&db)?;
        for suffix in [
            "goals",
            "usage/summary",
            "worktrees",
            "goals/goal-r3/processes",
        ] {
            let res = d.req("GET", &format!("{base}/{suffix}"), None, &[]).await?;
            assert!(
                res.status >= 400,
                "{name} {suffix} must fail, got {} {}",
                res.status,
                res.text
            );
        }
        assert_eq!(fs::read(&db)?, before, "{name} read must not write");
        assert_eq!(file_user_version(&db)?, 0);
        d.stop().await?;
    }
    Ok(())
}
#[tokio::test]
async fn protected_and_uncacheable_even_on_errors() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &dir.path().join("data")).await?;
    let usage = format!("/api/workspaces/{}/usage/summary", d.ws_id);
    for (method, path) in [
        ("GET", usage.as_str()),
        ("GET", DIAG),
        ("POST", SIM),
        ("PATCH", DEFAULTS),
        ("GET", DEFAULTS),
    ] {
        let body = (method != "GET").then(|| json!({}));
        for (key, val, status) in [
            ("authorization", "Bearer invalid", 401),
            ("origin", "https://untrusted.invalid", 403),
            ("x-lockbay-client", "usage-gateway", 403),
            ("content-type", "text/plain", 400),
        ] {
            check(
                d.req(method, path, body.clone(), &[(key, val)]).await?,
                status,
            )?;
        }
        check(
            d.req(method, &format!("{path}?extra=1"), body, &[]).await?,
            400,
        )?;
    }
    check(
        d.req("GET", "/api/workspaces/absent/usage/summary", None, &[])
            .await?,
        404,
    )?;
    check(
        d.req("GET", &format!("{usage}?limit=0"), None, &[]).await?,
        400,
    )?;
    d.stop().await
}
#[tokio::test]
async fn ledger_uses_each_process_and_keeps_task_costs_separate() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &dir.path().join("data")).await?;
    let url = format!("/api/workspaces/{}", d.ws_id);
    let path = format!("{url}/usage/summary");
    assert!(get(&d, &path).await?["agent_os"]["totals"]["tokens"].is_null());
    fs::create_dir_all(repo.join(".harness"))?;
    let db = repo.join(".harness/blackboard.db");
    seed(&db, "")?;
    let empty_bytes = fs::read(&db)?;
    assert_eq!(
        d.req("GET", &format!("{url}/goals"), None, &[])
            .await?
            .status,
        200
    );
    assert_eq!(
        fs::read(&db)?,
        empty_bytes,
        "empty v0 read must not create or upgrade"
    );
    // 通过公开写入口初始化 blackboard.db 夹具，只读查询不承担建库副作用。
    let kernel =
        lockbay_runtime::kernel::AgentOsKernel::new(dir.path().join("fixture-data"), 0, None);
    let init_pid: lockbay_core::ProcessId = "proc-init0001".parse()?;
    assert!(matches!(
        kernel.record_process_usage(&repo, &init_pid, "fixture-init", (None, None)),
        Err(lockbay_runtime::ArtifactError::Missing(_))
    ));
    assert_eq!(
        d.req("GET", &format!("{url}/goals"), None, &[])
            .await?
            .status,
        200
    );
    seed(
        &db,
        &format!(
            r#"
    INSERT INTO goals(goal_id,workspace_id,title,prompt,state,permission_mode,isolation_mode,generation,created_at,updated_at,usage_limits_json)
    VALUES ('goal-one','{}','title','prompt','FAILED','auto','worktree',1,'2025','2025','{{"tokens":200}}');
    INSERT INTO goal_meter_limits(goal_id,tokens) VALUES('goal-one',200);
    INSERT INTO processes(process_id,goal_id,kind,state,isolation_mode,context_mode,cap_mask,depth,generation,preset_id,model_name,created_at,updated_at) VALUES
    ('proc-a','goal-one','root','FAILED','worktree','fresh',0,0,1,'claude','Alpha','2025','2025'),
    ('proc-b','goal-one','worker','COMPLETED','worktree','fresh',0,1,1,'codex','Beta','2025','2025'),
    ('proc-c','goal-one','reviewer','COMPLETED','shared_read_only','fresh',0,1,1,'custom',NULL,'2025','2025');
    INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,minor,tokens_precision,cost_precision,settled) VALUES
    ('a','goal-one','proc-a',9007199254740993,'USD',9007199254740993,'exact','exact',1),
    ('a2','goal-one','proc-a',NULL,'USD',2,'missing','exact',1),
    ('b','goal-one','proc-b',0,'JPY',0,'exact','exact',1),
    ('c','goal-one','proc-c',NULL,NULL,NULL,'missing','missing',1);
    INSERT INTO tasks(task_id,title,prompt,created_at,updated_at) VALUES ('task-a','t','p','2025','2025');
    INSERT INTO meter_requests(request_id,task,attempt,tokens,currency,minor) VALUES ('task-request','task-a',1,42,'EUR',13);
    "#,
            d.ws_id
        ),
    )?;
    let page = get(&d, &path).await?;
    let agent = &page["agent_os"];
    let total = &agent["totals"];
    assert_eq!(
        total,
        &json!({"tokens":"9007199254740993","costs":{"USD":"9007199254740995","JPY":"0"},"requests":4,"missing_tokens":2,"missing_cost":1,"estimated_tokens_count":0,"estimated_cost_count":0,"pending":0})
    );
    assert_eq!(&agent["goals"][0]["usage"], total);
    assert_eq!(
        agent["goals"][0]["exhausted_reason"],
        "Goal usage budget exhausted"
    );
    assert!(agent["goals"][0]["process_exec_ms"].is_null());
    let groups = agent["by_provider_model"].as_array().ok_or("groups")?;
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[1]["preset_id"], "codex");
    assert_eq!(groups[1]["model_name"], "Beta");
    assert_eq!(groups[1]["usage"]["tokens"], "0");
    assert_eq!(groups[2]["preset_id"], "unknown");
    assert!(groups[2]["usage"]["tokens"].is_null());
    assert_eq!(
        groups
            .iter()
            .filter_map(|g| g["usage"]["requests"].as_u64())
            .sum::<u64>(),
        4
    );
    assert_eq!(page["task_ledger"]["totals"]["tokens"], "42");
    assert_eq!(page["task_ledger"]["totals"]["costs"], json!({"EUR":"13"}));
    assert_eq!(page["task_ledger"]["online_count"], 0);
    assert!(agent.get("online").is_none());
    let next = get(&d, &format!("{path}?limit=1&offset=1")).await?;
    assert_eq!(next["agent_os"]["goals"], json!([]));
    assert_eq!(&next["agent_os"]["totals"], total);
    d.stop().await
}
#[tokio::test]
async fn simulation_never_executes_echoes_or_creates_an_approval() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &dir.path().join("data")).await?;
    let approvals = format!("/api/workspaces/{}/approvals", d.ws_id);
    let before = d.req("GET", &approvals, None, &[]).await?.json()?;
    let db = d.data.join("audit.db");
    let original = fs::read(&db)?;
    let base = json!({"ws_id":d.ws_id,"permission_mode":"full_access","command":"rm -rf /"});
    let res = check(d.req("POST", SIM, Some(base.clone()), &[]).await?, 200)?;
    assert_eq!(res["risk_level"], "BLOCKED");
    assert_eq!(res["authorized"], false);
    assert!(!res.to_string().contains("rm -rf"));
    for (cmd, level) in [
        ("cat ./fixture-never-open", "NEEDS_CONTEXT"),
        ("git push origin fixture-never-open", "REQUIRES_APPROVAL"),
    ] {
        let b = json!({"ws_id":d.ws_id,"permission_mode":"auto","command":cmd});
        let r = check(d.req("POST", SIM, Some(b), &[]).await?, 200)?;
        assert_eq!(r["risk_level"], level);
        if level == "NEEDS_CONTEXT" {
            assert_eq!(r["needs_context"], true);
        }
        assert!(!r.to_string().contains("fixture-never-open"));
    }
    for (k, v) in [
        ("cap_mask", json!(1)),
        ("cwd", json!("/")),
        ("command", json!("x".repeat(4097))),
        ("permission_mode", json!("extra")),
    ] {
        let mut bad = base.clone();
        bad[k] = v;
        check(d.req("POST", SIM, Some(bad), &[]).await?, 400)?;
    }
    assert_eq!(before, d.req("GET", &approvals, None, &[]).await?.json()?);
    assert_eq!(fs::read(db)?, original);
    d.stop().await
}
#[tokio::test]
async fn diagnostics_count_roots_in_background_workspace_and_hide_secrets() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let other = dir.path().join("other");
    init_repo(&other)?;
    let d = Daemon::start_with_env(
        &repo,
        &dir.path().join("data"),
        &[
            ("LOCKBAY_LOG_RETENTION", "13"),
            ("LOCKBAY_WORKTREE_TTL_MS", "2599"),
            ("LOCKBAY_LOG_FORMAT", "json"),
        ],
    )
    .await?;
    let initial = get(&d, DIAG).await?;
    assert_eq!(initial["memory_enabled"], false);
    assert!(initial["memory_max_bytes"].is_null());
    assert_eq!(
        initial["listen_address"],
        d.origin.trim_start_matches("http://")
    );
    assert_eq!(initial["effective_worktree_ttl_ms"], 2599);
    assert_eq!(initial["startup_worktree_ttl_ms"], 86400000);
    assert_eq!(initial["log_retention"], 13);
    assert_eq!(initial["log_format"], "json");
    assert_eq!(initial["active_goals_count"], 0);
    assert!(!initial.to_string().contains(&d.token));
    assert!(!initial.to_string().contains("token"));
    let second = d
        .req(
            "POST",
            "/api/workspaces",
            Some(json!({"repo_root":other})),
            &[],
        )
        .await?
        .json()?;
    let ws = second["active_workspace_id"].as_str().ok_or("second ws")?;
    assert_ne!(ws, d.ws_id);
    let mut urls = Vec::new();
    for id in [d.ws_id.as_str(), ws] {
        let url = format!("/api/workspaces/{id}/goals");
        let body = json!({"title":"counted","prompt":"test","preset_id":"custom","isolation_mode":"shared_read_write","custom_cmd":"python -u -c \"import time;time.sleep(60)\""});
        let goal = d.req("POST", &url, Some(body), &[]).await?;
        assert_eq!(goal.status, 201, "{}", goal.text);
        urls.push(format!(
            "{url}/{}/cancel",
            goal.json()?["goal_id"].as_str().ok_or("goal")?
        ));
    }
    let diag = get(&d, DIAG).await?;
    assert_eq!(diag["active_goals_count"], 2);
    assert_eq!(diag["active_processes_count"], 2);
    for url in urls {
        assert_eq!(d.req("POST", &url, None, &[]).await?.status, 200);
    }
    assert_eq!(get(&d, DIAG).await?["active_goals_count"], 0);
    d.stop().await
}
#[tokio::test]
async fn nested_preset_patch_preserves_omitted_fields_and_clears_nulls() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &dir.path().join("data")).await?;
    for (version, delta, expected) in [
        (
            0,
            json!({"model_name":"A", "reasoning_effort":"high"}),
            json!({"model_name":"A", "reasoning_effort":"high"}),
        ),
        (
            1,
            json!({"model_name":"B"}),
            json!({"model_name":"B", "reasoning_effort":"high"}),
        ),
        (
            2,
            json!({"reasoning_effort":null}),
            json!({"model_name":"B", "reasoning_effort":null}),
        ),
        (
            3,
            json!({"model_name":"server/group/gpt-6.3-astra", "reasoning_effort":"medium"}),
            json!({"model_name":"server/group/gpt-6.3-astra", "reasoning_effort":"medium"}),
        ),
        (
            4,
            json!({"model_name":null}),
            json!({"model_name":null, "reasoning_effort":"medium"}),
        ),
    ] {
        let body = json!({"version":version,"preset_defaults":{"codex":delta}});
        let result = patch(&d, body, 200).await?;
        assert_eq!(result["version"], version + 1);
        assert_eq!(result["preset_defaults"]["codex"], expected);
        assert_eq!(get(&d, DEFAULTS).await?, result);
    }
    d.stop().await
}

#[tokio::test]
async fn execution_coverage_counts_all_goals_before_pagination() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &dir.path().join("data")).await?;
    let base = format!("/api/workspaces/{}", d.ws_id);
    let summary = format!("{base}/usage/summary");
    let empty = get(&d, &summary).await?;
    assert_eq!(empty["agent_os"]["execution_measured_goals"], 0);
    assert_eq!(empty["agent_os"]["execution_unmeasured_goals"], 0);
    let mut live = String::new();
    for title in ["retired", "active"] {
        let body = json!({"title":title,"prompt":"test","preset_id":"custom","isolation_mode":"shared_read_write","custom_cmd":"python -u -c \"import time;time.sleep(60)\""});
        let created = d
            .req("POST", &format!("{base}/goals"), Some(body), &[])
            .await?;
        assert_eq!(created.status, 201, "{}", created.text);
        let goal = created.json()?;
        let id = goal["goal_id"].as_str().ok_or("goal id")?;
        live = format!("{base}/goals/{id}/cancel");
        if title == "retired" {
            assert_eq!(d.req("POST", &live, None, &[]).await?.status, 200);
        }
    }
    for offset in 0..=2 {
        let page = get(&d, &format!("{summary}?limit=1&offset={offset}")).await?;
        let ledger = &page["agent_os"];
        assert_eq!(ledger["goals_count"], 2);
        assert_eq!(ledger["execution_measured_goals"], 1);
        assert_eq!(ledger["execution_unmeasured_goals"], 1);
        assert!(ledger["process_exec_ms"].is_string());
        match offset {
            0 => assert_eq!(ledger["goals"][0]["process_exec_ms"], Value::Null),
            1 => assert_eq!(
                ledger["goals"][0]["process_exec_ms"],
                ledger["process_exec_ms"]
            ),
            _ => assert_eq!(ledger["goals"], json!([])),
        }
    }
    assert_eq!(d.req("POST", &live, None, &[]).await?.status, 200);
    let stopped = get(&d, &summary).await?;
    assert_eq!(stopped["agent_os"]["execution_measured_goals"], 0);
    assert_eq!(stopped["agent_os"]["execution_unmeasured_goals"], 2);
    assert!(stopped["agent_os"]["process_exec_ms"].is_null());
    d.stop().await
}

#[tokio::test]
async fn simulation_distinguishes_static_reads_context_and_permanent_blocks() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &dir.path().join("data")).await?;
    let approvals = format!("/api/workspaces/{}/approvals", d.ws_id);
    let before = d.req("GET", &approvals, None, &[]).await?.json()?;
    let audit = d.data.join("audit.db");
    let original = fs::read(&audit)?;
    for (cmd, mode, level, needs) in [
        ("git status", "auto", "SAFE", false),
        ("pwd", "auto", "SAFE", false),
        ("echo ok", "auto", "SAFE", false),
        ("git status", "ask", "REQUIRES_APPROVAL", false),
        ("cat ./readme", "auto", "NEEDS_CONTEXT", true),
        ("git add file", "auto", "NEEDS_CONTEXT", true),
        ("rm -rf /", "ask", "BLOCKED", false),
        ("rm -rf /", "auto", "BLOCKED", false),
        ("rm -rf /", "accept_edits", "BLOCKED", false),
        ("rm -rf /", "full_access", "BLOCKED", false),
    ] {
        let b = json!({"ws_id":d.ws_id,"permission_mode":mode,"command":cmd});
        let response = check(d.req("POST", SIM, Some(b), &[]).await?, 200)?;
        assert_eq!(response["risk_level"], level, "{cmd} {mode}");
        assert_eq!(response["needs_context"], needs);
        assert_eq!(response["authorized"], false);
        assert!(!response.to_string().contains(cmd));
    }
    assert_eq!(before, d.req("GET", &approvals, None, &[]).await?.json()?);
    assert_eq!(fs::read(audit)?, original);
    d.stop().await
}

#[tokio::test]
async fn independent_defaults_are_atomic_and_versioned() -> TestResult {
    let dir = tempfile::tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let data = dir.path().join("data");
    fs::create_dir_all(&data)?;
    let file = data.join("ui-defaults.toml");
    let config = "version=1\nmemory_enabled=true\n";
    let policy = "version=1\nmemory_max_bytes=777\n";
    fs::write(data.join("config.toml"), config)?;
    fs::write(data.join("policy.toml"), policy)?;
    let d = Daemon::start(&repo, &data).await?;
    assert_eq!(get(&d, DIAG).await?["memory_max_bytes"], 777);
    let clean = get(&d, DEFAULTS).await?;
    assert_eq!(clean["version"], 0);
    assert!(!file.exists());
    let refs = dir.path().join("refs");
    fs::create_dir_all(&refs)?;
    let bad = dir.path().join(".ssh");
    fs::create_dir_all(&bad)?;
    for dirs in [
        vec![bad],
        vec![repo.clone()],
        vec![dir.path().to_owned()],
        vec![refs.clone(); 9],
    ] {
        patch(
            &d,
            json!({"version":0,"workspace_reference_dirs":{(d.ws_id.clone()):dirs}}),
            400,
        )
        .await?;
    }
    for extra in [
        json!({"version":0,"env":{}}),
        json!({"version":0,"selected_preset_id":"other"}),
        json!({"version":0,"preset_defaults":{"claude":{"command":"x"}}}),
        json!({"version":0,"default_permission_mode":"invalid"}),
    ] {
        patch(&d, extra, 400).await?;
    }
    assert!(!file.exists());
    let value = json!({"version":0,"selected_preset_id":"claude","preset_defaults":{"claude":{"model_name":"Claude Opus 4.6","reasoning_effort":"high"}},"default_permission_mode":"ask","workspace_reference_dirs":{(d.ws_id.clone()):[refs,refs]}});
    let (a, b) = tokio::join!(
        d.req("PATCH", DEFAULTS, Some(value.clone()), &[]),
        d.req("PATCH", DEFAULTS, Some(value), &[])
    );
    let (a, b) = (a?, b?);
    let (ok, stale) = if a.status == 200 { (a, b) } else { (b, a) };
    check(stale, 409)?;
    let first = check(ok, 200)?;
    assert_eq!(first["version"], 1);
    assert_eq!(
        first["workspace_reference_dirs"][&d.ws_id]
            .as_array()
            .ok_or("dirs")?
            .len(),
        1
    );
    assert_eq!(get(&d, DEFAULTS).await?, first);
    let second=patch(&d,json!({"version":1,"selected_preset_id":null,"preset_defaults":{"claude":{"model_name":"  ","reasoning_effort":null}}}),200).await?;
    assert!(second["selected_preset_id"].is_null());
    assert!(second["preset_defaults"]["claude"]["model_name"].is_null());
    assert_eq!(second["default_permission_mode"], "ask");
    assert_eq!(get(&d, DEFAULTS).await?, second);
    assert_eq!(fs::read_to_string(data.join("config.toml"))?, config);
    assert_eq!(fs::read_to_string(data.join("policy.toml"))?, policy);
    fs::remove_file(&file)?;
    common::link_dir(&file, &refs)?;
    check(d.req("GET", DEFAULTS, None, &[]).await?, 500)?;
    patch(&d, json!({"version":0}), 500).await?;
    d.stop().await
}
