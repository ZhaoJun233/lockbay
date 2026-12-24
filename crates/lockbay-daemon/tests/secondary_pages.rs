mod common;
use common::{Daemon, HttpRes, TestResult, init_repo};
use serde_json::{Value, json};
use std::{error::Error, fs, path::Path, process::Command};
use tempfile::tempdir;

fn check(r: HttpRes, status: u16) -> Result<Value, Box<dyn Error>> {
    assert_eq!(r.status, status, "{}", r.text);
    assert_eq!(r.headers["cache-control"], "no-store");
    r.json()
}
async fn get(d: &Daemon, path: &str, status: u16) -> Result<Value, Box<dyn Error>> {
    check(d.req("GET", path, None, &[]).await?, status)
}
fn user_version(path: &Path) -> Result<u32, Box<dyn Error>> {
    let bytes = fs::read(path)?;
    if bytes.len() < 100 {
        return Ok(0);
    }
    Ok(u32::from_be_bytes([
        bytes[60], bytes[61], bytes[62], bytes[63],
    ]))
}
fn sql(path: &Path, script: &str) -> TestResult {
    let output=Command::new("python").args(["-B","-c","import sqlite3,sys; db=sqlite3.connect(sys.argv[1]); db.executescript(sys.argv[2]);db.commit()"]).arg(path).arg(script).output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[tokio::test]
async fn desktop_only_and_uncacheable() -> TestResult {
    let dir = tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start(&repo, &dir.path().join("data")).await?;
    let base = format!("/api/workspaces/{}", d.ws_id);
    for path in [
        format!("{base}/skills/lockbay.kernel"),
        format!("{base}/worktrees"),
        format!("{base}/worktrees/proc-example/teardown"),
        "/api/mcp/hub/servers".into(),
        "/api/mcp/hub/servers/demo/tools".into(),
        "/api/mcp/hub/servers/demo/probe".into(),
        "/api/audit/events".into(),
    ] {
        let method = if path.ends_with("probe") || path.ends_with("teardown") {
            "POST"
        } else {
            "GET"
        };
        let body = (method == "POST").then(|| json!({}));
        for (key, val, code) in [
            ("authorization", "Bearer invalid", 401),
            ("origin", "https://untrusted.invalid", 403),
            ("x-lockbay-client", "agent-kernel", 403),
            ("content-type", "text/plain", 400),
        ] {
            check(
                d.req(method, &path, body.clone(), &[(key, val)]).await?,
                code,
            )?;
        }
        check(
            d.req(method, &format!("{path}?unused=1"), body, &[])
                .await?,
            400,
        )?;
    }
    get(&d, "/api/workspaces/absent/worktrees", 404).await?;
    check(
        d.req(
            "POST",
            "/api/workspaces/absent/worktrees/proc-test/teardown",
            Some(json!({"expected_revision":1,"operation_id":"missing"})),
            &[],
        )
        .await?,
        404,
    )?;
    d.stop().await
}

#[tokio::test]
async fn skill_overlay_and_exact_utf8_length() -> TestResult {
    let dir = tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let data = dir.path().join("data");
    let d = Daemon::start(&repo, &data).await?;
    let path = format!("/api/workspaces/{}/skills", d.ws_id);
    let id = "lockbay.kernel";
    let url = format!("{path}/{id}");
    for (scope, folder) in [
        ("builtin", None),
        ("user", Some(data.join("skills.d"))),
        ("project", Some(repo.join(".lockbay/skills"))),
    ] {
        if let Some(folder) = folder {
            let folder = folder.join(id);
            fs::create_dir_all(&folder)?;
            fs::write(folder.join("SKILL.md"), format!("# {scope} 中文测试"))?;
        }
        let detail = get(&d, &url, 200).await?;
        assert_eq!(detail["source"], scope);
        assert_eq!(detail["scope"], scope);
        assert_eq!(
            detail["body_bytes"],
            detail["body"].as_str().ok_or("body")?.len()
        );
        assert!(
            !detail.to_string().contains(
                &dir.path()
                    .file_name()
                    .ok_or("dir")?
                    .to_string_lossy()
                    .to_string()
            )
        );
    }
    for id in ["a..b", "a%2Fb", "con", "x%5Cy"] {
        get(&d, &format!("{path}/{id}"), 400).await?;
    }
    get(&d, &format!("{path}/absent"), 404).await?;
    d.stop().await
}

#[tokio::test]
async fn hub_get_is_passive_probe_refreshes_redacted_cache() -> TestResult {
    let dir = tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let data = dir.path().join("data");
    fs::create_dir_all(data.join("mcp.d"))?;
    let script = dir.path().join("fixture.py");
    let marker = dir.path().join("started");
    fs::write(
        &script,
        r#"import sys,json,pathlib
pathlib.Path(sys.argv[1]).write_text('started')
n=0
for line in sys.stdin:
    q=json.loads(line)
    if 'id' not in q: continue
    result={'protocolVersion':'2024-11-05','capabilities':{},'serverInfo':{'name':'fixture','version':'1'}}
    if q['method']=='tools/list':
        n+=1
        result={'tools':[{'name':'read','description':str(n),'inputSchema':{'secret':'fixture-secret'}},{'name':'write','description':'x'*2048,'readOnly':True}]}
    print(json.dumps({'jsonrpc':'2.0','id':q['id'],'result':result}),flush=True)
"#,
    )?;
    fs::write(
        data.join("mcp.d/demo.toml"),
        format!(
            "version=1\ncommand='python'\nargs=['-u','{}','{}','fixture-secret']\nread_only_tools=['read']\n",
            script.display(),
            marker.display()
        ),
    )?;
    fs::write(
        data.join("mcp.d/off.toml"),
        "version=1\nenabled=false\ncommand='python'\n",
    )?;
    let d = Daemon::start(&repo, &data).await?;
    let servers = "/api/mcp/hub/servers";
    let tools = &format!("{servers}/demo/tools");
    let probe = &format!("{servers}/demo/probe");
    let list = get(&d, servers, 200).await?;
    let server = &list["servers"][0];
    assert_eq!(server["active"], false);
    assert_eq!(server["idle_timeout_sec"], 300);
    assert_eq!(server["call_timeout_sec"], 30);
    let empty = get(&d, tools, 200).await?;
    assert_eq!(empty["cached"], false);
    assert_eq!(empty["tools"], json!([]));
    check(
        d.req("POST", probe, Some(json!({"command":"test"})), &[])
            .await?,
        400,
    )?;
    check(
        d.req(
            "POST",
            &format!("{servers}/off/probe"),
            Some(json!({})),
            &[],
        )
        .await?,
        409,
    )?;
    get(&d, &format!("{servers}/absent/tools"), 404).await?;
    assert!(!marker.exists());
    for n in ["1", "2"] {
        let page = check(d.req("POST", probe, Some(json!({})), &[]).await?, 200)?;
        assert!(marker.exists());
        assert_eq!(page["cached"], true);
        assert!(page["cached_at"].is_string());
        assert_eq!(
            page["tools"][0],
            json!({"name":"read","description":n,"read_only":true})
        );
        assert_eq!(page["tools"][1]["read_only"], false);
        assert_eq!(page["truncated"], true);
        assert_eq!(get(&d, tools, 200).await?, page);
        let list = get(&d, servers, 200).await?;
        assert_eq!(list["servers"][0]["cached_at"], page["cached_at"]);
        for field in [
            "fixture-secret",
            "command",
            "args",
            "env",
            "input_schema",
            "inputSchema",
        ] {
            assert!(!format!("{list}{page}").contains(field));
        }
    }
    d.stop().await
}

#[tokio::test]
async fn worktree_capabilities_require_a_record_and_expiry_is_worker_specific() -> TestResult {
    let dir = tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start_with_env(
        &repo,
        &dir.path().join("data"),
        &[
            ("LOCKBAY_WORKTREE_TTL_MS", "1234"),
            ("LOCKBAY_GC_TICK_MS", "3600000"),
        ],
    )
    .await?;
    let path = format!("/api/workspaces/{}/worktrees", d.ws_id);
    let empty = get(&d, &path, 200).await?;
    assert_eq!(empty["items"], json!([]));
    let db = repo.join(".harness/blackboard.db");
    fs::create_dir_all(repo.join(".harness"))?;
    sql(
        &db,
        "CREATE TABLE tasks(task_id TEXT PRIMARY KEY,title TEXT NOT NULL,prompt TEXT NOT NULL,verify_cmd TEXT,depends_on TEXT NOT NULL DEFAULT '[]',status TEXT NOT NULL DEFAULT 'PENDING',assigned_agent_id TEXT, worktree_id TEXT,worktree_path TEXT,base_commit TEXT,attempt_count INTEGER NOT NULL DEFAULT 0,summary_result TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL);",
    )?;
    let legacy_bytes = fs::read(&db)?;
    assert_eq!(user_version(&db)?, 0);
    let legacy = get(&d, &path, 200).await?;
    assert_eq!(legacy["items"], json!([]));
    assert_eq!(
        fs::read(&db)?,
        legacy_bytes,
        "legacy tasks v0 read must stay byte-identical"
    );
    assert_eq!(
        user_version(&db)?,
        0,
        "legacy tasks v0 read must not upgrade"
    );
    // 公开内核写入口在冷读断言后初始化完整 v1 夹具库。
    let kernel =
        lockbay_runtime::kernel::AgentOsKernel::new(dir.path().join("fixture-data"), 0, None);
    let init_pid: lockbay_core::ProcessId = "proc-init0001".parse()?;
    assert!(matches!(
        kernel.record_process_usage(&repo, &init_pid, "fixture-init", (None, None)),
        Err(lockbay_runtime::ArtifactError::Missing(_))
    ));
    for id in [
        "proc-orphan",
        "proc-done",
        "proc-live",
        "proc-root",
        "proc-terminal",
    ] {
        if id == "proc-done" {
            lockbay_runtime::worktrees::Worktree::locate(&repo, &id.parse()?)?.create(None)?;
        } else {
            fs::create_dir_all(repo.join(".lockbay/worktrees").join(id))?;
        }
    }
    common::git(&repo, &["branch", "lockbay/proc-ref"])?;
    sql(
        &db,
        &format!(
            "INSERT INTO goals(goal_id,workspace_id,title,prompt,state,permission_mode,isolation_mode,generation,created_at,updated_at) VALUES ('goal-a','{}','title','prompt','ACTIVE','auto','worktree',1,'2025-01-01','2025-01-01'),('goal-b','{}','title','prompt','COMPLETED','auto','worktree',1,'2025-01-01','2025-01-01');",
            d.ws_id, d.ws_id
        ),
    )?;
    for (id, goal, kind, state) in [
        ("done", "a", "worker", "COMPLETED"),
        ("live", "a", "worker", "RUNNING"),
        ("root", "a", "root", "FAILED"),
        ("terminal", "b", "worker", "FAILED"),
    ] {
        sql(
            &db,
            &format!(
                "INSERT INTO processes(process_id,goal_id,kind,state,isolation_mode,context_mode,cap_mask,depth,generation,preset_id,created_at,updated_at) VALUES ('proc-{id}','goal-{goal}','{kind}','{state}','worktree','fresh',0,1,1,'claude','2025-01-01','2025-01-01T00:00:00Z');"
            ),
        )?;
    }
    let page = get(&d, &path, 200).await?;
    assert_eq!(page["effective_ttl_ms"], 1234);
    assert_eq!(page["startup_ttl_ms"], 86400000);
    let rows = page["items"].as_array().ok_or("items")?;
    assert_eq!(rows.len(), 6);
    for row in rows {
        let id = row["worktree_id"].as_str().ok_or("id")?;
        assert_eq!(row["branch"], format!("lockbay/{id}"));
        for key in ["revision", "state", "reason"] {
            assert_eq!(row.get(key), Some(&Value::Null));
        }
        assert_eq!(row["can_merge"], false);
        assert_eq!(row["can_teardown"], false);
        assert!(row["disabled_reason"].is_string());
        if id == "proc-done" {
            assert_eq!(row["expires_at"], "2025-01-01T00:00:01.234+00:00");
        } else {
            assert!(row["expires_at"].is_null());
        }
        if matches!(id, "proc-orphan" | "proc-ref") {
            assert_eq!(row["status"], "unknown");
            assert_eq!(row["ownership"], "unknown");
        } else {
            assert_eq!(row["ownership"], "process");
        }
    }
    let owned = repo.join(".lockbay/worktrees/proc-done");
    sql(&db, &format!("UPDATE processes SET worktree_path='{}' WHERE process_id='proc-done';
        INSERT INTO worktree_records(workspace_id,worktree_id,process_id,goal_id,generation,branch,state,reason,created_at,updated_at,retained_at,expires_at)
        VALUES ('{}','proc-done','proc-done','goal-a',1,'lockbay/proc-done','gc_eligible','expired','2025-01-01T00:00:00.000Z','2025-01-01T00:00:00.000Z','2025-01-01T00:00:00.000Z','2025-01-02T00:00:00.000Z');",
        owned.to_string_lossy().replace('\'', "''"),d.ws_id))?;
    let page = get(&d, &path, 200).await?;
    let row = page["items"]
        .as_array()
        .ok_or("items")?
        .iter()
        .find(|r| r["worktree_id"] == "proc-done")
        .ok_or("managed row")?;
    assert_eq!(row["revision"], 1);
    assert_eq!(row["state"], "gc_eligible");
    assert_eq!(row["reason"], "expired");
    assert_eq!(row["can_teardown"], true, "{row}");
    assert_eq!(row["can_merge"], false);
    d.stop().await
}

#[tokio::test]
async fn legacy_v0_task_worktree_is_visible_and_damaged_objects_are_rejected() -> TestResult {
    let dir = tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start_with_env(
        &repo,
        &dir.path().join("data"),
        &[
            ("LOCKBAY_WORKTREE_TTL_MS", "1234"),
            ("LOCKBAY_GC_TICK_MS", "3600000"),
            ("LOCKBAY_BUDGET_TICK_MS", "60000"),
        ],
    )
    .await?;
    let path = format!("/api/workspaces/{}/worktrees", d.ws_id);
    let db = repo.join(".harness/blackboard.db");
    fs::create_dir_all(repo.join(".harness"))?;
    sql(&db, LEGACY_TASKS_V0)?;
    // 旧 v0 账本中的任务工作树绑定在迁移前即可只读识别。
    fs::create_dir_all(repo.join(".lockbay/worktrees/task-wt"))?;
    common::git(&repo, &["branch", "lockbay/task-wt"])?;
    sql(
        &db,
        "UPDATE tasks SET worktree_id='task-wt' WHERE task_id='task-old';",
    )?;
    let legacy_bytes = fs::read(&db)?;
    let page = get(&d, &path, 200).await?;
    let row = page["items"]
        .as_array()
        .ok_or("items")?
        .iter()
        .find(|item| item["worktree_id"] == "task-wt")
        .ok_or("task worktree item")?;
    assert_eq!(row["ownership"], "task");
    assert_eq!(row["retention_reason"], "task");
    assert_eq!(
        fs::read(&db)?,
        legacy_bytes,
        "legacy v0 read must not write"
    );
    assert_eq!(user_version(&db)?, 0);
    d.stop().await?;

    for script in [
        "CREATE TABLE tasks(garbage TEXT); INSERT INTO tasks VALUES('row');",
        "CREATE VIEW goals AS SELECT 'x' AS broken;",
    ] {
        let dir = tempdir()?;
        let repo = dir.path().join("repo");
        init_repo(&repo)?;
        let d = Daemon::start_with_env(
            &repo,
            &dir.path().join("data"),
            &[
                ("LOCKBAY_GC_TICK_MS", "3600000"),
                ("LOCKBAY_BUDGET_TICK_MS", "60000"),
            ],
        )
        .await?;
        let db = repo.join(".harness/blackboard.db");
        fs::create_dir_all(repo.join(".harness"))?;
        sql(&db, script)?;
        let before = fs::read(&db)?;
        let path = format!("/api/workspaces/{}/worktrees", d.ws_id);
        get(&d, &path, 409).await?;
        assert_eq!(fs::read(&db)?, before, "damaged v0 read must not write");
        assert_eq!(user_version(&db)?, 0);
        d.stop().await?;
    }
    Ok(())
}

const LEGACY_TASKS_V0: &str = "CREATE TABLE tasks(task_id TEXT PRIMARY KEY,title TEXT NOT NULL,\
prompt TEXT NOT NULL,verify_cmd TEXT,depends_on TEXT NOT NULL DEFAULT '[]',\
status TEXT NOT NULL DEFAULT 'PENDING',assigned_agent_id TEXT,worktree_id TEXT,\
worktree_path TEXT,base_commit TEXT,attempt_count INTEGER NOT NULL DEFAULT 0,\
summary_result TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL);\
INSERT INTO tasks(task_id,title,prompt,created_at,updated_at) \
VALUES('task-old','test','p','2025','2025');";

#[tokio::test]
async fn audit_paging_filters_missing_busy_and_schema_error() -> TestResult {
    let dir = tempdir()?;
    let repo = dir.path().join("repo");
    init_repo(&repo)?;
    let d = Daemon::start_with_env(
        &repo,
        &dir.path().join("data"),
        &[("LOCKBAY_GC_TICK_MS", "3600000")],
    )
    .await?;
    let db = d.data.join("audit.db");
    let path = "/api/audit/events";
    assert_eq!(
        get(&d, path, 200).await?,
        json!({"status":"ok","events":[]})
    );
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis()
        - 1000;
    for i in 1..=5 {
        sql(
            &db,
            &format!(
                "INSERT INTO events VALUES ({ms},x'{i:032x}',x'{:032x}','git_push','approved','decision','none')",
                i % 2
            ),
        )?;
    }
    let filter = format!(
        "{path}?limit=2&result=approved&action=git_push&correlation_id={:032X}",
        1
    );
    let first = get(&d, &filter, 200).await?;
    assert_eq!(first["events"][0]["event_id"], format!("{:032x}", 5));
    assert_eq!(first["events"][1]["event_id"], format!("{:032x}", 3));
    let second = get(
        &d,
        &format!("{filter}&before_utc_ms={ms}&before_event_id={:032x}", 3),
        200,
    )
    .await?;
    assert_eq!(second["events"].as_array().ok_or("events")?.len(), 1);
    assert_eq!(second["events"][0]["event_id"], format!("{:032x}", 1));
    for q in [
        "limit=0",
        "limit=201",
        "limit=2&limit=3",
        "before_utc_ms=4",
        "before_event_id=bad",
        "action=free",
        "result=ALLOWED",
        "correlation_id=zzz",
        "proc_id=1",
    ] {
        get(&d, &format!("{path}?{q}"), 400).await?;
    }
    for q in ["action=stop", "result=denied"] {
        assert_eq!(
            get(&d, &format!("{path}?{q}"), 200).await?["events"],
            json!([])
        );
    }
    let mut child=Command::new("python").args(["-B","-c","import sqlite3,sys; c=sqlite3.connect(sys.argv[1]);c.execute('BEGIN EXCLUSIVE');print('ready',flush=True);sys.stdin.readline() "]).arg(&db).stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).spawn()?;
    let mut line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(child.stdout.take().ok_or("stdout")?),
        &mut line,
    )?;
    assert_eq!(line.trim(), "ready");
    let busy = get(&d, path, 503).await;
    drop(child.stdin.take());
    child.wait()?;
    busy?;
    sql(&db, "PRAGMA user_version=2;")?;
    get(&d, path, 500).await?;
    fs::remove_file(&db)?;
    assert_eq!(
        get(&d, path, 200).await?,
        json!({"status":"missing","events":[]})
    );
    assert!(!db.exists());
    d.stop().await
}
