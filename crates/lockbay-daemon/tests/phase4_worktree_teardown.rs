mod common;
use common::{Daemon, TestResult, init_repo};
use lockbay_runtime::{kernel::AgentOsKernel, worktrees::Worktree};
use serde_json::{Value, json};
use std::{
    error::Error,
    path::{Path, PathBuf},
};
use tempfile::{TempDir, tempdir};

type ResultOf<T> = Result<T, Box<dyn Error>>;
struct Fixture {
    d: Daemon,
    repo: PathBuf,
    base: String,
    _dir: TempDir,
}
impl Fixture {
    async fn new(tick: &str) -> ResultOf<Self> {
        let dir = tempdir()?;
        let repo = dir.path().join("repo");
        init_repo(&repo)?;
        let d = Daemon::start_with_env(
            &repo,
            &dir.path().join("data"),
            &[("LOCKBAY_GC_TICK_MS", tick)],
        )
        .await?;
        let base = format!("/api/workspaces/{}", d.ws_id);
        let kernel = AgentOsKernel::new(dir.path().join("fixture-data"), 0, None);
        assert!(matches!(
            kernel.record_process_usage(
                &repo,
                &"proc-init0001".parse()?,
                "fixture-init",
                (None, None)
            ),
            Err(lockbay_runtime::ArtifactError::Missing(_))
        ));
        sql(
            &repo,
            &format!(
                "INSERT INTO goals(goal_id,workspace_id,title,prompt,state,permission_mode,isolation_mode,generation,created_at,updated_at) VALUES ('goal-a','{}','title','prompt','ACTIVE','auto','worktree',1,'2025-01-01','2025-01-01');",
                d.ws_id
            ),
        )?;
        Ok(Self {
            d,
            repo,
            base,
            _dir: dir,
        })
    }
    fn seed(&self, id: &str, state: &str, present: bool) -> TestResult {
        if present {
            Worktree::locate(&self.repo, &id.parse()?)?.create(None)?;
        }
        let path = self.repo.join(".lockbay/worktrees").join(id);
        let path = path.to_string_lossy().replace('\'', "''");
        sql(&self.repo,&format!("INSERT INTO processes(process_id,goal_id,kind,state,isolation_mode,context_mode,cap_mask,depth,generation,preset_id,created_at,updated_at,worktree_path)
            VALUES ('{id}','goal-a','worker','FAILED','worktree','fresh',0,1,1,'claude','2025-01-01','2025-01-01T00:00:00Z','{path}');
            INSERT INTO worktree_records(workspace_id,worktree_id,process_id,goal_id,generation,branch,state,revision,reason,operation_id,created_at,updated_at,retained_at,expires_at)
            VALUES ('{}','{id}','{id}','goal-a',1,'lockbay/{id}','{state}',7,'fixture','prior','2025-01-01T00:00:00.000Z','2025-01-01T00:00:00.000Z','2025-01-01T00:00:00.000Z','2099-01-01T00:00:00.000Z');",self.d.ws_id))
    }
    async fn row(&self, id: &str) -> ResultOf<Value> {
        let res = self
            .d
            .req("GET", &format!("{}/worktrees", self.base), None, &[])
            .await?;
        assert_eq!(res.status, 200, "{}", res.text);
        Ok(res.json()?["items"]
            .as_array()
            .ok_or("items")?
            .iter()
            .find(|v| v["worktree_id"] == id)
            .ok_or("row")?
            .clone())
    }
    async fn post(&self, id: &str, body: Value, status: u16) -> ResultOf<Value> {
        let res = self
            .d
            .req(
                "POST",
                &format!("{}/worktrees/{id}/teardown", self.base),
                Some(body),
                &[],
            )
            .await?;
        assert_eq!(res.status, status, "{id}: {}", res.text);
        assert_eq!(res.headers["cache-control"], "no-store");
        res.json()
    }
}
fn sql(repo: &Path, script: &str) -> TestResult {
    common::sqlite_exec(&common::workspace_db(repo), script)
}
fn request(op: &str) -> Value {
    json!({"operation_id":op,"expected_revision":7})
}
#[tokio::test]
async fn teardown_replays_only_the_winning_operation() -> TestResult {
    let f = Fixture::new("3600000").await?;
    for (id, state) in [
        ("proc-failed", "failed_retained"),
        ("proc-cancel", "cancelled_retained"),
        ("proc-gc", "gc_eligible"),
    ] {
        f.seed(id, state, true)?;
        let row = f.row(id).await?;
        assert_eq!(row["revision"], 7);
        assert_eq!(row["state"], state);
        assert_eq!(row["reason"], "fixture");
        assert_eq!(row["can_merge"], false);
        assert_eq!(row["can_teardown"], true, "{row}");
        f.post(id, json!({"expected_revision":6,"operation_id":"old"}), 409)
            .await?;
        let (a, b) = tokio::try_join!(f.post(id, request(id), 200), f.post(id, request(id), 200))?;
        assert_ne!(a["already_removed"], b["already_removed"]);
        for result in [a, b] {
            assert!(result["already_removed"].is_boolean());
            assert_eq!(
                result,
                json!({"worktree_id":id,"operation_id":id,"revision":9,"state":"removed","already_removed":result["already_removed"]})
            );
        }
        f.post(
            id,
            json!({"expected_revision":9,"operation_id":"other"}),
            409,
        )
        .await?;
        let row = f.row(id).await?;
        assert_eq!(row["revision"], 9);
        assert_eq!(row["state"], "removed");
        assert_eq!(row["can_teardown"], false);
        assert_eq!(row["can_merge"], false);
        assert!(!f.repo.join(".lockbay/worktrees").join(id).exists());
    }
    f.d.stop().await
}
#[tokio::test]
async fn strict_requests_and_recovery() -> TestResult {
    let f = Fixture::new("3600000").await?;
    let id = "proc-recovery";
    f.seed(id, "failed_retained", true)?;
    for bad in [
        request(""),
        request("a\n"),
        request("非"),
        request(&"x".repeat(129)),
        json!({"operation_id":"prior"}),
        json!({"operation_id":"prior","expected_revision":0}),
        json!({"operation_id":"prior","expected_revision":7,"extra":1}),
    ] {
        f.post(id, bad, 400).await?;
    }
    f.post("bad%20id", request("prior"), 400).await?;
    sql(
        &f.repo,
        "CREATE TRIGGER fail_finish BEFORE UPDATE ON worktree_records WHEN NEW.state='removed' BEGIN SELECT RAISE(ABORT,'simulated write failure'); END;",
    )?;
    f.post(id, request("prior"), 500).await?;
    assert_eq!(f.row(id).await?["state"], "tearing_down");
    assert!(!f.repo.join(".lockbay/worktrees").join(id).exists());
    assert!(common::git(&f.repo, &["branch", "--list", "lockbay/proc-recovery"])?.is_empty());
    sql(&f.repo, "DROP TRIGGER fail_finish;")?;
    f.post(id, request("other"), 409).await?;
    let done = f.post(id, request("prior"), 200).await?;
    assert_eq!(done["already_removed"], false);
    assert_eq!(done["revision"], 9);
    assert_eq!(f.row(id).await?["state"], "removed");
    assert_eq!(
        f.post(id, request("prior"), 200).await?["already_removed"],
        true
    );
    f.d.stop().await
}

#[tokio::test]
async fn admission_and_legacy_ownership_are_server_enforced() -> TestResult {
    let f = Fixture::new("3600000").await?;
    for (id, state) in [
        ("proc-pre", "prepared"),
        ("proc-run", "running"),
        ("proc-ready", "snapshot_ready"),
        ("proc-busy", "merging"),
        ("proc-conflict", "conflict_retained"),
        ("ambiguous", "unresolved"),
        ("managed", "running"),
    ] {
        f.seed(id, state, false)?;
        f.post(id, request("blocked"), 409).await?;
        let row = f.row(id).await?;
        assert_eq!(row["can_merge"], false);
        assert_eq!(row["can_teardown"], false);
    }
    f.post("unknown", request("unknown"), 409).await?;
    let task = "proc-task";
    Worktree::locate(&f.repo, &task.parse()?)?.create(None)?;
    sql(
        &f.repo,
        "INSERT INTO tasks(task_id,title,prompt,worktree_id,created_at,updated_at) VALUES ('task-a','title','prompt','proc-task','2025-01-01','2025-01-01');",
    )?;
    f.post(task, request("task"), 409).await?;
    let mut cases = vec![("managed", 409), ("ambiguous", 409), (task, 200)];
    if cfg!(any(windows, target_os = "macos")) {
        cases.extend([("MANAGED", 409), ("Ambiguous", 409)]);
    }
    for (id, expected) in cases {
        let base = &f.base;
        let body =
            json!({"worktree_id":id,"path":"README.md","content":"edited","force_overwrite":true});
        for (method, url, body) in [
            ("PUT", format!("{base}/file"), Some(body)),
            ("POST", format!("{base}/worktrees/{id}/merge"), None),
            ("DELETE", format!("{base}/worktrees/{id}"), None),
        ] {
            let r = f.d.req(method, &url, body, &[]).await?;
            assert_eq!(r.status, expected, "{method} {id}: {}", r.text);
            if expected == 409 {
                assert!(r.text.contains("Legacy writes"), "{}", r.text);
            }
        }
    }
    assert_eq!(std::fs::read_to_string(f.repo.join("README.md"))?, "edited");
    f.d.stop().await
}

#[tokio::test]
async fn close_and_teardown_publish_one_consistent_outcome() -> TestResult {
    let f = Fixture::new("3600000").await?;
    let id = "proc-closing";
    f.seed(id, "failed_retained", true)?;
    let url = format!("{}/worktrees/{id}/teardown", f.base);
    let (post, close) = tokio::try_join!(
        f.d.req("POST", &url, Some(request("close")), &[]),
        f.d.req("DELETE", &f.base, None, &[])
    )?;
    assert!(matches!(close.status, 200 | 409), "{}", close.text);
    let row = &common::worktree_records(&f.repo, &f.d.ws_id)?[0];
    let present = f.repo.join(".lockbay/worktrees").join(id).exists();
    match post.status {
        200 => {
            assert_eq!(row["state"], "removed");
            assert!(!present);
        }
        404 | 409 => {
            assert_eq!(close.status, 200);
            assert_eq!(row["state"], "failed_retained");
            assert!(present);
        }
        _ => panic!("{} {}", post.status, post.text),
    }
    f.d.stop().await
}

#[tokio::test]
async fn gc_and_manual_teardown_share_one_reservation() -> TestResult {
    let f = Fixture::new("100").await?;
    let id = "proc-race";
    f.seed(id, "failed_retained", false)?;
    f.seed("proc-control", "failed_retained", false)?;
    for key in [id, "proc-control"] {
        Worktree::locate(&f.repo, &key.parse()?)?.create(None)?;
    }
    sql(&f.repo, "UPDATE worktree_records SET state='gc_eligible';")?;
    let url = format!("{}/worktrees/{id}/teardown", f.base);
    let res = f.d.req("POST", &url, Some(request("race")), &[]).await?;
    assert!(matches!(res.status, 200 | 409), "{}", res.text);
    let limit = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let rows = common::worktree_records(&f.repo, &f.d.ws_id)?;
        if rows.len() == 2
            && rows
                .iter()
                .all(|r| r["state"] == "removed" && r["revision"] == 9)
        {
            break;
        }
        assert!(tokio::time::Instant::now() < limit, "{rows:?}");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    f.post(id, request("race"), res.status).await?;
    f.d.stop().await
}
