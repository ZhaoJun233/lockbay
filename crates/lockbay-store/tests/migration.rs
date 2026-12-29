use lockbay_store::Blackboard;
use rusqlite::Connection;
use std::{error::Error, sync::Barrier, thread};
#[path = "migration/legacy.rs"]
mod legacy;

type Test = Result<(), Box<dyn Error>>;
type DdlTamper = fn(&str) -> String;
type DirSnapshot = Vec<(String, Vec<u8>)>;
fn version(c: &Connection) -> rusqlite::Result<i32> {
    c.query_row("pragma user_version", [], |r| r.get(0))
}
#[test]
fn concurrent_first_open_and_unversioned_full_database() -> Test {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("blackboard.db");
    let start = Barrier::new(8);
    thread::scope(|scope| -> Test {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    Blackboard::new(&path)?.list()
                })
            })
            .collect();
        for h in handles {
            assert!(h.join().map_err(|_| "worker panic")??.is_empty());
        }
        Ok(())
    })?;
    let db = Connection::open(&path)?;
    assert_eq!(version(&db)?, 4);
    db.execute_batch("pragma user_version=0; insert into tasks(task_id,title,prompt,created_at,updated_at) values('legacy','x','y','now','now')")?;
    assert!(Blackboard::new(&path)?.get("legacy")?.is_some());
    assert_eq!(version(&db)?, 4);
    Ok(())
}
#[test]
fn readonly_future_and_broken_v1_never_repaired() -> Test {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("blackboard.db");
    assert!(Blackboard::read_snapshot(&path).is_err());
    assert!(!path.exists());
    let db = Connection::open(&path)?;
    drop(Blackboard::read_snapshot(&path)?);
    assert_eq!(version(&db)?, 0);
    db.execute_batch("pragma user_version=42")?;
    assert!(Blackboard::read_snapshot(&path).is_err());
    assert!(Blackboard::new(&path).is_err());
    assert_eq!(version(&db)?, 42);
    db.execute_batch("pragma user_version=0")?;
    drop(Blackboard::new(&path)?);
    db.execute_batch("drop table agent_session_meta")?;
    assert!(Blackboard::new(&path).is_err());
    assert!(Blackboard::read_snapshot(&path).is_err());
    assert!(db.prepare("select * from agent_session_meta").is_err());
    Ok(())
}
#[test]
fn ddl_failure_rolls_back_every_table_and_version() -> Test {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("blackboard.db");
    let db = Connection::open(&path)?;
    db.execute_batch("create table processes(bad text)")?;
    assert!(Blackboard::new(&path).is_err());
    assert_eq!(version(&db)?, 0);
    assert!(db.prepare("select * from tasks").is_err());
    assert!(db.prepare("select * from goals").is_err());
    Ok(())
}
#[test]
fn wal_busy_retries_are_bounded() -> Test {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("blackboard.db");
    let db = Connection::open(&path)?;
    db.execute_batch("begin immediate;create table held(x)")?;
    assert!(
        matches!(Blackboard::new(&path),Err(lockbay_store::BoardError::Store(lockbay_store::StoreError::Sql(e))) if e.sqlite_error_code()==Some(rusqlite::ErrorCode::DatabaseBusy))
    );
    db.execute_batch("rollback")?;
    drop(Blackboard::new(&path)?);
    assert_eq!(version(&db)?, 4);
    Ok(())
}

#[test]
fn structure_validation_rejects_missing_primary_key_view_and_unique() -> Test {
    use lockbay_core::IsolationMode;
    use lockbay_core::PermissionMode;
    use lockbay_store::{NewGoal, usage::Limits};
    let dir = tempfile::tempdir()?;
    for ver in [0, 1] {
        let q = dir.path().join(format!("pk-{ver}.db"));
        drop(Blackboard::new(&q)?);
        let c = Connection::open(&q)?;
        let ddl: String = c.query_row(
            "select sql from sqlite_master where name='tasks'",
            [],
            |r| r.get(0),
        )?;
        c.execute_batch("DROP TABLE tasks")?;
        c.execute_batch(&ddl.replacen("task_id TEXT PRIMARY KEY", "task_id TEXT", 1))?;
        c.pragma_update(None, "user_version", ver)?;
        assert!(
            Blackboard::new(&q).is_err(),
            "missing PK must be rejected v{ver}"
        );
        assert_eq!(version(&c)?, ver, "v0 migration must roll back");
        if ver == 1 {
            assert!(Blackboard::read_snapshot(&q).is_err());
        }
    }
    let q = dir.path().join("view.db");
    drop(Blackboard::new(&q)?);
    let c = Connection::open(&q)?;
    c.execute_batch(
        "alter table tasks rename to underlying; create view tasks as select * from underlying",
    )?;
    assert!(
        Blackboard::read_snapshot(&q).is_err(),
        "view must not masquerade as table"
    );
    assert!(
        Blackboard::new(&q).is_err(),
        "view must not open for writes"
    );

    let q = dir.path().join("unique.db");
    let mut b = Blackboard::new(&q)?;
    let gid: lockbay_core::GoalId = "goal-unique0001".parse().map_err(std::io::Error::other)?;
    b.create_goal(&NewGoal {
        goal_id: gid,
        workspace_id: "ws-1".into(),
        title: "t".into(),
        prompt: "p".into(),
        permission_mode: PermissionMode::Auto,
        isolation_mode: IsolationMode::SharedReadWrite,
        model_name: None,
        reasoning_effort: None,
        reference_dirs: vec![],
        usage_limits: Limits::default(),
    })?;
    let c = Connection::open(&q)?;
    let ddl: String = c.query_row(
        "select sql from sqlite_master where name='agent_session_meta'",
        [],
        |r| r.get(0),
    )?;
    c.execute_batch("DROP TABLE agent_session_meta")?;
    let stripped = ddl
        .replace("idempotency_key TEXT UNIQUE", "idempotency_key TEXT")
        .replace(
            "CREATE TABLE agent_session_meta",
            "CREATE TABLE agent_session_meta_new",
        );
    c.execute_batch(&stripped)?;
    c.execute_batch("ALTER TABLE agent_session_meta_new RENAME TO agent_session_meta")?;
    drop(b);
    drop(c);
    assert!(
        Blackboard::new(&q).is_err(),
        "missing unique constraint must be rejected"
    );
    Ok(())
}

#[test]
fn worktree_tasks_open_rejects_ambiguous_dual_zone_without_upgrade() -> Test {
    let dir = tempfile::tempdir()?;
    let harness = dir.path().join(".harness");
    let lockbay = dir.path().join(".lockbay");
    std::fs::create_dir_all(&harness)?;
    std::fs::create_dir_all(&lockbay)?;
    let hdb = harness.join("blackboard.db");
    let ldb = lockbay.join("blackboard.db");
    std::fs::write(&hdb, [])?;
    std::fs::write(&ldb, [])?;
    assert!(lockbay_store::WorktreeTasks::open(&hdb).is_err());
    assert!(lockbay_store::WorktreeTasks::open(&ldb).is_err());
    let h = Connection::open(&hdb)?;
    let l = Connection::open(&ldb)?;
    assert_eq!(version(&h)?, 0);
    assert_eq!(version(&l)?, 0);
    Ok(())
}

#[test]
fn unique_constraints_reject_partial_and_expression_indexes() -> Test {
    for table in ["agent_session_meta", "goal_handoffs"] {
        for ver in [0, 1] {
            for kind in ["none", "partial", "expression", "exact"] {
                let dir = tempfile::tempdir()?;
                let q = dir.path().join("m.db");
                drop(Blackboard::new(&q)?);
                let c = Connection::open(&q)?;
                let ddl: String = c.query_row(
                    "select sql from sqlite_schema where name=?1",
                    [table],
                    |r| r.get(0),
                )?;
                let changed = ddl
                    .replace("TEXT UNIQUE", "TEXT")
                    .replace(",\n    UNIQUE(goal_id, from_generation, to_generation)", "");
                assert_ne!(ddl, changed);
                c.execute_batch(&format!(
                    "PRAGMA foreign_keys=OFF;DROP TABLE {table};{changed};PRAGMA user_version={ver}"
                ))?;
                let (fields, expr) = if table == "agent_session_meta" {
                    ("idempotency_key", "goal_id")
                } else {
                    ("goal_id,from_generation,to_generation", "handoff_id")
                };
                if kind != "none" {
                    let suffix = match kind {
                        "partial" => ") WHERE 0".to_string(),
                        "expression" => format!(",lower({expr}))"),
                        _ => ")".to_string(),
                    };
                    c.execute_batch(&format!(
                        "CREATE UNIQUE INDEX r2 ON {table}({fields}{suffix}"
                    ))?;
                }
                let writer = Blackboard::new(&q);
                let reader = Blackboard::read_snapshot(&q);
                if kind == "exact" {
                    assert!(writer.is_ok(), "{table} v{ver} exact writer");
                    assert!(reader.is_ok(), "{table} v{ver} exact reader");
                } else {
                    assert!(writer.is_err(), "{table} v{ver} {kind} writer");
                    assert_eq!(version(&c)?, ver);
                    if ver == 1 {
                        assert!(reader.is_err(), "{table} v{ver} {kind} reader");
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn legacy_v0_cold_read_projects_known_columns_and_rejects_damaged_objects() -> Test {
    let dir = tempfile::tempdir()?;
    let legacy = dir.path().join("legacy.db");
    {
        let c = Connection::open(&legacy)?;
        c.execute_batch(
            "CREATE TABLE tasks(task_id TEXT PRIMARY KEY,title TEXT NOT NULL,prompt TEXT NOT NULL,\
             verify_cmd TEXT,depends_on TEXT NOT NULL DEFAULT '[]',status TEXT NOT NULL DEFAULT 'PENDING',\
             assigned_agent_id TEXT,worktree_id TEXT,worktree_path TEXT,base_commit TEXT,\
             attempt_count INTEGER NOT NULL DEFAULT 0,summary_result TEXT,created_at TEXT NOT NULL,\
             updated_at TEXT NOT NULL);
             INSERT INTO tasks(task_id,title,prompt,created_at,updated_at) \
             VALUES('task-old','test','p','2025','2025');
             CREATE TABLE meter_limits(task TEXT PRIMARY KEY,tokens INTEGER CHECK(tokens>0),\
             currency TEXT,minor INTEGER CHECK(minor>0),CHECK((currency IS NULL)=(minor IS NULL)));
             CREATE TABLE meter_requests(request_id TEXT PRIMARY KEY,task TEXT NOT NULL,\
             attempt INTEGER NOT NULL CHECK(attempt>0),tokens INTEGER CHECK(tokens>=0),\
             currency TEXT,minor INTEGER CHECK(minor>=0),CHECK((currency IS NULL)=(minor IS NULL)));
             INSERT INTO meter_requests VALUES('test','task-old',1,42,'EUR',13);",
        )?;
    }
    let before = std::fs::read(&legacy)?;
    {
        let board = Blackboard::read_snapshot(&legacy)?;
        let tasks = board.list()?;
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].task_id, "task-old");
        assert_eq!(tasks[0].design_assets, None);
        assert_eq!(tasks[0].snapshot_commit, None);
        assert_eq!(
            board.get("task-old")?.map(|task| task.task_id),
            Some("task-old".into())
        );
        let usage = board.usage("task-old")?;
        assert_eq!(usage.requests, 1);
        assert_eq!(usage.tokens, Some(42));
        assert_eq!(usage.costs.get("EUR"), Some(&13));
    }
    assert_eq!(std::fs::read(&legacy)?, before, "cold read must not write");
    assert_eq!(version(&Connection::open(&legacy)?)?, 0);

    let empty = dir.path().join("empty.db");
    std::fs::write(&empty, [])?;
    {
        let board = Blackboard::read_snapshot(&empty)?;
        assert!(board.list()?.is_empty());
        assert!(board.get("missing")?.is_none());
    }
    assert_eq!(std::fs::metadata(&empty)?.len(), 0);

    let garbage = dir.path().join("garbage.db");
    Connection::open(&garbage)?
        .execute_batch("CREATE TABLE tasks(garbage TEXT); INSERT INTO tasks VALUES('row');")?;
    let garbage_bytes = std::fs::read(&garbage)?;
    assert!(Blackboard::read_snapshot(&garbage).is_err());
    assert_eq!(std::fs::read(&garbage)?, garbage_bytes);

    let view = dir.path().join("view.db");
    Connection::open(&view)?.execute_batch("CREATE VIEW goals AS SELECT 'x' AS broken;")?;
    let view_bytes = std::fs::read(&view)?;
    assert!(Blackboard::read_snapshot(&view).is_err());
    assert_eq!(std::fs::read(&view)?, view_bytes);
    assert_eq!(version(&Connection::open(&view)?)?, 0);
    Ok(())
}

#[test]
fn worktree_tasks_open_rejects_case_alias_dual_zone_without_upgrade() -> Test {
    let variants = [
        ".harness/blackboard.db",
        ".lockbay/blackboard.db",
        ".harness/../.lockbay/blackboard.db",
        ".HARNESS/blackboard.db",
        ".lockbay/BLACKBOARD.DB",
    ];
    for variant in variants {
        let dir = tempfile::tempdir()?;
        let p = dir.path().join(".harness/blackboard.db");
        let q = dir.path().join(".lockbay/blackboard.db");
        for f in [&p, &q] {
            std::fs::create_dir_all(f.parent().ok_or("parent")?)?;
            std::fs::write(f, [])?;
        }
        let target = dir.path().join(variant);
        if !target.exists() {
            continue;
        }
        assert!(
            lockbay_store::WorktreeTasks::open(&target).is_err(),
            "{variant} must be rejected"
        );
        let h = Connection::open(&p)?;
        let l = Connection::open(&q)?;
        assert_eq!(version(&h)?, 0);
        assert_eq!(version(&l)?, 0);
    }
    Ok(())
}

const V1_METER_DDL: &str = "
DROP TABLE process_meter_requests;
CREATE TABLE process_meter_requests (
    request_id TEXT PRIMARY KEY,
    goal_id TEXT NOT NULL REFERENCES goals(goal_id) ON DELETE CASCADE,
    process_id TEXT NOT NULL REFERENCES processes(process_id) ON DELETE CASCADE,
    tokens INTEGER CHECK(tokens >= 0),
    currency TEXT,
    minor INTEGER CHECK(minor >= 0),
    CHECK((currency IS NULL) = (minor IS NULL))
) STRICT;
CREATE INDEX idx_proc_meter_goal ON process_meter_requests(goal_id);
CREATE INDEX idx_proc_meter_proc ON process_meter_requests(process_id);";

fn seed_goal_process(board: &mut Blackboard, goal: &str, process: &str) -> Test {
    use lockbay_core::{CapMask, ContextMode, IsolationMode, PermissionMode, ProcessKind};
    use lockbay_store::usage::Limits;
    use lockbay_store::{NewGoal, NewProcess};
    let goal_id: lockbay_core::GoalId = goal.parse()?;
    let process_id: lockbay_core::ProcessId = process.parse()?;
    board.create_goal(&NewGoal {
        goal_id: goal_id.clone(),
        workspace_id: "ws-1".into(),
        title: "title".into(),
        prompt: "prompt".into(),
        permission_mode: PermissionMode::Auto,
        isolation_mode: IsolationMode::Worktree,
        model_name: None,
        reasoning_effort: None,
        reference_dirs: vec![],
        usage_limits: Limits::default(),
    })?;
    board.create_process(&NewProcess {
        process_id,
        goal_id,
        parent_id: None,
        kind: ProcessKind::Root,
        isolation_mode: IsolationMode::Worktree,
        context_mode: ContextMode::Persistent,
        cap_mask: CapMask::for_kind(ProcessKind::Root),
        depth: 0,
        generation: 1,
        preset_id: "claude".into(),
        model_name: None,
        reasoning_effort: None,
        worktree_path: None,
    })?;
    Ok(())
}

type MeterSeed<'a> = (&'a str, Option<i64>, Option<&'a str>, Option<i64>);

fn downgrade_meter_to_v1(path: &std::path::Path, rows: &[MeterSeed<'_>]) -> Test {
    let conn = Connection::open(path)?;
    conn.execute_batch(V1_METER_DDL)?;
    for (request_id, tokens, currency, minor) in rows {
        conn.execute(
            "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,minor) \
             VALUES(?1,'goal-v1','proc-v1',?2,?3,?4);",
            rusqlite::params![request_id, tokens, currency, minor],
        )?;
    }
    conn.pragma_update(None, "user_version", 1)?;
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    let mode: String = conn.query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))?;
    assert_eq!(mode, "delete");
    Ok(())
}

fn meter_columns(path: &std::path::Path) -> Result<Vec<String>, Box<dyn Error>> {
    let conn = Connection::open(path)?;
    let mut stmt =
        conn.prepare("SELECT name FROM pragma_table_info('process_meter_requests') ORDER BY cid;")?;
    let columns = stmt
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok(columns)
}

#[test]
fn fresh_v2_schema_enforces_precision_and_settled_invariants() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("v2.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    let conn = Connection::open(&path)?;
    assert_eq!(version(&conn)?, 4);
    let columns = meter_columns(&path)?;
    assert_eq!(
        columns,
        vec![
            "request_id",
            "goal_id",
            "process_id",
            "tokens",
            "currency",
            "minor",
            "tokens_precision",
            "cost_precision",
            "settled"
        ]
    );
    let ddl: String = conn.query_row(
        "SELECT sql FROM sqlite_master WHERE name='process_meter_requests';",
        [],
        |row| row.get(0),
    )?;
    for needle in ["tokens_precision", "cost_precision", "settled", "CHECK"] {
        assert!(ddl.contains(needle), "DDL missing {needle}");
    }
    conn.execute(
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,minor,\
         tokens_precision,cost_precision,settled) VALUES('zero','goal-v1','proc-v1',0,'USD',0,'exact','exact',1);",
        [],
    )?;
    conn.execute(
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,settled) \
         VALUES('pending','goal-v1','proc-v1',0);",
        [],
    )?;
    let invalid = [
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens) \
         VALUES('bad1','goal-v1','proc-v1',5);",
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,tokens_precision) \
         VALUES('bad2','goal-v1','proc-v1',NULL,'exact');",
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,currency,minor,cost_precision) \
         VALUES('bad3','goal-v1','proc-v1',NULL,NULL,'exact');",
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,currency,cost_precision) \
         VALUES('bad4','goal-v1','proc-v1','USD','exact');",
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,currency,minor,cost_precision) \
         VALUES('bad5','goal-v1','proc-v1','USD',1,'missing');",
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,tokens_precision) \
         VALUES('bad6','goal-v1','proc-v1',-1,'exact');",
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,settled) \
         VALUES('bad7','goal-v1','proc-v1',2);",
    ];
    for sql in invalid {
        assert!(conn.execute(sql, []).is_err(), "must reject: {sql}");
    }
    Ok(())
}

#[test]
fn legacy_tasks_missing_four_columns_upgrades_to_v2() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("legacy-tasks.db");
    {
        let conn = Connection::open(&path)?;
        conn.execute_batch(
            "CREATE TABLE tasks (task_id TEXT PRIMARY KEY,title TEXT NOT NULL,prompt TEXT NOT NULL,\
             verify_cmd TEXT,depends_on TEXT NOT NULL DEFAULT '[]',status TEXT NOT NULL DEFAULT 'PENDING',\
             assigned_agent_id TEXT,worktree_id TEXT,worktree_path TEXT,base_commit TEXT,\
             attempt_count INTEGER NOT NULL DEFAULT 0,summary_result TEXT,created_at TEXT NOT NULL,\
             updated_at TEXT NOT NULL);
             INSERT INTO tasks(task_id,title,prompt,created_at,updated_at) \
             VALUES('legacy','x','y','2025','2025');",
        )?;
    }
    let before = snapshot_state(dir.path())?;
    {
        let board = Blackboard::read_snapshot(&path)?;
        assert_eq!(board.list()?[0].task_id, "legacy");
        let data = board.read_workspace_agent_os_snapshot("ws-1")?;
        let with_meta = board.read_workspace_agent_os_snapshot_with_meta("ws-1")?;
        assert_eq!(data, with_meta.data);
        assert!(with_meta.metas.is_empty());
        assert_eq!(data.workspace_id, "ws-1");
        assert_eq!(data.head.workspace_id, "ws-1");
        assert_eq!(data.head.epoch, "");
        assert_eq!((data.watermark(), data.head.pruned_through), (0, 0));
        assert!(data.goals.is_empty() && data.processes.is_empty());
        assert!(data.open_asks.is_empty() && data.verdicts.is_empty());
        assert!(board.read_workspace_agent_os_snapshot(" ").is_err());
    }
    assert_eq!(snapshot_state(dir.path())?, before);
    let board = Blackboard::new(&path)?;
    assert_eq!(version(&Connection::open(&path)?)?, 4);
    assert_eq!(
        board.get("legacy")?.map(|task| task.task_id),
        Some("legacy".into())
    );
    let conn = Connection::open(&path)?;
    let mut stmt = conn.prepare("SELECT name FROM pragma_table_info('tasks');")?;
    let columns: Vec<String> = stmt
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for added in [
        "snapshot_commit",
        "design_assets",
        "execution_ns",
        "verification_ns",
    ] {
        assert!(columns.iter().any(|name| name == added), "missing {added}");
    }
    assert!(
        meter_columns(&path)?
            .iter()
            .any(|name| name == "tokens_precision")
    );
    Ok(())
}

#[test]
fn v1_to_v2_backfills_precision_pending_and_preserves_readings() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("v1.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    downgrade_meter_to_v1(
        &path,
        &[
            ("exact-both", Some(10), Some("USD"), Some(5)),
            ("tokens-only", Some(0), None, None),
            ("cost-only", None, Some("EUR"), Some(0)),
            ("double-empty", None, None, None),
        ],
    )?;
    let board = Blackboard::new(&path)?;
    let conn = Connection::open(&path)?;
    assert_eq!(version(&conn)?, 4);
    for (request_id, tokens_precision, cost_precision, settled) in [
        ("exact-both", "exact", "exact", 1_i64),
        ("tokens-only", "exact", "missing", 1),
        ("cost-only", "missing", "exact", 1),
        ("double-empty", "missing", "missing", 0),
    ] {
        let stored: (String, String, i64) = conn.query_row(
            "SELECT tokens_precision,cost_precision,settled FROM process_meter_requests \
             WHERE request_id=?1;",
            [request_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        assert_eq!(
            stored,
            (tokens_precision.into(), cost_precision.into(), settled),
            "backfill mismatch for {request_id}"
        );
    }
    let goal: lockbay_core::GoalId = "goal-v1".parse()?;
    let report = board.goal_usage_report(&goal)?;
    report.validate()?;
    assert_eq!(report.requests, 3);
    assert_eq!(report.pending, 1);
    assert_eq!(report.estimated_tokens_count, 0);
    assert_eq!(report.estimated_cost_count, 0);
    assert_eq!(report.missing_tokens, 1);
    assert_eq!(report.missing_cost, 1);
    assert_eq!(report.tokens, Some(10));
    assert_eq!(report.costs.get("USD"), Some(&5));
    assert_eq!(report.costs.get("EUR"), Some(&0));
    let counts = report.counts();
    assert_eq!(counts.exact_tokens_count(), Some(2));
    assert_eq!(counts.exact_cost_count(), Some(2));
    let legacy = board.goal_usage(&goal)?;
    assert_eq!(legacy.requests, 4);
    assert_eq!(legacy.tokens, Some(10));
    assert_eq!(legacy.missing_tokens, 2);
    assert_eq!(legacy.missing_cost, 2);
    Ok(())
}

#[test]
fn future_v5_version_is_rejected_without_wal_or_rewrite() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("future.db");
    drop(Blackboard::new(&path)?);
    {
        let conn = Connection::open(&path)?;
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        let mode: String = conn.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
        assert_eq!(mode, "delete");
        conn.pragma_update(None, "user_version", 5)?;
    }
    let before = std::fs::read(&path)?;
    assert!(Blackboard::read_snapshot(&path).is_err());
    assert!(Blackboard::new(&path).is_err());
    assert_eq!(
        std::fs::read(&path)?,
        before,
        "future version must not rewrite"
    );
    let names: Vec<String> = std::fs::read_dir(dir.path())?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<Result<_, std::io::Error>>()?;
    assert_eq!(
        names,
        vec!["future.db"],
        "future version must not create WAL"
    );
    let conn = Connection::open(&path)?;
    let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    assert_eq!(mode, "delete");
    assert_eq!(version(&conn)?, 5);
    Ok(())
}

#[test]
fn readonly_v1_projection_does_not_upgrade_or_write() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ro-v1.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    downgrade_meter_to_v1(
        &path,
        &[
            ("exact-both", Some(10), Some("USD"), Some(5)),
            ("tokens-only", Some(0), None, None),
            ("cost-only", None, Some("EUR"), Some(0)),
            ("double-empty", None, None, None),
        ],
    )?;
    let before = std::fs::read(&path)?;
    {
        let snapshot = Blackboard::read_snapshot(&path)?;
        let goal: lockbay_core::GoalId = "goal-v1".parse()?;
        let report = snapshot.goal_usage_report(&goal)?;
        report.validate()?;
        assert_eq!(report.requests, 3);
        assert_eq!(report.pending, 1);
        assert_eq!(report.missing_tokens, 1);
        assert_eq!(report.missing_cost, 1);
        assert_eq!(report.tokens, Some(10));
        assert_eq!(report.costs.get("USD"), Some(&5));
        assert_eq!(report.costs.get("EUR"), Some(&0));
        let by_process = snapshot.goal_usage_report_by_process(&goal)?;
        let process: lockbay_core::ProcessId = "proc-v1".parse()?;
        assert_eq!(
            by_process.get("proc-v1"),
            Some(&snapshot.process_usage_report(&process)?)
        );
        let legacy = snapshot.goal_usage(&goal)?;
        assert_eq!(legacy.requests, 4);
    }
    assert_eq!(std::fs::read(&path)?, before);
    assert_eq!(version(&Connection::open(&path)?)?, 1);
    let columns = meter_columns(&path)?;
    assert_eq!(columns.len(), 6);
    assert!(!columns.iter().any(|name| name == "tokens_precision"));
    Ok(())
}

#[test]
fn v1_collision_preserves_unrelated_tables_during_upgrade() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("collision.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    downgrade_meter_to_v1(&path, &[("kept", Some(42), Some("EUR"), Some(13))])?;
    {
        let conn = Connection::open(&path)?;
        conn.execute_batch(
            "CREATE TABLE process_meter_requests_v1(label TEXT); \
             INSERT INTO process_meter_requests_v1 VALUES('preserve'); \
             CREATE TABLE __lockbay_mig_v2_pmr_0(keep TEXT); \
             INSERT INTO __lockbay_mig_v2_pmr_0 VALUES('keep0');",
        )?;
    }
    let board = Blackboard::new(&path)?;
    let conn = Connection::open(&path)?;
    assert_eq!(version(&conn)?, 4);
    let preserved: String =
        conn.query_row("SELECT label FROM process_meter_requests_v1;", [], |r| {
            r.get(0)
        })?;
    assert_eq!(preserved, "preserve");
    let keep0: String =
        conn.query_row("SELECT keep FROM __lockbay_mig_v2_pmr_0;", [], |r| r.get(0))?;
    assert_eq!(keep0, "keep0");
    let migrated: (String, String, i64) = conn.query_row(
        "SELECT tokens_precision,cost_precision,settled FROM process_meter_requests \
         WHERE request_id='kept';",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    assert_eq!(migrated, ("exact".into(), "exact".into(), 1));
    let goal: lockbay_core::GoalId = "goal-v1".parse()?;
    let report = board.goal_usage_report(&goal)?;
    assert_eq!(report.requests, 1);
    assert_eq!(report.tokens, Some(42));
    assert_eq!(report.costs.get("EUR"), Some(&13));
    Ok(())
}

fn tamper_meter_ddl(path: &std::path::Path, tamper: impl FnOnce(&str) -> String) -> Test {
    let conn = Connection::open(path)?;
    let ddl: String = conn.query_row(
        "SELECT sql FROM sqlite_schema WHERE name='process_meter_requests';",
        [],
        |row| row.get(0),
    )?;
    let changed = tamper(&ddl);
    assert_ne!(changed, ddl, "tamper must alter DDL");
    conn.execute_batch("DROP TABLE process_meter_requests;")?;
    conn.execute_batch(&changed)?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_proc_meter_goal ON process_meter_requests(goal_id); \
         CREATE INDEX IF NOT EXISTS idx_proc_meter_proc ON process_meter_requests(process_id);",
    )?;
    Ok(())
}

#[test]
fn v2_meter_structure_and_check_constraints_are_validated_on_open() -> Test {
    let tampers: Vec<(&str, DdlTamper)> = vec![
        ("check_settled", |ddl| {
            ddl.replace("CHECK(settled IN (0, 1))", "CHECK(settled IN (0, 1, 2))")
        }),
        ("check_precision", |ddl| {
            ddl.replace(
                "CHECK(tokens_precision IN ('exact','estimated','missing'))",
                "CHECK(tokens_precision IN ('exact','estimated','missing','other'))",
            )
        }),
        ("check_tokens", |ddl| {
            ddl.replace("CHECK(tokens >= 0)", "CHECK(tokens >= -1)")
        }),
        ("check_pair", |ddl| {
            ddl.replace(
                "CHECK((currency IS NULL) = (minor IS NULL))",
                "CHECK(1 = 1)",
            )
        }),
        ("strict", |ddl| ddl.replace(") STRICT", ")")),
        ("foreign_key", |ddl| {
            ddl.replacen("REFERENCES goals(goal_id) ON DELETE CASCADE", "", 1)
        }),
    ];
    for (name, tamper) in tampers {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_meter_ddl(&path, tamper)?;
        let reader = Blackboard::read_snapshot(&path).is_err();
        let writer = Blackboard::new(&path).is_err();
        assert!(reader, "{name} must be rejected by reader");
        assert!(writer, "{name} must be rejected by writer");
    }
    let shaped = [
        (
            "view",
            "ALTER TABLE process_meter_requests RENAME TO src; \
             CREATE VIEW process_meter_requests AS SELECT * FROM src;",
        ),
        (
            "column",
            "ALTER TABLE process_meter_requests RENAME COLUMN settled TO settled_bad;",
        ),
    ];
    for (name, sql) in shaped {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        Connection::open(&path)?.execute_batch(sql)?;
        assert!(Blackboard::read_snapshot(&path).is_err(), "{name} reader");
        assert!(Blackboard::new(&path).is_err(), "{name} writer");
    }
    Ok(())
}

#[test]
fn v2_reformatted_equivalent_ddl_is_accepted() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("reformatted.db");
    drop(Blackboard::new(&path)?);
    {
        let conn = Connection::open(&path)?;
        conn.execute_batch(
            "DROP TABLE process_meter_requests;
             create  table  process_meter_requests(
               request_id   TEXT  primary key,
               goal_id      TEXT  not null references goals(goal_id) on delete cascade,
               process_id   TEXT  not null references processes(process_id) on delete cascade,
               tokens       integer check(tokens>=0),
               currency     text,
               minor        integer check(minor>=0),
               tokens_precision text not null default 'missing'
                   check(tokens_precision in ('exact','estimated','missing')),
               cost_precision   text not null default 'missing'
                   check(cost_precision in ('exact','estimated','missing')),
               settled      integer not null default 1 check(settled in (0,1)),
               check((tokens_precision='missing')=(tokens is null)),
               check((cost_precision='missing')=(currency is null and minor is null)),
               check((currency is null)=(minor is null))
             )   strict;
             CREATE INDEX idx_proc_meter_goal ON process_meter_requests(goal_id);
             CREATE INDEX idx_proc_meter_proc ON process_meter_requests(process_id);",
        )?;
    }
    assert!(Blackboard::read_snapshot(&path).is_ok());
    assert!(Blackboard::new(&path).is_ok());
    Ok(())
}

#[test]
fn v2_equivalent_identifier_case_grouping_and_comments_are_accepted() -> Test {
    let variants: Vec<(&str, DdlTamper)> = vec![
        ("upper_identifier", |ddl| ddl.replace("settled", "SETTLED")),
        ("check_grouping", |ddl| {
            ddl.replace("CHECK(settled IN (0, 1))", "CHECK((settled IN (0, 1)))")
        }),
        ("check_comment_case_brackets", |ddl| {
            ddl.replace(
                "CHECK(settled IN (0, 1))",
                "cHeCk( /* allowed */ [settled] IN (0,1))",
            )
        }),
    ];
    for (name, tamper) in variants {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_meter_ddl(&path, tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_ok(), "{name} reader");
        assert!(Blackboard::new(&path).is_ok(), "{name} writer");
    }
    Ok(())
}

#[test]
fn v2_meter_ddl_rejects_bad_constraints_grouping_and_literal_case() -> Test {
    let tampers: Vec<(&str, DdlTamper)> = vec![
        ("strict", |ddl| ddl.replace(") STRICT", ")")),
        ("set_null", |ddl| {
            ddl.replacen("ON DELETE CASCADE", "ON DELETE SET NULL", 1)
        }),
        ("comment_camouflage", |ddl| {
            ddl.replace(
                "CHECK(settled IN (0, 1))",
                "CHECK(1) /* CHECK(settled IN (0, 1)) */",
            )
        }),
        ("literal_case", |ddl| ddl.replace("'exact'", "'EXACT'")),
        ("grouped_range", |ddl| {
            ddl.replace("CHECK(settled IN (0, 1))", "CHECK((settled IN (0, 1, 2)))")
        }),
    ];
    for (name, tamper) in tampers {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_meter_ddl(&path, tamper)?;
        assert!(
            Blackboard::read_snapshot(&path).is_err(),
            "{name} must be rejected by reader"
        );
        assert!(
            Blackboard::new(&path).is_err(),
            "{name} must be rejected by writer"
        );
    }
    Ok(())
}

#[test]
fn v2_upper_table_name_and_nested_check_grouping_are_accepted() -> Test {
    let variants: Vec<(&str, DdlTamper)> = vec![
        ("upper_table", |ddl| {
            ddl.replace("process_meter_requests", "PROCESS_METER_REQUESTS")
        }),
        ("nested_check_grouping", |ddl| {
            ddl.replace("CHECK(settled IN (0, 1))", "CHECK((((settled IN (0, 1)))))")
        }),
        ("upper_table_nested_check", |ddl| {
            ddl.replace("process_meter_requests", "PROCESS_METER_REQUESTS")
                .replace("CHECK(settled IN (0, 1))", "CHECK((((settled IN (0, 1)))))")
        }),
    ];
    for (name, tamper) in variants {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_meter_ddl(&path, tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_ok(), "{name} reader");
        assert!(Blackboard::new(&path).is_ok(), "{name} writer");
    }
    Ok(())
}

#[test]
fn v2_upper_table_rejects_bad_nested_check_and_view_masquerade() -> Test {
    let tampers: Vec<(&str, DdlTamper)> = vec![
        ("upper_table_bad_nested_check", |ddl| {
            ddl.replace("process_meter_requests", "PROCESS_METER_REQUESTS")
                .replace(
                    "CHECK(settled IN (0, 1))",
                    "CHECK((((settled IN (0, 1, 2)))))",
                )
        }),
        ("upper_table_literal_case", |ddl| {
            ddl.replace("process_meter_requests", "PROCESS_METER_REQUESTS")
                .replace("'exact'", "'EXACT'")
        }),
    ];
    for (name, tamper) in tampers {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_meter_ddl(&path, tamper)?;
        assert!(
            Blackboard::read_snapshot(&path).is_err(),
            "{name} must be rejected by reader"
        );
        assert!(
            Blackboard::new(&path).is_err(),
            "{name} must be rejected by writer"
        );
    }
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("upper-view.db");
    drop(Blackboard::new(&path)?);
    Connection::open(&path)?.execute_batch(
        "ALTER TABLE process_meter_requests RENAME TO meter_src; \
         CREATE VIEW PROCESS_METER_REQUESTS AS SELECT * FROM meter_src;",
    )?;
    assert!(
        Blackboard::read_snapshot(&path).is_err(),
        "upper view must be rejected by reader"
    );
    assert!(
        Blackboard::new(&path).is_err(),
        "upper view must be rejected by writer"
    );
    Ok(())
}

#[test]
fn wal_cold_snapshot_is_isolated_and_preserves_source() -> Test {
    for v in [0, 1] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("cold.db");
        let mut board = Blackboard::new(&path)?;
        seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
        drop(board);
        downgrade_meter_to_v1(
            &path,
            &[("t", Some(9), None, None), ("p", None, None, None)],
        )?;
        {
            let conn = Connection::open(&path)?;
            conn.pragma_update(None, "user_version", v)?;
            conn.execute_batch("PRAGMA journal_mode=WAL;")?;
        }
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 1, "v{v} cold dir");
        let before = std::fs::read(&path)?;
        {
            let snapshot = Blackboard::read_snapshot(&path)?;
            let goal: lockbay_core::GoalId = "goal-v1".parse()?;
            let report = snapshot.goal_usage_report(&goal)?;
            assert_eq!(
                (
                    report.requests,
                    report.pending,
                    report.missing_cost,
                    report.tokens
                ),
                (1, 1, 1, Some(9)),
                "v{v} projection"
            );
        }
        let files: Vec<std::ffi::OsString> = std::fs::read_dir(dir.path())?
            .map(|entry| entry.map(|e| e.file_name()))
            .collect::<Result<_, _>>()?;
        assert_eq!(files, vec![std::ffi::OsString::from("cold.db")], "v{v}");
        assert_eq!(std::fs::read(&path)?, before, "v{v} main db bytes");
    }
    Ok(())
}

fn snapshot_state(root: &std::path::Path) -> Result<DirSnapshot, Box<dyn Error>> {
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        entries.push((
            entry.file_name().to_string_lossy().into_owned(),
            std::fs::read(entry.path())?,
        ));
    }
    entries.sort();
    Ok(entries)
}

#[test]
fn wal_snapshot_reads_uncheckpointed_wal_without_touching_source() -> Test {
    let source = tempfile::tempdir()?;
    let path = source.path().join("live.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    let conn = Connection::open(&path)?;
    conn.pragma_update(None, "wal_autocheckpoint", 0)?;
    conn.execute(
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,minor,\
         tokens_precision,cost_precision,settled) VALUES('live','goal-v1','proc-v1',77,'USD',3,'exact','exact',1);",
        [],
    )?;
    let wal = source.path().join("live.db-wal");
    assert!(std::fs::metadata(&wal)?.len() > 0, "WAL must hold data");
    assert!(
        source.path().join("live.db-shm").exists(),
        "live shm must exist"
    );

    // 孤立 -wal（无 -shm）：隔离副本读取，源目录零旁文件、零字节变化。
    let orphan = tempfile::tempdir()?;
    let orphan_path = orphan.path().join("orphan.db");
    std::fs::copy(&path, &orphan_path)?;
    std::fs::copy(&wal, orphan.path().join("orphan.db-wal"))?;
    let orphan_before = snapshot_state(orphan.path())?;
    assert_eq!(
        orphan_before
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        vec!["orphan.db", "orphan.db-wal"]
    );
    {
        let board = Blackboard::read_snapshot(&orphan_path)?;
        let goal: lockbay_core::GoalId = "goal-v1".parse()?;
        let report = board.goal_usage_report(&goal)?;
        assert_eq!(
            (report.requests, report.tokens, report.costs.get("USD")),
            (1, Some(77), Some(&3))
        );
    }
    assert_eq!(
        snapshot_state(orphan.path())?,
        orphan_before,
        "orphan wal snapshot must not touch source directory"
    );

    // 活跃 -wal + -shm：直接原生只读快照，读取未检查点数据且不改写主库与 -wal。
    let main_before = std::fs::read(&path)?;
    let wal_before = std::fs::read(&wal)?;
    {
        let board = Blackboard::read_snapshot(&path)?;
        let goal: lockbay_core::GoalId = "goal-v1".parse()?;
        let report = board.goal_usage_report(&goal)?;
        assert_eq!(
            (report.requests, report.tokens, report.costs.get("USD")),
            (1, Some(77), Some(&3))
        );
    }
    assert_eq!(
        std::fs::read(&path)?,
        main_before,
        "main db bytes must stay unchanged"
    );
    assert_eq!(
        std::fs::read(&wal)?,
        wal_before,
        "wal bytes must stay unchanged"
    );
    let live_names: Vec<String> = snapshot_state(source.path())?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(
        live_names,
        vec!["live.db", "live.db-shm", "live.db-wal"],
        "live snapshot must not create side files"
    );
    drop(conn);
    Ok(())
}

#[test]
fn invalid_database_summary_hides_source() -> Test {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("private-token.db");
    std::fs::write(&path, b"invalid database bytes")?;
    let Err(error) = Blackboard::read_snapshot(&path) else {
        panic!("corrupt database accepted")
    };
    let summary = error.safe_summary();
    assert_eq!(summary.kind, "sql");
    assert!(!format!("{summary:?}").contains("private-token"));
    Ok(())
}

#[test]
fn short_wal_connections_preserve_committed_lower_bound() -> Test {
    const LAST: u64 = 48;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("short.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    let read = || -> Result<u64, Box<dyn std::error::Error>> {
        let snapshot = Blackboard::read_snapshot(&path)?;
        Ok(snapshot.goal_usage_report(&"goal-v1".parse()?)?.requests as u64)
    };
    std::thread::scope(|scope| -> Test {
        let (committed, lower_bound) = std::sync::mpsc::sync_channel(0);
        let db = &path;
        let writer=scope.spawn(move || -> Result<(),Box<dyn std::error::Error+Send+Sync>> {
            for n in 1..=LAST {
                let conn=Connection::open(db)?;
                conn.pragma_update(None,"wal_autocheckpoint",0)?;
                conn.execute("INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,minor,tokens_precision,cost_precision,settled) VALUES(?1,'goal-v1','proc-v1',1,'USD',1,'exact','exact',1)",[format!("short-{n}")])?;
                committed.send(n)?;
                drop(conn);
            }
            Ok(())
        });
        for n in lower_bound {
            let seen = read()?;
            assert!(seen >= n, "read {seen} before committed lower bound {n}");
        }
        writer
            .join()
            .map_err(|_| "writer panicked")?
            .map_err(|e| e.to_string())?;
        assert_eq!(read()?, LAST);
        Ok(())
    })
}

#[test]
fn wal_read_snapshot_survives_concurrent_writes_and_checkpoints() -> Test {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("live.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| -> Test {
        let writer = scope.spawn(|| -> Result<(), String> {
            let conn = Connection::open(&path).map_err(|e| e.to_string())?;
            conn.pragma_update(None, "wal_autocheckpoint", 0)
                .map_err(|e| e.to_string())?;
            conn.busy_timeout(Duration::from_secs(5))
                .map_err(|e| e.to_string())?;
            for i in 0..200_i64 {
                conn.execute(
                    "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,\
                     currency,minor,tokens_precision,cost_precision,settled) \
                     VALUES(?1,'goal-v1','proc-v1',?2,'USD',1,'exact','exact',1);",
                    rusqlite::params![format!("req-{i}"), i % 97],
                )
                .map_err(|e| e.to_string())?;
                let sql = match i % 5 {
                    0 => "PRAGMA wal_checkpoint(TRUNCATE);",
                    1 | 2 => "PRAGMA wal_checkpoint(PASSIVE);",
                    _ => continue,
                };
                let _: (i64, i64, i64) = conn
                    .query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .map_err(|e| e.to_string())?;
            }
            Ok(())
        });
        let readers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| -> Vec<String> {
                    let mut failures = Vec::new();
                    while !done.load(Ordering::Relaxed) {
                        let result = (|| -> Result<(), String> {
                            let snapshot =
                                Blackboard::read_snapshot(&path).map_err(|e| e.to_string())?;
                            let goal = "goal-v1"
                                .parse::<lockbay_core::GoalId>()
                                .map_err(|e| e.to_string())?;
                            let report = snapshot
                                .goal_usage_report(&goal)
                                .map_err(|e| e.to_string())?;
                            report.validate().map_err(|e| e.to_string())?;
                            snapshot.list().map_err(|e| e.to_string())?;
                            Ok(())
                        })();
                        if let Err(err) = result {
                            failures.push(err);
                        }
                    }
                    failures
                })
            })
            .collect();
        let writer_result = writer.join().map_err(|_| "writer thread panicked")?;
        done.store(true, Ordering::Relaxed);
        let mut failures = Vec::new();
        for reader in readers {
            failures.extend(reader.join().map_err(|_| "reader thread panicked")?);
        }
        assert!(
            failures.is_empty(),
            "snapshot failures ({}): {:?}",
            failures.len(),
            &failures[..failures.len().min(3)]
        );
        writer_result?;
        Ok(())
    })?;
    Ok(())
}

const PROCESSES_V2_DDL: &str = "
CREATE TABLE processes_v2 (
    process_id TEXT PRIMARY KEY,
    goal_id TEXT NOT NULL REFERENCES goals(goal_id) ON DELETE CASCADE,
    parent_id TEXT REFERENCES processes(process_id) ON DELETE RESTRICT,
    kind TEXT NOT NULL CHECK(kind IN ('root','worker','probe','reviewer')),
    state TEXT NOT NULL CHECK(state IN (
        'STARTING','RUNNING','PAUSED','WAITING_APPROVAL','WAITING_INPUT',
        'COMPLETED','FAILED','CANCELLED','REAPED'
    )),
    isolation_mode TEXT NOT NULL CHECK(isolation_mode IN (
        'shared_read_only','shared_read_write','worktree'
    )),
    context_mode TEXT NOT NULL CHECK(context_mode IN (
        'persistent','inherit','fresh'
    )),
    cap_mask INTEGER NOT NULL CHECK(cap_mask >= 0),
    depth INTEGER NOT NULL CHECK(depth >= 0),
    generation INTEGER NOT NULL CHECK(generation >= 1),
    preset_id TEXT NOT NULL,
    model_name TEXT,
    reasoning_effort TEXT,
    worktree_path TEXT,
    snapshot_commit TEXT,
    exit_summary TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK(kind != 'probe' OR worktree_path IS NULL),
    CHECK(kind != 'reviewer' OR context_mode = 'fresh')
) STRICT";

/// 将刚创建的 v3 库降级为真实 v2 结构（移除 v3 表与 `processes.active_exec_seq`）。
fn downgrade_v3_to_v2(path: &std::path::Path) -> Test {
    let conn = Connection::open(path)?;
    conn.execute_batch("PRAGMA foreign_keys=OFF;")?;
    conn.execute_batch(PROCESSES_V2_DDL)?;
    conn.execute_batch(
        "INSERT INTO processes_v2(process_id,goal_id,parent_id,kind,state,isolation_mode,\
         context_mode,cap_mask,depth,generation,preset_id,model_name,reasoning_effort,\
         worktree_path,snapshot_commit,exit_summary,created_at,updated_at) \
         SELECT process_id,goal_id,parent_id,kind,state,isolation_mode,context_mode,cap_mask,\
         depth,generation,preset_id,model_name,reasoning_effort,worktree_path,snapshot_commit,\
         exit_summary,created_at,updated_at FROM processes; \
         DROP TABLE processes; \
         ALTER TABLE processes_v2 RENAME TO processes; \
         CREATE INDEX idx_processes_goal ON processes(goal_id, depth, created_at); \
         CREATE INDEX idx_processes_parent ON processes(parent_id); \
         DROP TABLE worktree_records; \
         DROP TABLE process_execs; \
         DROP TABLE workspace_events; \
         DROP TABLE workspace_event_heads;",
    )?;
    conn.pragma_update(None, "user_version", 2)?;
    Ok(())
}

type MeterSnapshot = Vec<(
    String,
    Option<i64>,
    Option<String>,
    Option<i64>,
    String,
    String,
    i64,
)>;

fn meter_snapshot(path: &std::path::Path) -> Result<MeterSnapshot, Box<dyn Error>> {
    let conn = Connection::open(path)?;
    let mut stmt = conn.prepare(
        "SELECT request_id,tokens,currency,minor,tokens_precision,cost_precision,settled \
         FROM process_meter_requests ORDER BY request_id;",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn make_cold_legacy_db(path: &std::path::Path, ver: i32) -> Test {
    let mut board = Blackboard::new(path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    downgrade_v3_to_v2(path)?;
    let conn = Connection::open(path)?;
    conn.execute_batch(
        "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,minor,\
         tokens_precision,cost_precision,settled) \
         VALUES('cold','goal-v1','proc-v1',42,'USD',7,'exact','exact',1);",
    )?;
    conn.pragma_update(None, "user_version", ver)?;
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    let mode: String = conn.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
    assert_eq!(mode, "delete");
    Ok(())
}

#[test]
fn v2_to_v3_upgrade_preserves_all_data_and_meter_table() -> Test {
    use lockbay_store::{NewTask, WorktreeRecord};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("v2-upgrade.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    board.create(&NewTask {
        task_id: "task-1".into(),
        title: "title".into(),
        prompt: "prompt".into(),
        design_assets: None,
        verify_cmd: Some("echo ok".into()),
        depends_on: vec![],
    })?;
    drop(board);
    {
        let conn = Connection::open(&path)?;
        conn.execute_batch(
            "INSERT INTO process_meter_requests(request_id,goal_id,process_id,tokens,currency,\
             minor,tokens_precision,cost_precision,settled) \
             VALUES('r-exact','goal-v1','proc-v1',10,'USD',5,'exact','exact',1); \
             INSERT INTO process_meter_requests(request_id,goal_id,process_id,settled) \
             VALUES('r-missing','goal-v1','proc-v1',0);",
        )?;
    }
    let meter_ddl_before: String = Connection::open(&path)?.query_row(
        "SELECT sql FROM sqlite_schema WHERE name='process_meter_requests';",
        [],
        |row| row.get(0),
    )?;
    let meter_before = meter_snapshot(&path)?;
    let conn = Connection::open(&path)?;
    let task_before: (String, String, String, Option<String>) = conn.query_row(
        "SELECT task_id,title,prompt,verify_cmd FROM tasks WHERE task_id='task-1';",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let process_before: (String, String, i64, String) = conn.query_row(
        "SELECT process_id,goal_id,generation,state FROM processes WHERE process_id='proc-v1';",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    drop(conn);
    downgrade_v3_to_v2(&path)?;
    {
        let conn = Connection::open(&path)?;
        assert_eq!(version(&conn)?, 2);
        let active: i64 = conn.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('processes') WHERE name='active_exec_seq';",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(active, 0, "v2 fixture must not carry active_exec_seq");
    }
    let board = Blackboard::new(&path)?;
    let conn = Connection::open(&path)?;
    assert_eq!(version(&conn)?, 4);
    let active: i64 = conn.query_row(
        "SELECT COUNT(*) FROM pragma_table_info('processes') WHERE name='active_exec_seq';",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(active, 1);
    let active_value: Option<i64> = conn.query_row(
        "SELECT active_exec_seq FROM processes WHERE process_id='proc-v1';",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(active_value, None);
    let v3_tables: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' \
         AND name IN ('worktree_records','process_execs');",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(v3_tables, 2);
    let meter_ddl_after: String = conn.query_row(
        "SELECT sql FROM sqlite_schema WHERE name='process_meter_requests';",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(meter_ddl_after, meter_ddl_before);
    assert_eq!(meter_snapshot(&path)?, meter_before);
    let task_after: (String, String, String, Option<String>) = conn.query_row(
        "SELECT task_id,title,prompt,verify_cmd FROM tasks WHERE task_id='task-1';",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    assert_eq!(task_after, task_before);
    let process_after: (String, String, i64, String) = conn.query_row(
        "SELECT process_id,goal_id,generation,state FROM processes WHERE process_id='proc-v1';",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    assert_eq!(process_after, process_before);
    assert_eq!(
        board.list_worktree_records("ws-1")?,
        Vec::<WorktreeRecord>::new()
    );
    assert!(board.list_unreconciled_process_execs()?.is_empty());
    Ok(())
}

#[test]
fn cold_v0_v1_v2_snapshots_project_v3_tables_without_rewrite() -> Test {
    use lockbay_store::{ExecRecordKey, NewProcessExec, NewWorktreeRecord, WorktreeRecordState};
    for ver in [0, 1, 2] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("cold.db");
        make_cold_legacy_db(&path, ver)?;
        let before = std::fs::read(&path)?;
        let names_before: Vec<String> = std::fs::read_dir(dir.path())?
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect::<Result<_, std::io::Error>>()?;
        assert_eq!(names_before, vec!["cold.db"], "v{ver} cold fixture");
        {
            let snapshot = Blackboard::read_snapshot(&path)?;
            let goal: lockbay_core::GoalId = "goal-v1".parse()?;
            let report = snapshot.goal_usage_report(&goal)?;
            assert_eq!(
                (report.requests, report.tokens),
                (1, Some(42)),
                "v{ver} meter projection"
            );
            assert!(snapshot.list_worktree_records("ws-1")?.is_empty(), "v{ver}");
            assert!(snapshot.get_worktree_record("ws-1", "wt-1")?.is_none());
            assert!(
                snapshot
                    .find_worktree_records_by_process("ws-1", "proc-v1")?
                    .is_empty()
            );
            assert!(
                snapshot
                    .list_expired_retained_worktrees("ws-1", "2030-01-01T00:00:00Z")?
                    .is_empty()
            );
            let key = ExecRecordKey {
                process_id: "proc-v1".into(),
                generation: 1,
                exec_seq: 1,
            };
            assert!(snapshot.get_process_exec(&key)?.is_none());
            assert!(snapshot.list_unreconciled_process_execs()?.is_empty());
            let new_rec = NewWorktreeRecord {
                workspace_id: "ws-1".into(),
                worktree_id: "wt-1".into(),
                process_id: Some("proc-v1".into()),
                goal_id: Some("goal-v1".into()),
                generation: Some(1),
                branch: "feat".into(),
                base_oid: None,
                snapshot_oid: None,
                state: WorktreeRecordState::Prepared,
                retained_at: None,
                expires_at: None,
                reason: None,
                operation_id: None,
                last_error: None,
                created_at: "2026-01-01T00:00:00Z".into(),
                updated_at: "2026-01-01T00:00:00Z".into(),
            };
            assert!(snapshot.insert_worktree_record(&new_rec).is_err());
            let new_exec = NewProcessExec {
                process_id: "proc-v1".into(),
                generation: 1,
                exec_seq: 1,
                instance_id: "inst-1".into(),
                created_at: "2026-01-01T00:00:00Z".into(),
                updated_at: "2026-01-01T00:00:00Z".into(),
            };
            assert!(snapshot.insert_process_exec_launching(&new_exec).is_err());
        }
        let names_after: Vec<String> = std::fs::read_dir(dir.path())?
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect::<Result<_, std::io::Error>>()?;
        assert_eq!(names_after, names_before, "v{ver} sidecars");
        assert_eq!(std::fs::read(&path)?, before, "v{ver} bytes");
        assert_eq!(version(&Connection::open(&path)?)?, ver, "v{ver} version");
    }
    Ok(())
}

fn tamper_v3_table(
    path: &std::path::Path,
    table: &str,
    index_sql: &str,
    tamper: impl FnOnce(&str) -> String,
) -> Test {
    let conn = Connection::open(path)?;
    let ddl: String = conn.query_row(
        "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?1;",
        [table],
        |row| row.get(0),
    )?;
    let changed = tamper(&ddl);
    assert_ne!(changed, ddl, "tamper must alter DDL for {table}");
    conn.execute_batch(&format!("DROP TABLE {table};"))?;
    conn.execute_batch(&changed)?;
    if !index_sql.is_empty() {
        conn.execute_batch(index_sql)?;
    }
    Ok(())
}

const WT_INDEX: &str =
    "CREATE INDEX idx_wt_records_state_exp ON worktree_records(workspace_id, state, expires_at);";
const PE_INDEX: &str = "CREATE INDEX idx_proc_execs_state ON process_execs(state, process_id);";

#[test]
fn v3_records_schema_rejects_tamper_relaxation_views_and_index_drift() -> Test {
    type Tamper = fn(&str) -> String;
    let wt_tampers: Vec<(&str, Tamper)> = vec![
        ("wt_strict", |d| d.replace(") STRICT", ")")),
        ("wt_state_relax", |d| {
            d.replace("'prepared','running'", "'prepared','running','bogus'")
        }),
        ("wt_state_literal_case", |d| {
            d.replace("'prepared'", "'PREPARED'")
        }),
        ("wt_generation_check", |d| {
            d.replace("generation >= 1", "generation >= 0")
        }),
        ("wt_generation_null_ok", |d| {
            d.replace("generation IS NULL OR generation >= 1", "1 = 1")
        }),
        ("wt_revision_check", |d| {
            d.replace("revision >= 1", "revision >= 0")
        }),
        ("wt_pk_removed", |d| {
            d.replace("PRIMARY KEY (workspace_id, worktree_id)", "CHECK (1 = 1)")
        }),
        ("wt_fk_added", |d| {
            d.replace(
                "process_id   TEXT,",
                "process_id   TEXT REFERENCES processes(process_id),",
            )
        }),
    ];
    for (name, tamper) in wt_tampers {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_v3_table(&path, "worktree_records", WT_INDEX, tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_err(), "{name} reader");
        assert!(Blackboard::new(&path).is_err(), "{name} writer");
    }
    let pe_tampers: Vec<(&str, Tamper)> = vec![
        ("pe_strict", |d| d.replace(") STRICT", ")")),
        ("pe_state_relax", |d| {
            d.replace("'launching','active'", "'launching','active','bogus'")
        }),
        ("pe_state_literal_case", |d| {
            d.replace("'active'", "'ACTIVE'")
        }),
        ("pe_os_pid_check", |d| {
            d.replace("os_pid > 0", "os_pid >= 0")
        }),
        ("pe_pair_check", |d| {
            d.replace(
                "CHECK((os_pid IS NULL) = (pid_start_token IS NULL))",
                "CHECK(1 = 1)",
            )
        }),
        ("pe_generation_check", |d| {
            d.replace("generation >= 1", "generation >= 0")
        }),
        ("pe_exec_seq_check", |d| {
            d.replace("exec_seq >= 1", "exec_seq >= 0")
        }),
        ("pe_pk_removed", |d| {
            d.replace(
                "PRIMARY KEY (process_id, generation, exec_seq)",
                "CHECK (1 = 1)",
            )
        }),
    ];
    for (name, tamper) in pe_tampers {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_v3_table(&path, "process_execs", PE_INDEX, tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_err(), "{name} reader");
        assert!(Blackboard::new(&path).is_err(), "{name} writer");
    }
    let shaped = [
        (
            "wt_view",
            "ALTER TABLE worktree_records RENAME TO wt_src; \
             CREATE VIEW worktree_records AS SELECT * FROM wt_src;",
        ),
        (
            "wt_column",
            "ALTER TABLE worktree_records RENAME COLUMN last_error TO last_err;",
        ),
        (
            "pe_view",
            "ALTER TABLE process_execs RENAME TO pe_src; \
             CREATE VIEW process_execs AS SELECT * FROM pe_src;",
        ),
        (
            "pe_column",
            "ALTER TABLE process_execs RENAME COLUMN pid_start_token TO pid_token;",
        ),
    ];
    for (name, sql) in shaped {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        Connection::open(&path)?.execute_batch(sql)?;
        assert!(Blackboard::read_snapshot(&path).is_err(), "{name} reader");
        assert!(Blackboard::new(&path).is_err(), "{name} writer");
    }
    let index_tampers = [
        (
            "wt_index_missing",
            "DROP INDEX idx_wt_records_state_exp;",
            "SELECT 1;",
        ),
        (
            "wt_index_columns",
            "DROP INDEX idx_wt_records_state_exp; \
             CREATE INDEX idx_wt_records_state_exp \
             ON worktree_records(workspace_id, expires_at, state);",
            "SELECT 1;",
        ),
        (
            "wt_index_partial",
            "DROP INDEX idx_wt_records_state_exp; \
             CREATE INDEX idx_wt_records_state_exp \
             ON worktree_records(workspace_id, state, expires_at) \
             WHERE expires_at IS NOT NULL;",
            "SELECT 1;",
        ),
        (
            "pe_index_missing",
            "DROP INDEX idx_proc_execs_state;",
            "SELECT 1;",
        ),
        (
            "pe_index_columns",
            "DROP INDEX idx_proc_execs_state; \
             CREATE INDEX idx_proc_execs_state ON process_execs(process_id, state);",
            "SELECT 1;",
        ),
        (
            "pe_index_unique",
            "DROP INDEX idx_proc_execs_state; \
             CREATE UNIQUE INDEX idx_proc_execs_state \
             ON process_execs(state, process_id);",
            "SELECT 1;",
        ),
    ];
    for (name, sql, _) in index_tampers {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        Connection::open(&path)?.execute_batch(sql)?;
        assert!(Blackboard::read_snapshot(&path).is_err(), "{name} reader");
        assert!(Blackboard::new(&path).is_err(), "{name} writer");
    }
    Ok(())
}

#[test]
fn v3_equivalent_ddl_case_grouping_and_comments_are_accepted() -> Test {
    type Tamper = fn(&str) -> String;
    let wt_variants: Vec<(&str, Tamper)> = vec![
        ("wt_upper_table", |d| {
            d.replace(
                "CREATE TABLE worktree_records",
                "CREATE TABLE WORKTREE_RECORDS",
            )
        }),
        ("wt_upper_columns", |d| {
            d.replace("state", "STATE").replace("revision", "REVISION")
        }),
        ("wt_nested_state_check", |d| {
            d.replace("CHECK(state IN (", "CHECK((state IN (")
                .replace("'unresolved'\n    )),", "'unresolved'\n    ))),")
        }),
        ("wt_keywords_and_comments", |d| {
            d.replace("CHECK(", "cHeCk( /* allowed */ ")
                .replace(" NOT NULL", " not null")
        }),
    ];
    for (name, tamper) in wt_variants {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_v3_table(&path, "worktree_records", WT_INDEX, tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_ok(), "{name} reader");
        assert!(Blackboard::new(&path).is_ok(), "{name} writer");
    }
    let pe_variants: Vec<(&str, Tamper)> = vec![
        ("pe_upper_table", |d| {
            d.replace("CREATE TABLE process_execs", "CREATE TABLE PROCESS_EXECS")
        }),
        ("pe_upper_columns", |d| {
            d.replace("state", "STATE")
                .replace("generation", "GENERATION")
        }),
        ("pe_nested_state_check", |d| {
            d.replace("CHECK(state IN (", "CHECK((state IN (")
                .replace("'reconciled'\n    )),", "'reconciled'\n    ))),")
        }),
        ("pe_nested_pair_check", |d| {
            d.replace(
                "CHECK((os_pid IS NULL) = (pid_start_token IS NULL))",
                "CHECK(((os_pid IS NULL) = (pid_start_token IS NULL)))",
            )
        }),
        ("pe_keywords_and_comments", |d| {
            d.replace("CHECK(", "cHeCk( /* allowed */ ")
                .replace(" NOT NULL", " not null")
        }),
    ];
    for (name, tamper) in pe_variants {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_v3_table(&path, "process_execs", PE_INDEX, tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_ok(), "{name} reader");
        assert!(Blackboard::new(&path).is_ok(), "{name} writer");
    }
    Ok(())
}

#[test]
fn opened_v3_connection_rejects_missing_v3_tables() -> Test {
    use lockbay_store::{
        ExecIdentityBind, ExecRecordKey, NewProcessExec, NewWorktreeRecord, ProcessExecState,
        WorktreeRecordState, WorktreeTransition,
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("dropped.db");
    let board = Blackboard::new(&path)?;
    let admin = Connection::open(&path)?;
    admin.execute_batch("DROP TABLE worktree_records;")?;
    assert!(board.list_worktree_records("ws-1").is_err());
    assert!(board.get_worktree_record("ws-1", "wt-1").is_err());
    assert!(
        board
            .find_worktree_records_by_process("ws-1", "proc-1")
            .is_err()
    );
    assert!(
        board
            .list_expired_retained_worktrees("ws-1", "2030-01-01T00:00:00Z")
            .is_err()
    );
    let new_rec = NewWorktreeRecord {
        workspace_id: "ws-1".into(),
        worktree_id: "wt-1".into(),
        process_id: None,
        goal_id: None,
        generation: None,
        branch: "feat".into(),
        base_oid: None,
        snapshot_oid: None,
        state: WorktreeRecordState::Prepared,
        retained_at: None,
        expires_at: None,
        reason: None,
        operation_id: None,
        last_error: None,
        created_at: "2026-01-01T00:00:00Z".into(),
        updated_at: "2026-01-01T00:00:00Z".into(),
    };
    assert!(board.insert_worktree_record(&new_rec).is_err());
    let transition = WorktreeTransition {
        workspace_id: "ws-1".into(),
        worktree_id: "wt-1".into(),
        expected_revision: Some(1),
        allowed_from: vec![WorktreeRecordState::Prepared],
        next_state: WorktreeRecordState::Running,
        process_id: None,
        goal_id: None,
        generation: None,
        branch: None,
        base_oid: None,
        snapshot_oid: None,
        retained_at: None,
        expires_at: None,
        reason: None,
        operation_id: None,
        last_error: None,
        updated_at: "2026-01-01T00:00:00Z".into(),
    };
    assert!(board.transition_worktree_record(&transition).is_err());
    admin.execute_batch("DROP TABLE process_execs;")?;
    let key = ExecRecordKey {
        process_id: "proc-1".into(),
        generation: 1,
        exec_seq: 1,
    };
    assert!(board.get_process_exec(&key).is_err());
    assert!(board.list_unreconciled_process_execs().is_err());
    let new_exec = NewProcessExec {
        process_id: "proc-1".into(),
        generation: 1,
        exec_seq: 1,
        instance_id: "inst-1".into(),
        created_at: "2026-01-01T00:00:00Z".into(),
        updated_at: "2026-01-01T00:00:00Z".into(),
    };
    assert!(board.insert_process_exec_launching(&new_exec).is_err());
    let bind = ExecIdentityBind {
        process_id: "proc-1".into(),
        generation: 1,
        exec_seq: 1,
        os_pid: 42,
        pid_start_token: "token".into(),
        updated_at: "2026-01-01T00:00:01Z".into(),
    };
    assert!(board.bind_process_exec_identity(&bind).is_err());
    assert!(
        board
            .transition_process_exec_state(
                &key,
                ProcessExecState::Terminated,
                "2026-01-01T00:00:02Z"
            )
            .is_err()
    );
    Ok(())
}

fn downgrade_v4_to_v3(path: &std::path::Path) -> Test {
    let conn = Connection::open(path)?;
    conn.execute_batch("DROP TABLE workspace_events; DROP TABLE workspace_event_heads;")?;
    conn.pragma_update(None, "user_version", 3)?;
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    let mode: String = conn.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
    assert_eq!(mode, "delete");
    Ok(())
}

fn make_cold_v3_db(path: &std::path::Path) -> Test {
    let mut board = Blackboard::new(path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    downgrade_v4_to_v3(path)?;
    Ok(())
}

fn tamper_v4_table(
    path: &std::path::Path,
    table: &str,
    tamper: impl FnOnce(&str) -> String,
) -> Test {
    let conn = Connection::open(path)?;
    let ddl: String = conn.query_row(
        "SELECT sql FROM sqlite_schema WHERE type='table' AND lower(name)=lower(?1);",
        [table],
        |row| row.get(0),
    )?;
    let changed = tamper(&ddl);
    assert_ne!(changed, ddl, "tamper must alter DDL for {table}");
    conn.execute_batch(&format!("DROP TABLE {table};"))?;
    conn.execute_batch(&changed)?;
    Ok(())
}

#[test]
fn fresh_v4_schema_strict_without_rowid_and_v3_upgrade_preserves_data() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("v4.db");
    let mut board = Blackboard::new(&path)?;
    seed_goal_process(&mut board, "goal-v1", "proc-v1")?;
    drop(board);
    {
        let conn = Connection::open(&path)?;
        assert_eq!(version(&conn)?, 4);
        let heads: (String, i64, i64) = conn.query_row(
            "SELECT type, wr, strict FROM pragma_table_list('workspace_event_heads') \
             WHERE schema = 'main';",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        assert_eq!(heads, ("table".to_string(), 0, 1));
        let events: (String, i64, i64) = conn.query_row(
            "SELECT type, wr, strict FROM pragma_table_list('workspace_events') \
             WHERE schema = 'main';",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        assert_eq!(events, ("table".to_string(), 1, 1));
    }
    downgrade_v4_to_v3(&path)?;
    {
        let conn = Connection::open(&path)?;
        assert_eq!(version(&conn)?, 3);
        let v4_tables: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' \
             AND lower(name) IN ('workspace_event_heads','workspace_events');",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(v4_tables, 0);
        let snapshot = Blackboard::read_snapshot(&path)?;
        assert_eq!(snapshot.list_goals(Some("ws-1"))?.len(), 1);
    }
    let board = Blackboard::new(&path)?;
    {
        let conn = Connection::open(&path)?;
        assert_eq!(version(&conn)?, 4);
        let v4_tables: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' \
             AND lower(name) IN ('workspace_event_heads','workspace_events');",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(v4_tables, 2);
    }
    assert_eq!(board.list_goals(Some("ws-1"))?.len(), 1);
    let head = board.ensure_workspace_event_head("ws-1")?;
    assert_eq!((head.high_seq, head.pruned_through), (0, 0));
    Ok(())
}

#[test]
fn cold_v3_snapshots_project_v4_tables_without_rewrite() -> Test {
    use lockbay_core::{NewWorkspaceEvent, WorkspaceEventKind};
    use lockbay_store::{EventPrunePolicy, WorkspaceEventPage};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("cold-v3.db");
    make_cold_v3_db(&path)?;
    let before = std::fs::read(&path)?;
    let names_before: Vec<String> = std::fs::read_dir(dir.path())?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<Result<_, std::io::Error>>()?;
    assert_eq!(names_before, vec!["cold-v3.db"]);
    {
        let mut snapshot = Blackboard::read_snapshot(&path)?;
        assert_eq!(snapshot.list_goals(Some("ws-1"))?.len(), 1);
        let data = snapshot.read_workspace_agent_os_snapshot("ws-1")?;
        assert_eq!(data.head.high_seq, 0);
        assert_eq!(data.goals.len(), 1);
        assert!(matches!(
            snapshot.read_workspace_events_page("ws-1", None, None, 10)?,
            WorkspaceEventPage::ResyncRequired { .. }
        ));
        assert!(
            snapshot
                .append_workspace_event(&NewWorkspaceEvent {
                    workspace_id: "ws-1".into(),
                    kind: WorkspaceEventKind::GoalUpdated,
                    payload_version: 1,
                    payload_json: "{}".into(),
                    created_at_ms: 1,
                })
                .is_err()
        );
        assert!(snapshot.ensure_workspace_event_head("ws-1").is_err());
        assert!(
            snapshot
                .prune_workspace_events("ws-1", &EventPrunePolicy::default(), 1)
                .is_err()
        );
    }
    let names_after: Vec<String> = std::fs::read_dir(dir.path())?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<Result<_, std::io::Error>>()?;
    assert_eq!(names_after, names_before);
    assert_eq!(std::fs::read(&path)?, before);
    assert_eq!(version(&Connection::open(&path)?)?, 3);
    Ok(())
}

#[test]
fn v4_schema_rejects_tamper_relaxation_views_and_column_drift() -> Test {
    type Tamper = fn(&str) -> String;
    let events_tampers: Vec<(&str, Tamper)> = vec![
        ("we_without_rowid", |d| d.replace(", WITHOUT ROWID", "")),
        ("we_strict", |d| {
            d.replace("STRICT, WITHOUT ROWID", "WITHOUT ROWID")
        }),
        ("we_seq_relax", |d| d.replace("seq >= 1", "seq >= 0")),
        ("we_kind_relax", |d| {
            d.replace("'review_completed'", "'review_completed','bogus'")
        }),
        ("we_kind_case", |d| {
            d.replace("'goal_updated'", "'GOAL_UPDATED'")
        }),
        ("we_version_relax", |d| {
            d.replace("payload_version >= 1", "payload_version >= 0")
        }),
        ("we_created_relax", |d| {
            d.replace("created_at_ms >= 0", "created_at_ms >= -1")
        }),
        ("we_pk_changed", |d| {
            d.replace(
                "PRIMARY KEY(workspace_id, seq)",
                "PRIMARY KEY(workspace_id)",
            )
        }),
        ("we_payload_null", |d| {
            d.replace("payload_json    TEXT NOT NULL", "payload_json    TEXT")
        }),
    ];
    for (name, tamper) in events_tampers {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_v4_table(&path, "workspace_events", tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_err(), "{name} reader");
        assert!(Blackboard::new(&path).is_err(), "{name} writer");
    }
    let heads_tampers: Vec<(&str, Tamper)> = vec![
        ("wh_strict", |d| d.replace(") STRICT", ")")),
        ("wh_high_relax", |d| {
            d.replace("high_seq >= 0", "high_seq >= -1")
        }),
        ("wh_prune_relax", |d| {
            d.replace(
                "pruned_through >= 0 AND pruned_through <= high_seq",
                "pruned_through >= 0",
            )
        }),
        ("wh_epoch_null", |d| {
            d.replace("epoch          TEXT NOT NULL", "epoch          TEXT")
        }),
        ("wh_pk_removed", |d| {
            d.replace("workspace_id   TEXT PRIMARY KEY", "workspace_id   TEXT")
        }),
    ];
    for (name, tamper) in heads_tampers {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_v4_table(&path, "workspace_event_heads", tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_err(), "{name} reader");
        assert!(Blackboard::new(&path).is_err(), "{name} writer");
    }
    let shaped = [
        (
            "we_view",
            "ALTER TABLE workspace_events RENAME TO we_src; \
             CREATE VIEW workspace_events AS SELECT * FROM we_src;",
        ),
        (
            "wh_view",
            "ALTER TABLE workspace_event_heads RENAME TO wh_src; \
             CREATE VIEW workspace_event_heads AS SELECT * FROM wh_src;",
        ),
        (
            "we_column",
            "ALTER TABLE workspace_events RENAME COLUMN payload_json TO payload;",
        ),
        (
            "wh_column",
            "ALTER TABLE workspace_event_heads RENAME COLUMN epoch TO epoch_id;",
        ),
    ];
    for (name, sql) in shaped {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        Connection::open(&path)?.execute_batch(sql)?;
        assert!(Blackboard::read_snapshot(&path).is_err(), "{name} reader");
        assert!(Blackboard::new(&path).is_err(), "{name} writer");
    }
    Ok(())
}

#[test]
fn v4_equivalent_ddl_case_grouping_and_comments_are_accepted() -> Test {
    type Tamper = fn(&str) -> String;
    let events_variants: Vec<(&str, Tamper)> = vec![
        ("we_upper_table", |d| {
            d.replace(
                "CREATE TABLE workspace_events",
                "CREATE TABLE WORKSPACE_EVENTS",
            )
        }),
        ("we_upper_columns", |d| {
            d.replace("seq", "SEQ")
                .replace("payload_json", "PAYLOAD_JSON")
        }),
        ("we_nested_check", |d| {
            d.replace("CHECK(seq >= 1)", "CHECK((((seq >= 1))))")
                .replace("CHECK(created_at_ms >= 0)", "CHECK(((created_at_ms >= 0)))")
        }),
        ("we_keywords_comments", |d| {
            d.replace("CHECK(", "cHeCk( /* allowed */ ")
                .replace(" NOT NULL", " not null")
                .replace("STRICT, WITHOUT ROWID", "strict, without rowid")
        }),
    ];
    for (name, tamper) in events_variants {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_v4_table(&path, "workspace_events", tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_ok(), "{name} reader");
        assert!(Blackboard::new(&path).is_ok(), "{name} writer");
    }
    let heads_variants: Vec<(&str, Tamper)> = vec![
        ("wh_upper_table", |d| {
            d.replace(
                "CREATE TABLE workspace_event_heads",
                "CREATE TABLE WORKSPACE_EVENT_HEADS",
            )
        }),
        ("wh_upper_columns", |d| {
            d.replace("epoch", "EPOCH").replace("high_seq", "HIGH_SEQ")
        }),
        ("wh_nested_check", |d| {
            d.replace("CHECK(high_seq >= 0)", "CHECK(((high_seq >= 0)))")
                .replace(
                    "CHECK(pruned_through >= 0 AND pruned_through <= high_seq)",
                    "CHECK(((pruned_through >= 0 AND pruned_through <= high_seq)))",
                )
        }),
        ("wh_keywords_comments", |d| {
            d.replace("CHECK(", "cHeCk( /* allowed */ ")
                .replace(" NOT NULL", " not null")
                .replace(") STRICT", ") strict")
        }),
    ];
    for (name, tamper) in heads_variants {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!("{name}.db"));
        drop(Blackboard::new(&path)?);
        tamper_v4_table(&path, "workspace_event_heads", tamper)?;
        assert!(Blackboard::read_snapshot(&path).is_ok(), "{name} reader");
        assert!(Blackboard::new(&path).is_ok(), "{name} writer");
    }
    Ok(())
}
