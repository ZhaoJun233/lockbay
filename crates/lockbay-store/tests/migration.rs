use lockbay_store::Blackboard;
use rusqlite::Connection;
use std::{error::Error, sync::Barrier, thread};
type Test = Result<(), Box<dyn Error>>;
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
    assert_eq!(version(&db)?, 1);
    db.execute_batch("pragma user_version=0; insert into tasks(task_id,title,prompt,created_at,updated_at) values('legacy','x','y','now','now')")?;
    assert!(Blackboard::new(&path)?.get("legacy")?.is_some());
    assert_eq!(version(&db)?, 1);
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
    assert_eq!(version(&db)?, 1);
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
