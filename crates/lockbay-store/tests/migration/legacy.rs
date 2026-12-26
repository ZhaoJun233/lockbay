use super::{
    Blackboard, Connection, Test, V1_METER_DDL, make_cold_legacy_db, snapshot_state, version,
};
use std::path::Path;

fn seed_meter(path: &Path, ver: i32) -> Test {
    make_cold_legacy_db(path, ver)?;
    let db = Connection::open(path)?;
    db.execute_batch(V1_METER_DDL)?;
    db.execute_batch(
        "INSERT INTO process_meter_requests VALUES('req','goal-v1','proc-v1',12,'USD',3);",
    )?;
    Ok(())
}

fn schema(db: &Connection) -> rusqlite::Result<Vec<String>> {
    db.prepare("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY type,name")?
        .query_map([], |row| row.get(0))?
        .collect()
}

fn rejected_read_and_upgrade(path: &Path, reason: &str) -> Test {
    let root = path.parent().ok_or("missing database parent")?;
    let files = snapshot_state(root)?;
    let read_err = Blackboard::read_snapshot(path)
        .err()
        .ok_or("unsafe snapshot succeeded")?;
    assert!(read_err.to_string().contains(reason), "{read_err}");
    assert!(
        snapshot_state(root)? == files,
        "cold read changed the database"
    );

    let db = Connection::open(path)?;
    let before = (version(&db)?, schema(&db)?);
    drop(db);
    let err = Blackboard::new(path)
        .err()
        .ok_or("unsafe upgrade succeeded")?;
    assert_eq!(err.to_string(), read_err.to_string());
    assert!(
        snapshot_state(root)? == files,
        "rejected upgrade rewrote the database"
    );
    let db = Connection::open(path)?;
    assert_eq!((version(&db)?, schema(&db)?), before);
    Ok(())
}

fn receipt(db: &Connection, sql: &str) -> rusqlite::Result<(i64, String)> {
    db.query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
}

#[test]
fn unversioned_existing_tables_require_unique_keys_on_read_and_upgrade() -> Test {
    for (table, constraint) in [
        (
            "goal_handoffs",
            ",\n    UNIQUE(goal_id, from_generation, to_generation)",
        ),
        ("agent_session_meta", " UNIQUE"),
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("no-unique.db");
        seed_meter(&path, 0)?;
        let db = Connection::open(&path)?;
        let ddl: String = db.query_row(
            "SELECT group_concat(sql, ';' ORDER BY type='table' DESC)
             FROM sqlite_schema WHERE tbl_name=?1 AND type IN ('table','index')",
            [table],
            |r| r.get(0),
        )?;
        let stripped = ddl.replace(constraint, "");
        assert_ne!(stripped, ddl);
        db.execute_batch(&format!("DROP TABLE {table}; {stripped};"))?;
        drop(db);
        rejected_read_and_upgrade(&path, &format!("missing unique constraint on {table}"))?;
    }
    Ok(())
}

#[test]
fn unversioned_uppercase_task_column_is_preserved_on_read_and_upgrade() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("upper-existing-column.db");
    seed_meter(&path, 0)?;
    Connection::open(&path)?.execute_batch(
        r#"ALTER TABLE tasks RENAME COLUMN design_assets TO DESIGN_ASSETS;
           INSERT INTO tasks(task_id,title,prompt,DESIGN_ASSETS,created_at,updated_at)
           VALUES('old','title','prompt','{"note":"preserve-me"}','2025','2025');"#,
    )?;
    let before = snapshot_state(dir.path())?;
    let task = Blackboard::read_snapshot(&path)?
        .get("old")?
        .ok_or("lost task")?;
    assert_eq!(
        task.design_assets.as_ref().map(|a| a.note.as_str()),
        Some("preserve-me")
    );
    assert_eq!(snapshot_state(dir.path())?, before);
    assert_eq!(Blackboard::new(&path)?.get("old")?, Some(task));
    assert_eq!(version(&Connection::open(&path)?)?, 4);
    Ok(())
}

#[test]
fn custom_index_on_legacy_meter_blocks_read_and_upgrade() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("index.db");
    seed_meter(&path, 0)?;
    Connection::open(&path)?
        .execute_batch("CREATE INDEX extra_meter_tokens ON process_meter_requests(tokens);")?;
    rejected_read_and_upgrade(&path, "dependent index extra_meter_tokens")?;
    let db = Connection::open(&path)?;
    let sql = "SELECT tokens,currency FROM process_meter_requests INDEXED BY extra_meter_tokens";
    assert_eq!(receipt(&db, sql)?, (12, "USD".into()));
    Ok(())
}

#[test]
fn unversioned_precision_meter_keeps_dependencies_without_rebuilding() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("precision.db");
    make_cold_legacy_db(&path, 0)?;
    Connection::open(&path)?.execute_batch(
        "CREATE INDEX extra_meter_tokens ON process_meter_requests(tokens);
         CREATE TABLE receipt_archive(request_id TEXT PRIMARY KEY
             REFERENCES process_meter_requests(request_id) ON DELETE CASCADE, other TEXT);
         INSERT INTO receipt_archive VALUES('cold','preserve-me');",
    )?;
    let before = snapshot_state(dir.path())?;
    drop(Blackboard::read_snapshot(&path)?);
    assert_eq!(snapshot_state(dir.path())?, before);
    drop(Blackboard::new(&path)?);
    let db = Connection::open(&path)?;
    assert_eq!(version(&db)?, 4);
    let sql = "SELECT tokens,other FROM process_meter_requests INDEXED BY extra_meter_tokens
               JOIN receipt_archive USING(request_id)";
    assert_eq!(receipt(&db, sql)?, (42, "preserve-me".into()));
    Ok(())
}

#[test]
fn extra_meter_column_rejected_on_read_and_upgrade_without_losing_receipt() -> Test {
    let dir = tempfile::tempdir()?;
    for ver in [0, 1] {
        let path = dir.path().join(format!("extra-{ver}.db"));
        seed_meter(&path, ver)?;
        Connection::open(&path)?.execute_batch(
            "ALTER TABLE process_meter_requests ADD COLUMN other TEXT NOT NULL DEFAULT '';
             UPDATE process_meter_requests SET other='preserve-me';",
        )?;
        rejected_read_and_upgrade(&path, "unsupported legacy schema")?;
        let db = Connection::open(&path)?;
        let sql = "SELECT tokens,other FROM process_meter_requests";
        assert_eq!(receipt(&db, sql)?, (12, "preserve-me".into()));
    }
    Ok(())
}

#[test]
fn inbound_meter_foreign_keys_cannot_delete_or_retarget_archived_receipts() -> Test {
    let dir = tempfile::tempdir()?;
    for (ver, action) in [(0, "CASCADE"), (1, "SET NULL"), (0, "NO ACTION")] {
        let path = dir.path().join(format!("fk-{action}.db"));
        seed_meter(&path, ver)?;
        Connection::open(&path)?.execute_batch(&format!(
            "CREATE TABLE receipt_archive(request_id TEXT PRIMARY KEY
             REFERENCES PrOcEsS_MeTeR_ReQuEsTs(request_id) ON DELETE {action}, other TEXT);
             INSERT INTO receipt_archive VALUES('req','preserve-me');"
        ))?;
        rejected_read_and_upgrade(&path, "foreign key from receipt_archive")?;
        let db = Connection::open(&path)?;
        let count: i64 = db.query_row("SELECT count(*) FROM receipt_archive", [], |r| r.get(0))?;
        assert_eq!(count, 1);
        let sql = "SELECT tokens,other FROM process_meter_requests JOIN receipt_archive USING(request_id)";
        assert_eq!(receipt(&db, sql)?, (12, "preserve-me".into()));
    }
    Ok(())
}

#[test]
fn temporary_name_skips_unresolved_foreign_key_targets() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("reserved.db");
    seed_meter(&path, 0)?;
    Connection::open(&path)?.execute_batch(
        "PRAGMA foreign_keys=OFF;
         CREATE TABLE archive(request_id TEXT REFERENCES __LOCKBAY_MIG_V2_PMR_0(request_id)
                              ON DELETE CASCADE, other TEXT);
         INSERT INTO archive VALUES('req','preserve-me');",
    )?;
    drop(Blackboard::new(&path)?);
    let db = Connection::open(&path)?;
    assert_eq!(version(&db)?, 4);
    let sql = "SELECT tokens,other FROM process_meter_requests JOIN archive USING(request_id)";
    assert_eq!(receipt(&db, sql)?, (12, "preserve-me".into()));
    Ok(())
}

#[test]
fn dependent_schema_objects_cannot_be_dropped_or_retargeted() -> Test {
    for (kind, ddl) in [
        (
            "trigger",
            "CREATE TRIGGER audit AFTER UPDATE ON process_meter_requests BEGIN SELECT 1; END",
        ),
        (
            "trigger",
            "CREATE TRIGGER audit AFTER DELETE ON tasks BEGIN DELETE FROM [PROCESS_METER_REQUESTS]; END",
        ),
        (
            "view",
            "CREATE VIEW audit AS SELECT tokens FROM main.\"PROCESS_METER_REQUESTS\"",
        ),
        (
            "index",
            "CREATE UNIQUE INDEX audit ON process_meter_requests(tokens)",
        ),
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("dependency.db");
        seed_meter(&path, 0)?;
        Connection::open(&path)?.execute_batch(ddl)?;
        rejected_read_and_upgrade(&path, &format!("dependent {kind} audit"))?;
    }
    Ok(())
}

#[test]
fn invalid_legacy_meter_definitions_are_rejected_before_rebuild() -> Test {
    for ddl in [
        "ALTER TABLE process_meter_requests ADD COLUMN other TEXT AS (currency)",
        "ALTER TABLE process_meter_requests DROP COLUMN tokens",
        "ALTER TABLE process_meter_requests RENAME TO src;
         CREATE VIEW process_meter_requests AS SELECT * FROM src",
        "DROP TABLE process_meter_requests; CREATE VIRTUAL TABLE process_meter_requests
         USING fts5(request_id,goal_id,process_id,tokens,currency,minor)",
        &V1_METER_DDL.replace("request_id TEXT PRIMARY KEY", "request_id TEXT"),
        &V1_METER_DDL.replace(" CHECK(tokens >= 0)", ""),
        &V1_METER_DDL.replace(" STRICT", ""),
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("legacy.db");
        seed_meter(&path, 0)?;
        Connection::open(&path)?.execute_batch(ddl)?;
        rejected_read_and_upgrade(&path, "process_meter_requests")?;
    }
    Ok(())
}

#[test]
fn standard_unversioned_meter_upgrades_with_unrelated_schema_intact() -> Test {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("standard.db");
    seed_meter(&path, 0)?;
    Connection::open(&path)?.execute_batch(
        "CREATE TABLE process_meter_requests_history(label TEXT);
         CREATE TRIGGER history AFTER DELETE ON tasks BEGIN INSERT INTO process_meter_requests_history VALUES ('ok'); END;
         CREATE VIEW history_view AS SELECT * FROM process_meter_requests_history;",
    )?;
    let before = snapshot_state(dir.path())?;
    let snap = Blackboard::read_snapshot(&path)?.read_workspace_agent_os_snapshot("ws-1")?;
    assert_eq!((snap.goals.len(), snap.processes.len()), (1, 1));
    assert_eq!(snapshot_state(dir.path())?, before);
    drop(Blackboard::new(&path)?);
    let db = Connection::open(&path)?;
    assert_eq!(version(&db)?, 4);
    let sql = "SELECT tokens,tokens_precision FROM process_meter_requests";
    assert_eq!(receipt(&db, sql)?, (12, "exact".into()));
    db.execute_batch("SELECT * FROM history_view")?;
    Ok(())
}

#[test]
fn legacy_empty_projection_does_not_mask_damage_or_newer_versions() -> Test {
    for ddl in [
        "CREATE TABLE tasks(garbage TEXT)",
        "CREATE VIEW goals AS SELECT 1",
        "CREATE TABLE workspace_events(broken TEXT)",
        "PRAGMA user_version=1",
        "PRAGMA user_version=5",
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("damaged.db");
        Connection::open(&path)?.execute_batch(ddl)?;
        let before = snapshot_state(dir.path())?;
        if let Ok(board) = Blackboard::read_snapshot(&path) {
            assert!(
                board.read_workspace_agent_os_snapshot("ws-1").is_err(),
                "{ddl}"
            );
        }
        assert_eq!(snapshot_state(dir.path())?, before);
    }
    Ok(())
}
