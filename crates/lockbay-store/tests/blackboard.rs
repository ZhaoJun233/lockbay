use lockbay_store::{Blackboard, BoardError, DesignAssets, NewTask, RetryPatch, TaskStatus};
use rusqlite::Connection;
use std::error::Error;
use tempfile::tempdir;

#[test]
fn migrates_legacy_schema_dedupes_deps_and_enforces_lifecycle_rules() -> Result<(), Box<dyn Error>>
{
    let temp = tempdir()?;
    let db = temp.path().join(".harness/blackboard.db");
    std::fs::create_dir_all(temp.path().join(".harness"))?;
    // Seed a legacy table missing snapshot_commit, design_assets and both timing columns to verify migration.
    {
        let conn = Connection::open(&db)?;
        conn.execute_batch(
            "CREATE TABLE tasks (
                task_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                prompt TEXT NOT NULL,
                verify_cmd TEXT,
                depends_on TEXT NOT NULL DEFAULT '[]',
                status TEXT NOT NULL DEFAULT 'PENDING',
                assigned_agent_id TEXT,
                worktree_id TEXT,
                worktree_path TEXT,
                base_commit TEXT,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                summary_result TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );",
        )?;
    }

    let mut board = Blackboard::new(&db)?;
    assert!(board.list()?.is_empty());

    let err = board
        .create(&NewTask {
            task_id: "bad000000001".into(),
            title: "Missing dep".into(),
            prompt: "body".into(),
            design_assets: None,
            verify_cmd: None,
            depends_on: vec!["absent".into()],
        })
        .err();
    assert!(matches!(err, Some(BoardError::Validation(_))));

    let parent = board.create(&NewTask {
        task_id: "par000000001".into(),
        title: "Parent".into(),
        prompt: "p1".into(),
        design_assets: Some(DesignAssets {
            note: ".harness/design-notes/dn-0123456789ab.md".into(),
            screenshot: Some(".harness/design-captures/cap-0123456789ab.png".into()),
        }),
        verify_cmd: Some("pytest -q".into()),
        depends_on: vec![],
    })?;
    assert_eq!(parent.status, TaskStatus::Pending);

    let child = board.create(&NewTask {
        task_id: "chd000000001".into(),
        title: "Child".into(),
        prompt: "p2".into(),
        design_assets: None,
        verify_cmd: None,
        depends_on: vec![parent.task_id.clone(), parent.task_id.clone()],
    })?;
    assert_eq!(child.depends_on, vec![parent.task_id.clone()]);

    // Cannot retry PENDING or delete parent with unfinished child.
    assert!(matches!(
        board.retry(
            &parent.task_id,
            &RetryPatch {
                prompt: "p".into(),
                verify_cmd: None,
            },
        ),
        Err(BoardError::Conflict(_))
    ));
    assert!(matches!(
        board.delete(&parent.task_id),
        Err(BoardError::Conflict(_))
    ));

    // Mark parent FAILED with runtime context and verify retry resets fields cleanly.
    let conn = Connection::open(&db)?;
    conn.execute(
        "UPDATE tasks SET status='FAILED',assigned_agent_id='agent-1',worktree_id='wt-1',\
         worktree_path='/tmp/wt',base_commit='abc',snapshot_commit='def',attempt_count=2,\
         summary_result='err' WHERE task_id=?1;",
        [&parent.task_id],
    )?;
    let retried = board.retry(
        &parent.task_id,
        &RetryPatch {
            prompt: "fixed prompt".into(),
            verify_cmd: None,
        },
    )?;
    assert_eq!(retried.status, TaskStatus::Pending);
    assert_eq!(retried.prompt, "fixed prompt");
    assert_eq!(retried.verify_cmd, None);
    assert_eq!(retried.attempt_count, 2);
    assert_eq!(retried.assigned_agent_id, None);
    assert_eq!(retried.worktree_id, None);
    assert_eq!(retried.snapshot_commit, None);
    assert_eq!(retried.summary_result, None);

    // Mark child COMPLETED so parent can be deleted; active task cannot be deleted.
    conn.execute(
        "UPDATE tasks SET status='COMPLETED' WHERE task_id=?1;",
        [&child.task_id],
    )?;
    conn.execute(
        "UPDATE tasks SET status='RUNNING' WHERE task_id=?1;",
        [&parent.task_id],
    )?;
    assert!(matches!(
        board.delete(&parent.task_id),
        Err(BoardError::Conflict(_))
    ));
    conn.execute(
        "UPDATE tasks SET status='FAILED' WHERE task_id=?1;",
        [&parent.task_id],
    )?;
    board.delete(&parent.task_id)?;
    assert!(board.get(&parent.task_id)?.is_none());
    Ok(())
}
