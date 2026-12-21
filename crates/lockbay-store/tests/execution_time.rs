use lockbay_store::{Attempt, Blackboard, ExecutionTime, NewTask, RetryPatch, Step};
use std::{error::Error, time::Duration};

#[test]
fn migrated_budget_survives_reopen_and_rejects_stale_owners() -> Result<(), Box<dyn Error>> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("tasks.db");
    let mut board = Blackboard::new(&path)?;
    let task = NewTask {
        task_id: "task".into(),
        title: "sample".into(),
        prompt: "sample".into(),
        design_assets: None,
        verify_cmd: None,
        depends_on: vec![],
    };
    board.create(&task)?;
    drop(board);
    rusqlite::Connection::open(&path)?.execute_batch(
        "PRAGMA user_version=0; ALTER TABLE tasks DROP COLUMN execution_ns;
         ALTER TABLE tasks DROP COLUMN verification_ns;",
    )?;
    let mut board = Blackboard::new(&path)?;
    let first = Attempt {
        task: task.task_id.clone(),
        agent: "agent".into(),
        number: 1,
    };
    board.claim(&first.agent, &[])?.ok_or("missing first")?;
    assert_eq!(board.execution_time(&first)?, ExecutionTime::default());
    let used = ExecutionTime {
        total: Duration::from_nanos(1_234_567_890),
        verification: Duration::from_nanos(123_456),
    };
    board.save_execution_time(&first, used)?;
    assert!(
        board
            .save_execution_time(&first, Default::default())
            .is_err()
    );
    board.advance(
        &first,
        Step::Finish {
            summary: "failed",
            snapshot: None,
        },
    )?;
    assert!(board.save_execution_time(&first, used).is_err());
    drop(board);
    let mut board = Blackboard::new(&path)?;
    board.retry(
        &first.task,
        &RetryPatch {
            prompt: "again".into(),
            verify_cmd: None,
        },
    )?;
    let row = board.claim(&first.agent, &[])?.ok_or("missing retry")?;
    let next = Attempt {
        number: row.attempt_count,
        ..first.clone()
    };
    assert_eq!(next.number, 2);
    assert!(board.execution_time(&first).is_err());
    assert!(board.save_execution_time(&first, used).is_err());
    assert_eq!(board.execution_time(&next)?, used);
    let neighbor = NewTask {
        task_id: "neighbor".into(),
        ..task
    };
    board.create(&neighbor)?;
    let other = Attempt {
        task: neighbor.task_id,
        agent: "second".into(),
        number: 1,
    };
    board.claim(&other.agent, &[])?.ok_or("missing neighbor")?;
    let delayed = ExecutionTime {
        total: Duration::from_secs(50),
        verification: Duration::from_secs(10),
    };
    let late = Blackboard::new(&path)?;
    assert!(late.save_execution_time(&first, delayed).is_err());
    assert_eq!(board.execution_time(&next)?, used);
    assert_eq!(board.execution_time(&other)?, ExecutionTime::default());
    board.save_execution_time(&other, delayed)?;
    board.save_execution_time(&other, delayed)?;
    assert_eq!(board.execution_time(&other)?, delayed);
    assert_eq!(board.execution_time(&next)?, used);
    Ok(())
}
