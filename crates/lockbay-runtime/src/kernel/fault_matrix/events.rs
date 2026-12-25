use super::{Fixture, Test};
use crate::kernel::{
    EventPrunePolicy, ProcessView, ResyncRequiredFrameView, WorkspaceControlPage,
    WorkspaceControlWsFrame, WorkspaceEventFrameView, WorkspaceEventsQuery, control_events,
    handoff::state_only,
};
use lockbay_core::{PermissionMode, ProcessState, ResyncReason, WorkspaceEventKind};
use lockbay_store::{BoardError, workspace_events::BuiltWorkspaceEvent};
use std::{sync::mpsc, thread};
use tokio::sync::broadcast::error::TryRecvError;

fn page(f: &Fixture, epoch: &str, after: i64) -> Test<WorkspaceControlPage> {
    Ok(f.kernel.read_workspace_events_page(
        &f.repo,
        &f.ws,
        WorkspaceEventsQuery {
            client_epoch: Some(epoch),
            after_seq: Some(after),
            limit: 2,
        },
    )?)
}

fn replay(
    f: &Fixture,
    epoch: &str,
    mut after: i64,
    high: i64,
) -> Test<Vec<WorkspaceEventFrameView>> {
    let mut result = vec![];
    loop {
        let WorkspaceControlPage::Events { frames, has_more } = page(f, epoch, after)? else {
            return Err(format!("unexpected resync after {after}").into());
        };
        assert_eq!(frames.len(), usize::try_from((high - after).min(2))?);
        for event in frames {
            after += 1;
            assert_eq!(event.seq, after.to_string());
            assert_eq!(event.epoch, epoch);
            assert_eq!(event.workspace_id, f.ws);
            result.push(event);
        }
        assert_eq!(has_more, after < high);
        if !has_more {
            return Ok(result);
        }
    }
}

fn change(f: &Fixture, state: ProcessState) -> Test {
    let mut board = f.board()?;
    control_events::update_process_state(
        &f.kernel.inner,
        &mut board,
        &f.ws,
        &f.root,
        &state_only(state),
    )?;
    Ok(())
}

#[test]
fn aborted_event_insert_rolls_back_state_sequence_and_wakeup_before_batched_prune() -> Test {
    use ProcessState::*;
    let f = Fixture::new(PermissionMode::Auto, Default::default())?;
    let mut wakeups = f.kernel.subscribe_workspace_wakeups();
    f.start_root()?;
    let first = wakeups.try_recv()?;
    let epoch = first.epoch.as_str();
    assert!(!epoch.is_empty());
    assert_eq!((first.high_seq, wakeups.try_recv()?.high_seq), (2, 3));
    let conn = rusqlite::Connection::open(&f.db)?;
    conn.execute_batch(
        "CREATE TRIGGER fail_event BEFORE INSERT ON workspace_events
        WHEN NEW.seq=4 BEGIN SELECT RAISE(ABORT, 'event insert fault'); END;",
    )?;
    let err = change(&f, Paused)
        .err()
        .ok_or("transaction was not aborted")?;
    assert!(err.to_string().contains("event insert fault"), "{err}");
    assert!(matches!(wakeups.try_recv(), Err(TryRecvError::Empty)));
    let snap = f.kernel.read_workspace_agent_os_snapshot(&f.repo, &f.ws)?;
    assert_eq!(snap.watermark, "3");
    assert_eq!(snap.processes[0].state, "RUNNING");
    conn.execute_batch("DROP TRIGGER fail_event;")?;
    for (seq, state) in (4..).zip([Paused, Running, WaitingInput, Running, Paused]) {
        change(&f, state)?;
        let wake = wakeups.try_recv()?;
        assert_eq!((wake.epoch.as_str(), wake.high_seq), (epoch, seq));
    }
    let all = replay(&f, epoch, 0, 8)?;
    assert_eq!(all[0].kind, WorkspaceEventKind::GoalUpdated);
    assert_eq!(all[3].payload["state"], "PAUSED");
    let report = f.kernel.prune_workspace_events(
        &f.repo,
        &f.ws,
        &EventPrunePolicy {
            max_age_ms: i64::MAX,
            max_rows: 3,
            batch_limit: 2,
            ..Default::default()
        },
        1_800_000_000_000,
    )?;
    assert_eq!(
        (report.batches, report.pruned_rows, report.remaining_rows),
        (3, 5, 3)
    );
    assert_eq!((report.pruned_through, report.high_seq), (5, 8));
    assert_eq!(replay(&f, epoch, 5, 8)?, all[5..]);
    assert!(replay(&f, epoch, 8, 8)?.is_empty());
    for (client, after, reason) in [
        (epoch, 4, ResyncReason::Pruned),
        (epoch, 9, ResyncReason::AheadOfHead),
        ("previous-epoch", 5, ResyncReason::EpochMismatch),
    ] {
        let frame = ResyncRequiredFrameView {
            workspace_id: f.ws.clone(),
            epoch: epoch.into(),
            pruned_through: "5".into(),
            high_seq: "8".into(),
            reason,
        };
        let actual = page(&f, client, after)?;
        assert_eq!(actual, WorkspaceControlPage::ResyncRequired(frame.clone()));
        let wire = serde_json::to_value(WorkspaceControlWsFrame::ResyncRequired(frame))?;
        assert_eq!(wire["type"], "resync_required");
        assert_eq!(wire["reason"], reason.as_str());
    }
    Ok(())
}

// Hold the write transaction after its state update, then take a concurrent snapshot.
#[test]
fn resync_snapshot_during_uncommitted_write_resumes_exactly_at_watermark() -> Test {
    let f = Fixture::new(PermissionMode::Auto, Default::default())?;
    f.start_root()?;
    let old = f.kernel.read_workspace_agent_os_snapshot(&f.repo, &f.ws)?;
    f.kernel.prune_workspace_events(
        &f.repo,
        &f.ws,
        &EventPrunePolicy {
            max_rows: 0,
            batch_limit: 1,
            ..Default::default()
        },
        0,
    )?;
    assert!(
        matches!(page(&f, &old.epoch, 1)?, WorkspaceControlPage::ResyncRequired(h) if h.reason == ResyncReason::Pruned)
    );
    let mut wakeups = f.kernel.subscribe_workspace_wakeups();
    let (updated, ready) = mpsc::sync_channel(0);
    let (release, resume) = mpsc::sync_channel(0);
    let shared = &f;
    let snap = thread::scope(|scope| -> Test<_> {
        let writer = scope.spawn(move || -> Test {
            let mut board = shared.board()?;
            let (_, events) = board.update_process_state_with_event_builder(
                &shared.root,
                &state_only(ProcessState::Paused),
                |rec| {
                    updated
                        .send(())
                        .map_err(|e| BoardError::Conflict(e.to_string()))?;
                    resume
                        .recv()
                        .map_err(|e| BoardError::Conflict(e.to_string()))?;
                    Ok(vec![BuiltWorkspaceEvent {
                        kind: WorkspaceEventKind::ProcessUpdated,
                        payload_json: serde_json::to_string(&ProcessView::from(rec.clone()))
                            .map_err(|e| BoardError::Validation(e.to_string()))?,
                    }])
                },
            )?;
            shared
                .kernel
                .inner
                .publish_committed(&board, &shared.ws, &events);
            Ok(())
        });
        ready.recv()?;
        let snapshot = f.kernel.read_workspace_agent_os_snapshot(&f.repo, &f.ws);
        let before = wakeups.try_recv();
        release.send(())?;
        writer.join().map_err(|_| "event writer panicked")??;
        assert!(matches!(before, Err(TryRecvError::Empty)));
        Ok(snapshot?)
    })?;
    assert_eq!(
        (snap.watermark.as_str(), snap.pruned_through.as_str()),
        ("3", "3")
    );
    assert_eq!(snap.epoch, old.epoch);
    assert_eq!(snap.processes, old.processes);
    assert_eq!(snap.processes[0].state, "RUNNING");
    assert_eq!(wakeups.try_recv()?.high_seq, 4);
    change(&f, ProcessState::Running)?;
    change(&f, ProcessState::WaitingInput)?;
    let tail = replay(&f, &snap.epoch, snap.watermark.parse()?, 6)?;
    assert_eq!(
        tail.iter()
            .map(|e| e.payload["state"].as_str())
            .collect::<Vec<_>>(),
        [Some("PAUSED"), Some("RUNNING"), Some("WAITING_INPUT")]
    );
    let current = f.kernel.read_workspace_agent_os_snapshot(&f.repo, &f.ws)?;
    assert_eq!(current.watermark, tail[2].seq);
    assert_eq!(
        serde_json::to_value(&current.processes[0])?,
        tail[2].payload
    );
    Ok(())
}
