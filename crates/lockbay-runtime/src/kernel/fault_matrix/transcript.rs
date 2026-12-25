use super::{Fixture, Test};
use crate::kernel::{
    TranscriptEventView, TranscriptPage, TranscriptPageQuery, WorkspaceControlPage,
    WorkspaceEventsQuery, control_events,
    exec_events::{
        consume_driver_events, consume_stderr_chunk, consume_stdout_chunk, finish_pipeline,
    },
    handoff::state_only,
    monitor_io::LineControl,
};
use lockbay_core::{DriverEvent, EndReason, PermissionMode, ProcessState, UsageReport};
use serde_json::json;
use std::sync::atomic::Ordering;
use tokio::sync::broadcast::error::TryRecvError;

fn page(f: &Fixture, after: i64) -> Test<Vec<TranscriptEventView>> {
    Ok(f.kernel.list_transcript_page(
        &f.repo,
        &f.goal,
        &TranscriptPageQuery {
            page: TranscriptPage::After(after),
            limit: 1,
            max_bytes: 4096,
        },
    )?)
}

#[test]
fn reconnect_replays_only_safe_output_and_flushes_both_unterminated_tails_once() -> Test {
    let f = Fixture::new(PermissionMode::Auto, Default::default())?;
    let mut live = f.kernel.subscribe_transcript(&f.goal);
    let mut root = f.start_root()?;
    let inner = &f.kernel.inner;
    let pipe = &mut root.pipeline;
    let ctx = &root.ctx;
    let snap = f.kernel.read_workspace_agent_os_snapshot(&f.repo, &f.ws)?;
    assert_eq!(snap.watermark, "3");
    assert!(pipe.feed_stdout("{\"text\":\"begin Bear")?.is_empty());
    assert!(pipe.feed_stdout("er NEVER_SHOW ok\",\"us")?.is_empty());
    assert!(matches!(live.try_recv(), Err(TryRecvError::Empty)));
    let events = pipe.feed_stdout("age\":{\"tokens\":77}}\n")?;
    let [
        DriverEvent::Usage(usage),
        DriverEvent::SafeDisplay { text, .. },
    ] = events.as_slice()
    else {
        return Err(format!("unexpected output {events:?}").into());
    };
    assert!(events[0].is_private() && events[1].is_display_safe());
    assert_eq!(usage.request_id, "mock-request");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(text)?,
        json!({"text":"begin Bearer [REDACTED] ok"})
    );
    assert!(matches!(
        consume_driver_events(inner, ctx, pipe, events, false),
        LineControl::Continue
    ));
    let first = live.try_recv()?;
    assert_eq!(first.seq, 1);
    let reading = f
        .board()?
        .usage_request_snapshot(f.root.as_str(), f.goal.as_str(), "mock-request")?
        .ok_or("private meter row")?;
    assert_eq!(
        (reading.tokens, reading.cost),
        (UsageReport::Exact(0), UsageReport::Missing)
    );
    drop(live);
    let mut wakeups = f.kernel.subscribe_workspace_wakeups();
    for chunk in ["断线中\n末帧 Bear", "er TAIL", "_SECRET 完整"] {
        assert!(matches!(
            consume_stdout_chunk(inner, ctx, pipe, chunk)?,
            LineControl::Continue
        ));
    }
    for chunk in ["警告 lbp_", "HIDDEN 结束"] {
        assert!(matches!(
            consume_stderr_chunk(inner, ctx, pipe, chunk)?,
            LineControl::Continue
        ));
    }
    assert!(matches!(wakeups.try_recv(), Err(TryRecvError::Empty)));
    assert_eq!(f.kernel.latest_transcript_seq(&f.repo, &f.goal)?, 2);
    let mut board = f.board()?;
    control_events::update_process_state(
        inner,
        &mut board,
        &f.ws,
        &f.root,
        &state_only(ProcessState::WaitingInput),
    )?;
    drop(board);
    assert_eq!(wakeups.try_recv()?.high_seq, 4);
    let mut again = f.kernel.subscribe_transcript(&f.goal);
    assert!(matches!(again.try_recv(), Err(TryRecvError::Empty)));
    for _ in 0..2 {
        assert!(matches!(
            finish_pipeline(inner, ctx, pipe, EndReason::Eof)?,
            LineControl::Continue
        ));
    }
    assert!(pipe.feed_stdout("late\n")?.is_empty());
    assert!(pipe.feed_stderr("late\n")?.is_empty());
    assert_eq!(root.driver.finish_calls.load(Ordering::SeqCst), 1);
    let mut recovered = vec![first];
    for cursor in 1..=3 {
        let mut rows = page(&f, cursor)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, cursor + 1);
        recovered.append(&mut rows);
    }
    assert!(page(&f, 4)?.is_empty());
    assert_eq!(
        recovered,
        f.kernel.list_transcript_after(&f.repo, &f.goal, 0, 10)?
    );
    assert_eq!(again.try_recv()?, recovered[2]);
    assert_eq!(again.try_recv()?, recovered[3]);
    assert!(matches!(again.try_recv(), Err(TryRecvError::Empty)));
    assert_eq!(recovered[1].payload["text"], "断线中");
    assert_eq!(recovered[2].payload["text"], "末帧 Bearer [REDACTED] 完整");
    assert_eq!(recovered[3].payload["message"], "警告 [REDACTED] 结束");
    let visible = serde_json::to_string(&recovered)?;
    for private in [
        "NEVER_SHOW",
        "TAIL_SECRET",
        "HIDDEN",
        "mock-request",
        "tokens",
        "usage",
    ] {
        assert!(!visible.contains(private), "{visible}");
    }
    let WorkspaceControlPage::Events { frames, has_more } = f.kernel.read_workspace_events_page(
        &f.repo,
        &f.ws,
        WorkspaceEventsQuery {
            client_epoch: Some(&snap.epoch),
            after_seq: Some(snap.watermark.parse()?),
            limit: 10,
        },
    )?
    else {
        return Err("control stream unexpectedly requested resync".into());
    };
    assert_eq!(frames.len(), 1);
    assert!(!has_more);
    assert_eq!(frames[0].seq, "4");
    assert_eq!(frames[0].payload["state"], "WAITING_INPUT");
    assert!(!frames[0].payload.to_string().contains("末帧"));
    Ok(())
}
