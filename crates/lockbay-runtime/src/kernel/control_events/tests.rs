#[cfg(test)]
mod cases {
    use crate::kernel::{
        board_pool,
        control_events::{
            EventPrunePolicy, ResyncRequiredFrameView, WorkspaceControlPage,
            WorkspaceControlWsFrame, WorkspaceEventsQuery, cancel_open_asks, create_ask,
            create_goal, create_process, escalate_ask, fail_goal_with_session_meta,
            reap_process_state, record_verdict, reply_ask, update_process_state,
        },
        phase2_wire::ProcessAskView,
        phase2b_wire::ReviewVerdictView,
        service::AgentOsKernel,
        wire::{GoalView, ProcessView},
    };
    use lockbay_core::{
        CapMask, ContextMode, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind,
        ProcessState, ResyncReason, ReviewFinding, ReviewVerdict, ReviewVerdictStatus,
        WorkspaceEventKind, WorkspaceId,
    };
    use lockbay_store::{
        Blackboard, NewGoal, NewProcess, NewProcessAsk, NewProcessVerdict, ProcessStatePatch,
        agent_sessions::NewAgentSessionMeta, usage::Limits,
    };
    use std::{
        error::Error,
        fs,
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };
    use tokio::sync::broadcast::error::TryRecvError;

    type TestResult = Result<(), Box<dyn Error>>;

    struct Fixture {
        _tmp: tempfile::TempDir,
        repo: PathBuf,
        db: PathBuf,
        ws: String,
        kernel: AgentOsKernel,
    }

    fn fixture() -> Result<Fixture, Box<dyn Error>> {
        let tmp = tempfile::tempdir()?;
        let repo = dunce::canonicalize(tmp.path())?;
        fs::create_dir_all(repo.join(".harness"))?;
        fs::create_dir_all(repo.join("data"))?;
        let db = repo.join(".harness/blackboard.db");
        drop(Blackboard::new(&db)?);
        let kernel = AgentOsKernel::new(repo.join("data"), 0, None);
        Ok(Fixture {
            _tmp: tmp,
            repo,
            db,
            ws: "ws-runtime-events".into(),
            kernel,
        })
    }

    fn new_goal(id: &str, ws: &str) -> Result<NewGoal, Box<dyn Error>> {
        Ok(NewGoal {
            goal_id: id.parse::<GoalId>()?,
            workspace_id: ws.into(),
            title: "Title lbp_SECRETTITLE1234".into(),
            prompt: "Prompt Bearer SECRETPROMPT5678".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: Limits::default(),
        })
    }

    fn new_process(
        id: &str,
        goal_id: &GoalId,
        kind: ProcessKind,
        parent_id: Option<&ProcessId>,
        depth: u32,
    ) -> Result<NewProcess, Box<dyn Error>> {
        let (isolation_mode, context_mode) = match kind {
            ProcessKind::Reviewer => (IsolationMode::SharedReadOnly, ContextMode::Fresh),
            ProcessKind::Probe => (IsolationMode::SharedReadOnly, ContextMode::Persistent),
            _ => (IsolationMode::SharedReadWrite, ContextMode::Persistent),
        };
        Ok(NewProcess {
            process_id: id.parse::<ProcessId>()?,
            goal_id: goal_id.clone(),
            parent_id: parent_id.cloned(),
            kind,
            isolation_mode,
            context_mode,
            cap_mask: CapMask::for_kind(kind),
            depth,
            generation: 1,
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            worktree_path: None,
        })
    }

    fn state_patch(next_state: ProcessState, summary: Option<&str>) -> ProcessStatePatch {
        ProcessStatePatch {
            next_state,
            worktree_path: None,
            snapshot_commit: None,
            exit_summary: summary.map(str::to_owned),
        }
    }

    #[test]
    fn full_state_change_events_match_views_and_redact_secrets() -> TestResult {
        let fx = fixture()?;
        let mut board = board_pool::checkout(&fx.db)?;
        let mut wakeups = fx.kernel.subscribe_workspace_wakeups();
        let goal = new_goal("goal-rt1", &fx.ws)?;
        let gid = goal.goal_id.clone();

        let created = create_goal(&fx.kernel.inner, &mut board, &goal, None)?;
        let wakeup = wakeups.try_recv()?;
        assert_eq!(wakeup.workspace_id, fx.ws);
        assert_eq!(wakeup.high_seq, 1);
        assert!(!wakeup.epoch.is_empty());

        let root = new_process("proc-rt-root1", &gid, ProcessKind::Root, None, 0)?;
        let root_pid = root.process_id.clone();
        let root_rec = create_process(&fx.kernel.inner, &mut board, &fx.ws, &root)?;
        let root_running = update_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Running, None),
        )?;

        let ask_in = NewProcessAsk {
            ask_id: "ask-rt1".into(),
            goal_id: gid.clone(),
            from_process_id: root_pid.clone(),
            to_process_id: None,
            question: "Question lbp_SECRETASK1234".into(),
        };
        let ask = create_ask(&fx.kernel.inner, &mut board, &fx.ws, &ask_in)?;
        let escalated = escalate_ask(&fx.kernel.inner, &mut board, &fx.ws, &ask.ask_id)?;
        let answered = reply_ask(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &ask.ask_id,
            "Answer Bearer SECRETANSWER9876",
        )?;

        let reviewer = new_process(
            "proc-rt-rev1",
            &gid,
            ProcessKind::Reviewer,
            Some(&root_pid),
            1,
        )?;
        let rev_pid = reviewer.process_id.clone();
        let rev_rec = create_process(&fx.kernel.inner, &mut board, &fx.ws, &reviewer)?;
        let _ = update_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &rev_pid,
            &state_patch(ProcessState::Running, None),
        )?;
        let verdict = record_verdict(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &NewProcessVerdict {
                verdict_id: "vrd-rt1".into(),
                goal_id: gid.clone(),
                reviewer_process_id: rev_pid.clone(),
                target_process_id: Some(root_pid.clone()),
                verdict: ReviewVerdict {
                    status: ReviewVerdictStatus::Pass,
                    summary: "Looks good lbp_SECRETVERDICT1234".into(),
                    findings: vec![ReviewFinding {
                        severity: "info".into(),
                        location: None,
                        message: "finding sk-projSECRETFINDING1234".into(),
                    }],
                },
                snapshot_commit: None,
            },
        )?;

        let failed_proc = update_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Failed, Some("stdout Bearer SECRETSTDOUT0000")),
        )?;
        let reaped_proc = reap_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Reaped, None),
        )?;
        let failed_goal = fail_goal_with_session_meta(
            &fx.kernel.inner,
            &mut board,
            &gid,
            "transient_process_crash",
            true,
        )?;
        let meta = board.get_agent_session_meta(&gid)?;
        let cancelled_asks = cancel_open_asks(&fx.kernel.inner, &mut board, &fx.ws, &root_pid)?;
        assert_eq!(cancelled_asks, 0);

        // 1) 唤醒逐条到位，最终 high_seq 与事件总数一致。
        let mut last_seq = wakeup.high_seq;
        while let Ok(ev) = wakeups.try_recv() {
            assert_eq!(ev.workspace_id, fx.ws);
            assert_eq!(ev.epoch, wakeup.epoch);
            assert_eq!(ev.high_seq, last_seq + 1);
            last_seq = ev.high_seq;
        }
        assert!(matches!(wakeups.try_recv(), Err(TryRecvError::Empty)));
        let total = last_seq;
        assert_eq!(total, 12);
        drop(board);

        // 2) 分页回放并逐帧核对类型与视图 payload。
        let page = fx.kernel.read_workspace_events_page(
            &fx.repo,
            &fx.ws,
            WorkspaceEventsQuery {
                client_epoch: Some(&wakeup.epoch),
                after_seq: Some(0),
                limit: 50,
            },
        )?;
        let WorkspaceControlPage::Events { frames, has_more } = page else {
            return Err("expected events page".into());
        };
        assert!(!has_more);
        assert_eq!(frames.len(), 12);
        for (index, frame) in frames.iter().enumerate() {
            assert_eq!(frame.seq, (index + 1).to_string());
            assert_eq!(frame.epoch, wakeup.epoch);
            assert_eq!(frame.payload_version, 1);
            assert_eq!(frame.workspace_id, fx.ws);
            assert!(frame.created_at_ms >= 0);
        }
        let goal_view = GoalView::from_record_with_meta(created.clone(), None, None);
        assert_eq!(frames[0].kind, WorkspaceEventKind::GoalUpdated);
        assert_eq!(frames[0].payload, serde_json::to_value(&goal_view)?);
        assert_eq!(frames[1].kind, WorkspaceEventKind::ProcessUpdated);
        assert_eq!(
            frames[1].payload,
            serde_json::to_value(ProcessView::from(root_rec.clone()))?
        );
        assert_eq!(
            frames[2].payload,
            serde_json::to_value(ProcessView::from(root_running))?
        );
        assert_eq!(frames[3].kind, WorkspaceEventKind::ProcessAskRequired);
        assert_eq!(
            frames[3].payload,
            serde_json::to_value(ProcessAskView::from(ask))?
        );
        assert_eq!(
            frames[4].payload,
            serde_json::to_value(ProcessAskView::from(escalated))?
        );
        assert_eq!(
            frames[5].payload,
            serde_json::to_value(ProcessAskView::from(answered))?
        );
        assert_eq!(frames[6].kind, WorkspaceEventKind::ProcessUpdated);
        assert_eq!(
            frames[6].payload,
            serde_json::to_value(ProcessView::from(rev_rec))?
        );
        assert_eq!(frames[8].kind, WorkspaceEventKind::ReviewCompleted);
        assert_eq!(
            frames[8].payload,
            serde_json::to_value(ReviewVerdictView::from(verdict))?
        );
        assert_eq!(
            frames[9].payload,
            serde_json::to_value(ProcessView::from(failed_proc))?
        );
        assert_eq!(frames[10].kind, WorkspaceEventKind::ProcessReaped);
        assert_eq!(
            frames[10].payload,
            serde_json::to_value(ProcessView::from(reaped_proc))?
        );
        assert_eq!(frames[11].kind, WorkspaceEventKind::GoalUpdated);
        let failed_view = GoalView::from_record_with_meta(failed_goal.clone(), None, meta.as_ref());
        assert_eq!(frames[11].payload, serde_json::to_value(&failed_view)?);
        assert_eq!(frames[11].payload["can_resume"], serde_json::json!(true));
        assert_eq!(
            frames[11].payload["resume_reason"],
            serde_json::json!("transient_process_crash")
        );

        // 3) 任何帧 payload 不得含令牌/原始输出。
        let whole = serde_json::to_string(&frames)?;
        for secret in [
            "SECRETTITLE1234",
            "SECRETPROMPT5678",
            "SECRETASK1234",
            "SECRETANSWER9876",
            "SECRETVERDICT1234",
            "SECRETFINDING1234",
            "SECRETSTDOUT0000",
        ] {
            assert!(!whole.contains(secret), "leaked secret {secret}");
        }

        // 4) 游标分页边界。
        let sub = fx.kernel.read_workspace_events_page(
            &fx.repo,
            &fx.ws,
            WorkspaceEventsQuery {
                client_epoch: Some(&wakeup.epoch),
                after_seq: Some(5),
                limit: 2,
            },
        )?;
        let WorkspaceControlPage::Events { frames, has_more } = sub else {
            return Err("expected sub page".into());
        };
        assert!(has_more);
        assert_eq!(frames[0].seq, "6");
        assert_eq!(frames[1].seq, "7");

        // 5) 线格式 enum 序列化精确对齐。
        let frame = WorkspaceControlWsFrame::Event(frames[1].clone());
        let text = serde_json::to_string(&frame)?;
        assert!(text.contains("\"type\":\"event\""), "{text}");
        assert!(text.contains("\"kind\":\"process_updated\""), "{text}");
        let resync = WorkspaceControlWsFrame::ResyncRequired(ResyncRequiredFrameView {
            workspace_id: fx.ws.clone(),
            epoch: wakeup.epoch.clone(),
            pruned_through: "0".into(),
            high_seq: "1".into(),
            reason: ResyncReason::MissingCursor,
        });
        let text = serde_json::to_string(&resync)?;
        assert!(text.contains("\"type\":\"resync_required\""), "{text}");
        assert!(text.contains("\"reason\":\"missing_cursor\""), "{text}");
        assert_eq!(
            serde_json::to_value(WorkspaceEventKind::ProcessAskRequired)?,
            serde_json::json!("process_ask_required")
        );
        Ok(())
    }

    #[test]
    fn rollback_keeps_high_seq_and_emits_no_wakeup() -> TestResult {
        let fx = fixture()?;
        let mut board = board_pool::checkout(&fx.db)?;
        let goal = new_goal("goal-rt2", &fx.ws)?;
        let gid = goal.goal_id.clone();
        let rec = create_goal(&fx.kernel.inner, &mut board, &goal, None)?;
        drop(board);
        let epoch = board_pool::checkout(&fx.db)?
            .ensure_workspace_event_head(&fx.ws)?
            .epoch;
        let mut wakeups = fx.kernel.subscribe_workspace_wakeups();

        let conn = rusqlite::Connection::open(&fx.db)?;
        conn.execute_batch(
            "CREATE TRIGGER rt_proc_stop BEFORE INSERT ON processes \
             BEGIN SELECT RAISE(ABORT,'rt proc stop'); END;",
        )?;
        let mut board = board_pool::checkout(&fx.db)?;
        let proc = new_process("proc-rt-roll1", &gid, ProcessKind::Root, None, 0)?;
        let err = create_process(&fx.kernel.inner, &mut board, &fx.ws, &proc)
            .err()
            .ok_or("expected rollback error")?;
        assert!(err.to_string().contains("rt proc stop"), "{err}");
        assert_eq!(
            board.ensure_workspace_event_head(&fx.ws)?.high_seq,
            1,
            "failed tx must not advance high_seq"
        );
        assert!(matches!(wakeups.try_recv(), Err(TryRecvError::Empty)));
        let page = board.read_workspace_events_page(&fx.ws, Some(&epoch), Some(0), 10)?;
        let lockbay_store::WorkspaceEventPage::Events { events, .. } = page else {
            return Err("expected events".into());
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].seq, 1);
        drop(board);

        conn.execute_batch("DROP TRIGGER rt_proc_stop;")?;
        let mut board = board_pool::checkout(&fx.db)?;
        let created = create_process(&fx.kernel.inner, &mut board, &fx.ws, &proc)?;
        assert_eq!(created.state, ProcessState::Starting);
        let wakeup = wakeups.try_recv()?;
        assert_eq!(wakeup.high_seq, 2, "next event continues without gap");
        let page = board.read_workspace_events_page(&fx.ws, Some(&epoch), Some(1), 10)?;
        let lockbay_store::WorkspaceEventPage::Events { events, .. } = page else {
            return Err("expected events".into());
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].seq, 2);
        assert_eq!(events[0].workspace_id, rec.workspace_id);
        Ok(())
    }

    #[test]
    fn snapshot_is_single_read_consistent_with_watermark() -> TestResult {
        let fx = fixture()?;
        let mut board = board_pool::checkout(&fx.db)?;
        let goal = new_goal("goal-rt3", &fx.ws)?;
        let gid = goal.goal_id.clone();
        create_goal(&fx.kernel.inner, &mut board, &goal, None)?;
        let root = new_process("proc-rt-root3", &gid, ProcessKind::Root, None, 0)?;
        let root_pid = root.process_id.clone();
        create_process(&fx.kernel.inner, &mut board, &fx.ws, &root)?;
        update_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Running, None),
        )?;
        let open = create_ask(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &NewProcessAsk {
                ask_id: "ask-rt-open".into(),
                goal_id: gid.clone(),
                from_process_id: root_pid.clone(),
                to_process_id: None,
                question: "open question".into(),
            },
        )?;
        let closed = create_ask(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &NewProcessAsk {
                ask_id: "ask-rt-closed".into(),
                goal_id: gid.clone(),
                from_process_id: root_pid.clone(),
                to_process_id: None,
                question: "closed question".into(),
            },
        )?;
        reply_ask(&fx.kernel.inner, &mut board, &fx.ws, &closed.ask_id, "done")?;
        update_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Failed, Some("boom")),
        )?;
        fail_goal_with_session_meta(
            &fx.kernel.inner,
            &mut board,
            &gid,
            "transient_process_crash",
            true,
        )?;
        let goal_rec = board.get_goal(&gid)?.ok_or("goal missing")?;
        let meta = board.get_agent_session_meta(&gid)?;
        let procs = board.list_processes(&gid)?;
        let head = board.ensure_workspace_event_head(&fx.ws)?;
        drop(board);

        let snapshot = fx
            .kernel
            .read_workspace_agent_os_snapshot(&fx.repo, &fx.ws)?;
        assert_eq!(snapshot.workspace_id, fx.ws);
        assert_eq!(snapshot.epoch, head.epoch);
        assert_eq!(snapshot.watermark, head.high_seq.to_string());
        assert_eq!(snapshot.pruned_through, "0");
        // 单读事务：watermark == head.high_seq == 事件总数。
        assert_eq!(head.high_seq, 8);
        assert_eq!(snapshot.goals.len(), 1);
        let expected_goal = GoalView::from_record_with_meta(goal_rec, None, meta.as_ref());
        assert_eq!(snapshot.goals[0], expected_goal);
        assert_eq!(snapshot.goals[0].root_process_id, None);
        assert!(snapshot.goals[0].can_resume);
        assert_eq!(
            snapshot.goals[0].resume_reason.as_deref(),
            Some("transient_process_crash")
        );
        assert_eq!(snapshot.processes.len(), procs.len());
        assert_eq!(snapshot.processes[0].process_id, root_pid.to_string());
        assert_eq!(snapshot.open_asks.len(), 1);
        assert_eq!(snapshot.open_asks[0].ask_id, open.ask_id);
        assert!(snapshot.verdicts.is_empty());

        // 无 DB 快照不创建数据库文件。
        let empty_repo = tempfile::tempdir()?;
        let empty = fx
            .kernel
            .read_workspace_agent_os_snapshot(empty_repo.path(), "ws-empty")?;
        assert_eq!(empty.epoch, "");
        assert_eq!(empty.watermark, "0");
        assert!(empty.goals.is_empty());
        assert!(!empty_repo.path().join(".harness/blackboard.db").exists());
        assert_eq!(
            WorkspaceEventKind::ReviewCompleted.as_str(),
            "review_completed"
        );
        Ok(())
    }

    #[test]
    fn prune_updates_metrics_and_forces_resync() -> TestResult {
        let fx = fixture()?;
        let mut board = board_pool::checkout(&fx.db)?;
        let goal = new_goal("goal-rt4", &fx.ws)?;
        let gid = goal.goal_id.clone();
        create_goal(&fx.kernel.inner, &mut board, &goal, None)?;
        let root = new_process("proc-rt-root4", &gid, ProcessKind::Root, None, 0)?;
        let root_pid = root.process_id.clone();
        create_process(&fx.kernel.inner, &mut board, &fx.ws, &root)?;
        update_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Running, None),
        )?;
        let head = board.ensure_workspace_event_head(&fx.ws)?;
        drop(board);
        assert_eq!(head.high_seq, 3);

        let before = fx.kernel.event_stream_metrics();
        assert_eq!(before.replay_reads, 0);
        let page = fx.kernel.read_workspace_events_page(
            &fx.repo,
            &fx.ws,
            WorkspaceEventsQuery {
                client_epoch: Some(&head.epoch),
                after_seq: Some(0),
                limit: 2,
            },
        )?;
        assert!(matches!(
            page,
            WorkspaceControlPage::Events { has_more: true, .. }
        ));
        let after_read = fx.kernel.event_stream_metrics();
        assert_eq!(after_read.replay_reads, before.replay_reads + 1);
        assert_eq!(after_read.resync_count, 0);

        let now_ms = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(i64::MAX);
        let policy = EventPrunePolicy {
            max_age_ms: i64::MAX,
            max_rows: 0,
            max_bytes: usize::MAX,
            batch_limit: 2,
        };
        let report = fx
            .kernel
            .prune_workspace_events(&fx.repo, &fx.ws, &policy, now_ms)?;
        assert_eq!(report.pruned_rows, 3);
        assert_eq!(report.batches, 2);
        assert_eq!(report.pruned_through, 3);
        assert_eq!(report.high_seq, 3);
        assert_eq!(report.remaining_rows, 0);
        assert_eq!(report.remaining_bytes, 0);
        assert!(report.pruned_bytes > 0);

        let after_prune = fx.kernel.event_stream_metrics();
        assert_eq!(after_prune.prune_runs, 1);
        assert_eq!(after_prune.pruned_rows, 3);
        assert_eq!(
            after_prune.pruned_bytes,
            u64::try_from(report.pruned_bytes).unwrap_or(u64::MAX)
        );
        fx.kernel.record_wakeup_fallback();
        assert_eq!(fx.kernel.event_stream_metrics().wakeup_missed_fallbacks, 1);

        let resync = fx.kernel.read_workspace_events_page(
            &fx.repo,
            &fx.ws,
            WorkspaceEventsQuery {
                client_epoch: Some(&head.epoch),
                after_seq: Some(0),
                limit: 10,
            },
        )?;
        let WorkspaceControlPage::ResyncRequired(frame) = resync else {
            return Err("expected resync".into());
        };
        assert_eq!(frame.reason, ResyncReason::Pruned);
        assert_eq!(frame.pruned_through, "3");
        assert_eq!(frame.high_seq, "3");
        assert_eq!(frame.epoch, head.epoch);
        assert_eq!(fx.kernel.event_stream_metrics().resync_count, 1);

        // 游标位于 pruned_through 仍合法且无剩余事件。
        let after_pruned = fx.kernel.read_workspace_events_page(
            &fx.repo,
            &fx.ws,
            WorkspaceEventsQuery {
                client_epoch: Some(&head.epoch),
                after_seq: Some(report.pruned_through),
                limit: 0,
            },
        )?;
        let WorkspaceControlPage::Events { frames, has_more } = after_pruned else {
            return Err("cursor at pruned_through must be valid".into());
        };
        assert!(frames.is_empty());
        assert!(!has_more);
        assert_eq!(
            fx.kernel.event_stream_metrics().replay_reads,
            after_read.replay_reads + 1
        );

        // 缺库分页按同一游标规则返回 ResyncRequired。
        let empty_repo = tempfile::tempdir()?;
        let missing = fx.kernel.read_workspace_events_page(
            empty_repo.path(),
            "ws-missing",
            WorkspaceEventsQuery {
                client_epoch: None,
                after_seq: None,
                limit: 10,
            },
        )?;
        let WorkspaceControlPage::ResyncRequired(frame) = missing else {
            return Err("expected missing_cursor".into());
        };
        assert_eq!(frame.reason, ResyncReason::MissingCursor);
        assert_eq!(frame.high_seq, "0");
        assert_eq!(fx.kernel.event_stream_metrics().resync_count, 2);
        Ok(())
    }

    #[test]
    fn cancel_goal_rejects_terminal_goal_without_touching_meta_or_events() -> TestResult {
        let fx = fixture()?;
        let mut board = board_pool::checkout(&fx.db)?;
        let goal = new_goal("goal-rt-cancel-failed", &fx.ws)?;
        let gid = goal.goal_id.clone();
        create_goal(&fx.kernel.inner, &mut board, &goal, None)?;
        let root = new_process("proc-rt-cancel-failed", &gid, ProcessKind::Root, None, 0)?;
        create_process(&fx.kernel.inner, &mut board, &fx.ws, &root)?;
        fail_goal_with_session_meta(
            &fx.kernel.inner,
            &mut board,
            &gid,
            "transient_process_crash",
            true,
        )?;
        let before_meta = board.get_agent_session_meta(&gid)?.ok_or("meta missing")?;
        let before_head = board.ensure_workspace_event_head(&fx.ws)?;
        drop(board);

        let err = fx.kernel.cancel_goal(&fx.repo, &gid);
        assert!(
            matches!(err, Err(crate::artifacts::ArtifactError::Conflict(_))),
            "{err:?}"
        );

        let board = board_pool::checkout(&fx.db)?;
        let goal_rec = board.get_goal(&gid)?.ok_or("goal missing")?;
        assert_eq!(goal_rec.state, lockbay_core::GoalState::Failed);
        let after_meta = board.get_agent_session_meta(&gid)?.ok_or("meta missing")?;
        assert_eq!(after_meta, before_meta);
        assert!(after_meta.resumable);
        assert_eq!(
            after_meta.failure_reason.as_deref(),
            Some("transient_process_crash")
        );
        let view = GoalView::from_record_with_meta(goal_rec, None, Some(&after_meta));
        assert!(view.can_resume);
        assert_eq!(
            view.resume_reason.as_deref(),
            Some("transient_process_crash")
        );
        let after_head = board.ensure_workspace_event_head(&fx.ws)?;
        assert_eq!(after_head.high_seq, before_head.high_seq);
        Ok(())
    }

    #[test]
    fn cancel_goal_on_active_goal_updates_state_meta_and_event_atomically() -> TestResult {
        let fx = fixture()?;
        let ws = WorkspaceId::for_resolved_root(fx.repo.to_str().ok_or("repo str")?).to_string();
        let mut board = board_pool::checkout(&fx.db)?;
        let goal = new_goal("goal-rt-cancel-active", &ws)?;
        let gid = goal.goal_id.clone();
        let seed = NewAgentSessionMeta {
            goal_id: gid.clone(),
            process_id: Some("proc-rt-seed".into()),
            source_goal_id: None,
            provider_session_id: None,
            failure_reason: None,
            confirmed_seq: 0,
            idempotency_key: None,
            resumable: true,
            max_turns: Some(7),
            context_threshold_pct: Some(80),
            max_exec_ms: None,
        };
        create_goal(&fx.kernel.inner, &mut board, &goal, Some(&seed))?;
        let before = board.ensure_workspace_event_head(&ws)?;
        drop(board);

        let view = fx.kernel.cancel_goal(&fx.repo, &gid)?;
        assert_eq!(view.state, "CANCELLED");
        assert_eq!(view.root_process_id, None);
        assert!(!view.can_resume);
        assert_eq!(view.resume_reason.as_deref(), Some("cancelled"));

        let board = board_pool::checkout(&fx.db)?;
        let head = board.ensure_workspace_event_head(&ws)?;
        assert_eq!(head.high_seq, before.high_seq + 1);
        let page = board.read_workspace_events_page(
            &ws,
            Some(&before.epoch),
            Some(before.high_seq),
            10,
        )?;
        let lockbay_store::WorkspaceEventPage::Events { events, .. } = page else {
            return Err("expected events".into());
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, WorkspaceEventKind::GoalUpdated);
        let payload: serde_json::Value = serde_json::from_str(&events[0].payload_json)?;
        assert_eq!(payload, serde_json::to_value(&view)?);
        let meta = board.get_agent_session_meta(&gid)?.ok_or("meta missing")?;
        assert!(!meta.resumable);
        assert_eq!(meta.failure_reason.as_deref(), Some("cancelled"));
        assert_eq!(meta.process_id.as_deref(), Some("proc-rt-seed"));
        assert_eq!(meta.max_turns, Some(7));
        let goal_rec = board.get_goal(&gid)?.ok_or("goal missing")?;
        assert_eq!(goal_rec.state, lockbay_core::GoalState::Cancelled);
        Ok(())
    }

    #[test]
    fn snapshot_root_process_id_is_none_for_terminal_goal_and_matches_events() -> TestResult {
        let fx = fixture()?;
        let mut board = board_pool::checkout(&fx.db)?;
        let goal = new_goal("goal-rt-root-live", &fx.ws)?;
        let gid = goal.goal_id.clone();
        create_goal(&fx.kernel.inner, &mut board, &goal, None)?;
        let root = new_process("proc-rt-root-live", &gid, ProcessKind::Root, None, 0)?;
        let root_pid = root.process_id.clone();
        create_process(&fx.kernel.inner, &mut board, &fx.ws, &root)?;
        update_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Running, None),
        )?;
        let live_snap = fx
            .kernel
            .read_workspace_agent_os_snapshot(&fx.repo, &fx.ws)?;
        assert_eq!(
            live_snap.goals[0].root_process_id.as_deref(),
            Some(root_pid.as_str())
        );
        update_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Failed, Some("boom")),
        )?;
        reap_process_state(
            &fx.kernel.inner,
            &mut board,
            &fx.ws,
            &root_pid,
            &state_patch(ProcessState::Reaped, None),
        )?;
        fail_goal_with_session_meta(
            &fx.kernel.inner,
            &mut board,
            &gid,
            "transient_process_crash",
            true,
        )?;
        let head = board.ensure_workspace_event_head(&fx.ws)?;
        drop(board);

        let snap = fx
            .kernel
            .read_workspace_agent_os_snapshot(&fx.repo, &fx.ws)?;
        assert_eq!(snap.goals[0].root_process_id, None);
        let listed = fx.kernel.list_goals(&fx.ws, &fx.repo)?;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].root_process_id, None);
        assert_eq!(snap.goals[0], listed[0]);

        let board = board_pool::checkout(&fx.db)?;
        let page = board.read_workspace_events_page(&fx.ws, Some(&head.epoch), Some(0), 100)?;
        let lockbay_store::WorkspaceEventPage::Events { events, .. } = page else {
            return Err("expected events".into());
        };
        let last_goal_event = events
            .iter()
            .rev()
            .find(|ev| ev.kind == WorkspaceEventKind::GoalUpdated)
            .ok_or("missing goal_updated")?;
        let payload: serde_json::Value = serde_json::from_str(&last_goal_event.payload_json)?;
        assert_eq!(payload["state"], "FAILED");
        assert!(payload["root_process_id"].is_null());
        Ok(())
    }
}
