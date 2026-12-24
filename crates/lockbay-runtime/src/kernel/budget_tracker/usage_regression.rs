#[cfg(test)]
mod tests {
    use crate::kernel::{
        budget_guard::budget_exhausted,
        budget_tracker::{
            UsageSession, UsageStatus, clear_process_usage_state, flush_pending_usage,
        },
        drivers::driver_for,
        exec_events::{consume_stdout_chunk, finish_pipeline},
        exec_output::OutputPipeline,
        input_queue::StartupGate,
        monitor_io::{LineControl, OutputContext},
        service::AgentOsKernel,
        token::ProcessClaims,
    };
    use lockbay_core::{
        CapMask, ContextMode, EndReason, ExecKey, GoalId, IsolationMode, PermissionMode, ProcessId,
        ProcessKind, UsageCharge, UsageReport, UsageSettlement,
    };
    use lockbay_store::{
        Blackboard, NewGoal, NewProcess,
        usage::{Limits, UsageAggregate},
    };
    use std::path::PathBuf;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    struct Fixture {
        temp: tempfile::TempDir,
        kernel: AgentOsKernel,
        db: PathBuf,
        goal_id: GoalId,
        proc_id: ProcessId,
        ctx: OutputContext,
    }

    fn fixture() -> Fixture {
        let temp = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let repo = temp.path().to_path_buf();
        let db = repo.join(".harness/blackboard.db");
        std::fs::create_dir_all(repo.join(".harness")).unwrap_or_else(|e| panic!("{e}"));
        let goal_id: GoalId = "goal-orch0001".parse().unwrap_or_else(|e| panic!("{e}"));
        let proc_id: ProcessId = "proc-orch0001".parse().unwrap_or_else(|e| panic!("{e}"));
        let mut board = Blackboard::new(&db).unwrap_or_else(|e| panic!("{e}"));
        board
            .create_goal(&NewGoal {
                goal_id: goal_id.clone(),
                workspace_id: "ws-0123456789ab".into(),
                title: "t".into(),
                prompt: "p".into(),
                permission_mode: PermissionMode::Auto,
                isolation_mode: IsolationMode::SharedReadWrite,
                model_name: None,
                reasoning_effort: None,
                reference_dirs: Vec::new(),
                usage_limits: Limits::default(),
            })
            .unwrap_or_else(|e| panic!("{e}"));
        board
            .create_process(&NewProcess {
                process_id: proc_id.clone(),
                goal_id: goal_id.clone(),
                parent_id: None,
                kind: ProcessKind::Root,
                isolation_mode: IsolationMode::SharedReadWrite,
                context_mode: ContextMode::Persistent,
                cap_mask: CapMask::for_kind(ProcessKind::Root),
                depth: 0,
                generation: 2,
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                worktree_path: None,
            })
            .unwrap_or_else(|e| panic!("{e}"));
        drop(board);
        let kernel = AgentOsKernel::new(temp.path().join("data"), 0, None);
        let gate = StartupGate::new();
        gate.commit();
        let ctx = OutputContext {
            db_path: db.clone(),
            goal_id: goal_id.clone(),
            proc_id: proc_id.clone(),
            repo_root: repo,
            terminals: Default::default(),
            context_threshold_pct: 80,
            workspace_id: "ws-0123456789ab".into(),
            process_log: None,
            root_exec: Some((2, 7, gate)),
        };
        Fixture {
            temp,
            kernel,
            db,
            goal_id,
            proc_id,
            ctx,
        }
    }

    fn real(f: &Fixture, seq: u64) -> OutputPipeline {
        OutputPipeline::from_driver(
            driver_for("claude").unwrap_or_else(|e| panic!("{e}")),
            ExecKey::new(f.goal_id.clone(), f.proc_id.clone(), 2, seq),
            None,
        )
    }

    fn send(f: &Fixture, p: &mut OutputPipeline, line: &str) -> bool {
        matches!(
            consume_stdout_chunk(&f.kernel.inner, &f.ctx, p, &format!("{line}\n"))
                .unwrap_or_else(|e| panic!("{e}")),
            LineControl::Continue
        )
    }

    fn end(f: &Fixture, p: &mut OutputPipeline) {
        assert!(matches!(
            finish_pipeline(&f.kernel.inner, &f.ctx, p, EndReason::Eof)
                .unwrap_or_else(|e| panic!("{e}")),
            LineControl::Continue
        ));
        flush_pending_usage(&f.db, &f.goal_id, &f.proc_id).unwrap_or_else(|e| panic!("{e}"));
    }

    fn agg(f: &Fixture) -> UsageAggregate {
        Blackboard::read_snapshot(&f.db)
            .unwrap_or_else(|e| panic!("{e}"))
            .goal_usage_report(&f.goal_id)
            .unwrap_or_else(|e| panic!("{e}"))
    }

    fn limit(f: &Fixture) {
        rusqlite::Connection::open(&f.db)
            .unwrap_or_else(|e| panic!("{e}"))
            .execute(
                "INSERT OR REPLACE INTO goal_meter_limits(goal_id,tokens,currency,minor) \
                 VALUES(?1,100,'USD',10)",
                [f.goal_id.as_str()],
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(agg(f).limits.tokens, Some(100));
    }

    fn single(id: &str, tokens: i64, minor: i64) -> UsageSettlement {
        UsageSettlement {
            request_id: id.into(),
            tokens: UsageReport::Exact(tokens),
            cost: UsageReport::Exact(
                UsageCharge::new("USD", minor).unwrap_or_else(|e| panic!("{e}")),
            ),
        }
    }

    #[test]
    fn subcent_and_halfcent_accumulate_residual_without_double_counting_duplicates() {
        let f = fixture();
        for seq in 1..=3 {
            let mut p = real(&f, seq);
            for _ in 0..2 {
                assert!(send(
                    &f,
                    &mut p,
                    r#"{"type":"result","usage":{"total_tokens":3},"total_cost_usd":0.004}"#
                ));
            }
            end(&f, &mut p);
        }
        let a = agg(&f);
        assert_eq!((a.requests, a.tokens, a.costs["USD"]), (3, Some(9), 1));

        let g = fixture();
        for seq in 1..=2 {
            let mut p = real(&g, seq);
            assert!(send(
                &g,
                &mut p,
                r#"{"type":"result","usage":{"total_tokens":10},"total_cost_usd":0.015}"#
            ));
            end(&g, &mut p);
        }
        assert_eq!(agg(&g).costs["USD"], 3);
    }

    #[test]
    fn zero_usage_is_preserved_and_estimated_flush_keeps_precision() {
        let f = fixture();
        limit(&f);
        let mut p = real(&f, 7);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"result","usage":{"total_tokens":0}}"#
        ));
        end(&f, &mut p);
        let a = agg(&f);
        assert_eq!(
            (a.requests, a.tokens, a.missing_cost, a.pending()),
            (1, Some(0), 1, true)
        );

        let g = fixture();
        let mut q = real(&g, 7);
        assert!(send(
            &g,
            &mut q,
            r#"{"type":"assistant","estimated":true,"message":{"usage":{"total_tokens":9}}}"#
        ));
        end(&g, &mut q);
        assert_eq!(agg(&g).estimated_tokens_count, 1);
    }

    #[test]
    fn explicit_ids_late_corrections_and_replays_are_stable() {
        let f = fixture();
        let mut p = real(&f, 7);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"usage","request_id":"one","tokens":10,"cost_minor":2,"estimated":true}"#
        ));
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"usage","request_id":"one","tokens":8,"cost_minor":1}"#
        ));
        end(&f, &mut p);
        let a = agg(&f);
        assert_eq!(
            (
                a.requests,
                a.tokens,
                a.costs["USD"],
                a.estimated_tokens_count
            ),
            (1, Some(8), 1, 0)
        );

        let g = fixture();
        for seq in 1..=2 {
            let mut q = real(&g, seq);
            assert!(send(
                &g,
                &mut q,
                r#"{"type":"result","uuid":"u-stable","total_cost_usd":0.01,"usage":{"total_tokens":8}}"#
            ));
            end(&g, &mut q);
        }
        assert_eq!(agg(&g).requests, 1);

        let h = fixture();
        let mut r = real(&h, 7);
        assert!(send(
            &h,
            &mut r,
            r#"{"type":"assistant","message":{"id":"msg-A","usage":{"input_tokens":10}}}"#
        ));
        let row = r#"{"type":"result","uuid":"r1","cost_minor":2}"#;
        assert!(send(&h, &mut r, row));
        assert!(send(&h, &mut r, row));

        let k = fixture();
        let mut s = real(&k, 7);
        assert!(send(
            &k,
            &mut s,
            r#"{"type":"assistant","message":{"id":"a","usage":{"total_tokens":10}}}"#
        ));
        let line = r#"{"type":"result","uuid":"rr","usage":{"total_tokens":11},"cost_minor":2}"#;
        assert!(send(&k, &mut s, line));
        assert!(send(&k, &mut s, line));
    }

    #[test]
    fn pending_correct_allows_admitted_key_and_blocks_new_keys() -> TestResult {
        let f = fixture();
        limit(&f);
        let board = Blackboard::new(&f.db)?;
        board.admit_pending_usage(f.proc_id.as_str(), f.goal_id.as_str(), "p")?;
        drop(board);
        clear_process_usage_state(&f.db, &f.proc_id);
        let mut session = UsageSession::new(&f.db, &f.goal_id, &f.proc_id);
        assert!(session.ingest_settlement(&single("new", 1, 1)).is_err());
        assert!(session.ingest_settlement(&single("p", 7, 1)).is_ok());
        Ok(())
    }

    #[test]
    fn missing_turns_finalize_per_execution_and_gate_handoff() -> TestResult {
        let f = fixture();
        limit(&f);
        let mut p = real(&f, 6);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"result","usage":{"total_tokens":9},"cost_minor":2}"#
        ));
        end(&f, &mut p);
        assert_eq!(agg(&f).requests, 1);
        let mut q = real(&f, 7);
        assert!(send(
            &f,
            &mut q,
            r#"{"type":"error","message":"aborted before usage"}"#
        ));
        end(&f, &mut q);
        end(&f, &mut q);
        let a = agg(&f);
        assert_eq!(
            (a.requests, a.missing_tokens, a.missing_cost, a.pending()),
            (2, 1, 1, true)
        );
        assert!(
            UsageSession::new(&f.db, &f.goal_id, &f.proc_id)
                .ingest_settlement(&single("next", 1, 1))
                .is_err()
        );

        let g = fixture();
        limit(&g);
        let mut h = real(&g, 7);
        end(&g, &mut h);
        end(&g, &mut h);
        let first = agg(&g);
        assert_eq!(
            (first.requests, first.missing_tokens, first.missing_cost),
            (1, 1, 1)
        );
        assert!(first.pending());
        let board = Blackboard::new(&g.db)?;
        assert!(
            board
                .admit_pending_usage(g.proc_id.as_str(), g.goal_id.as_str(), "next")
                .is_err()
        );
        assert!(budget_exhausted(&board, &g.db, &g.goal_id, &g.proc_id)?);

        let k = fixture();
        let board = Blackboard::new(&k.db)?;
        let mut m = real(&k, 7);
        let id = m.missing_turn_request_id();
        board.admit_pending_usage(k.proc_id.as_str(), k.goal_id.as_str(), &id)?;
        end(&k, &mut m);
        let a = agg(&k);
        assert_eq!((a.requests, a.pending), (1, 0));
        Ok(())
    }

    #[test]
    fn bad_db_finish_propagates_error_and_empty_report_is_finalized() -> TestResult {
        let f = fixture();
        limit(&f);
        let mut p = real(&f, 7);
        rusqlite::Connection::open(&f.db)?
            .execute_batch("ALTER TABLE process_meter_requests RENAME COLUMN tokens TO broken;")?;
        assert!(!matches!(
            finish_pipeline(&f.kernel.inner, &f.ctx, &mut p, EndReason::Eof),
            Ok(LineControl::Continue)
        ));

        let g = fixture();
        let mut q = real(&g, 7);
        assert!(send(&g, &mut q, r#"{"type":"result","usage":{}}"#));
        end(&g, &mut q);
        let a = agg(&g);
        assert_eq!((a.requests, a.missing_tokens, a.missing_cost), (1, 1, 1));
        Ok(())
    }

    #[test]
    fn child_spawn_budget_gate_blocks_missing_usage() -> TestResult {
        let f = fixture();
        limit(&f);
        let claims = ProcessClaims {
            workspace_id: "ws-0123456789ab".into(),
            goal_id: f.goal_id.clone(),
            process_id: f.proc_id.clone(),
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            depth: 0,
            generation: 1,
            exec_seq: 1,
            issued_at: chrono::Utc::now(),
        };
        let root = f.temp.path();
        crate::kernel::child_preauth::ensure_budget_allows_child(&claims, root)?;
        let mut p = real(&f, 7);
        end(&f, &mut p);
        assert!(agg(&f).pending());
        let err = crate::kernel::child_preauth::ensure_budget_allows_child(&claims, root)
            .err()
            .unwrap_or_else(|| panic!("missing usage must block child spawn"));
        assert!(err.to_string().contains("budget"), "{err}");
        Ok(())
    }

    #[test]
    fn usage_status_exposes_applied_and_duplicate() -> TestResult {
        let f = fixture();
        let mut session = UsageSession::new(&f.db, &f.goal_id, &f.proc_id);
        assert_eq!(
            session.ingest_settlement(&single("k", 1, 1))?,
            UsageStatus::Applied
        );
        assert_eq!(
            session.ingest_settlement(&single("k", 1, 1))?,
            UsageStatus::Duplicate
        );
        Ok(())
    }

    #[test]
    fn decimal_upgrade_recomputes_exact_cost_and_trips_limit() {
        let f = fixture();
        limit(&f);
        let mut p = real(&f, 7);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"usage","request_id":"a","tokens":2,"cost_usd":0.01,"estimated":true}"#
        ));
        let continued = send(
            &f,
            &mut p,
            r#"{"type":"usage","request_id":"a","tokens":2,"cost_usd":0.12}"#,
        );
        let a = agg(&f);
        assert_eq!(
            (
                a.requests,
                a.costs["USD"],
                a.estimated_cost_count,
                a.exhausted()
            ),
            (1, 12, 0, true)
        );
        assert!(!continued, "exhausted goal must stop consumption");
    }

    #[test]
    fn decimal_conflict_is_rejected_and_stops_consumption() {
        let f = fixture();
        let mut p = real(&f, 7);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"usage","request_id":"x","tokens":1,"total_cost_usd":0.01}"#
        ));
        let continued = send(
            &f,
            &mut p,
            r#"{"type":"usage","request_id":"x","tokens":1,"total_cost_usd":0.09}"#,
        );
        let a = agg(&f);
        assert!(
            !continued,
            "same-precision cost conflict must stop consumption"
        );
        assert_eq!((a.requests, a.costs["USD"]), (1, 1));
    }

    #[test]
    fn assistant_zero_and_empty_report_are_preserved_on_abnormal_flush() {
        let zero = fixture();
        limit(&zero);
        let mut p = real(&zero, 7);
        assert!(send(
            &zero,
            &mut p,
            r#"{"type":"assistant","message":{"usage":{"total_tokens":0}}}"#
        ));
        end(&zero, &mut p);
        let a = agg(&zero);
        assert_eq!(
            (a.requests, a.tokens, a.missing_cost, a.pending()),
            (1, Some(0), 1, true)
        );

        let empty = fixture();
        limit(&empty);
        let mut q = real(&empty, 7);
        assert!(send(
            &empty,
            &mut q,
            r#"{"type":"assistant","message":{"usage":{}}}"#
        ));
        end(&empty, &mut q);
        let b = agg(&empty);
        assert_eq!(
            (b.requests, b.missing_tokens, b.missing_cost, b.pending()),
            (1, 1, 1, true)
        );
    }

    #[test]
    fn repeat_residual_replays_do_not_advance_rounding() {
        let f = fixture();
        for (n, id) in ["a", "a", "b", "b", "c", "c", "d", "d"].iter().enumerate() {
            let mut p = real(&f, n as u64 + 1);
            let line = format!(
                r#"{{"type":"result","uuid":"{id}","total_cost_usd":0.004,"usage":{{"total_tokens":8}}}}"#
            );
            assert!(send(&f, &mut p, &line));
            end(&f, &mut p);
        }
        let a = agg(&f);
        assert_eq!((a.requests, a.tokens, a.costs["USD"]), (4, Some(32), 2));
    }

    #[test]
    fn p1r3_assistant_upgrade() {
        let f = fixture();
        limit(&f);
        let mut p = real(&f, 7);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"assistant","message":{"id":"m","usage":{"total_tokens":2}},"cost_usd":0.01,"estimated":true}"#
        ));
        let continued = send(
            &f,
            &mut p,
            r#"{"type":"assistant","message":{"id":"m","usage":{"total_tokens":2}},"cost_usd":0.12}"#,
        );
        let a = agg(&f);
        assert_eq!(
            (
                continued,
                a.requests,
                a.costs["USD"],
                a.estimated_cost_count,
                a.exhausted()
            ),
            (false, 1, 12, 0, true)
        );
    }

    #[test]
    fn p1r3_assistant_conflict() {
        let f = fixture();
        let mut p = real(&f, 7);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"assistant","message":{"id":"m","usage":{"total_tokens":1}},"cost_usd":0.01}"#
        ));
        let continued = send(
            &f,
            &mut p,
            r#"{"type":"assistant","message":{"id":"m","usage":{"total_tokens":1}},"cost_usd":0.09}"#,
        );
        let a = agg(&f);
        assert!(!continued);
        assert_eq!((a.requests, a.costs["USD"]), (1, 1));
    }

    #[test]
    fn p1r3_same_minor_conflict() {
        for clear in [false, true] {
            let f = fixture();
            let mut p = real(&f, 7);
            assert!(send(
                &f,
                &mut p,
                r#"{"type":"usage","request_id":"x","tokens":1,"cost_usd":0.011}"#
            ));
            if clear {
                clear_process_usage_state(&f.db, &f.proc_id);
            }
            let continued = send(
                &f,
                &mut p,
                r#"{"type":"usage","request_id":"x","tokens":1,"cost_usd":0.012}"#,
            );
            let a = agg(&f);
            assert!(!continued, "clear={clear}");
            assert_eq!((a.requests, a.costs["USD"]), (1, 1));
        }
    }

    #[test]
    fn p1r3_replay_after_clear() {
        let f = fixture();
        let mut p = real(&f, 7);
        for id in ["a", "b"] {
            let line =
                format!(r#"{{"type":"usage","request_id":"{id}","tokens":1,"cost_usd":0.004}}"#);
            assert!(send(&f, &mut p, &line));
        }
        let before = agg(&f);
        assert_eq!((before.requests, before.costs["USD"]), (2, 1));
        clear_process_usage_state(&f.db, &f.proc_id);
        let continued = send(
            &f,
            &mut p,
            r#"{"type":"usage","request_id":"b","tokens":1,"cost_usd":0.004}"#,
        );
        let after = agg(&f);
        assert!(continued);
        assert_eq!((after.requests, after.costs["USD"]), (2, 1));
    }

    #[test]
    fn p1r3_assistant_estimated_zero() {
        let f = fixture();
        limit(&f);
        let mut p = real(&f, 7);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"assistant","message":{"usage":{"total_tokens":0}},"estimated":true}"#
        ));
        end(&f, &mut p);
        let a = agg(&f);
        assert_eq!(
            (
                a.requests,
                a.tokens,
                a.estimated_tokens_count,
                a.missing_cost,
                a.pending()
            ),
            (1, Some(0), 1, 1, true)
        );
    }

    #[test]
    fn p1r4_raw_residual_after_replay() {
        for clear in [false, true] {
            let f = fixture();
            let mut p = real(&f, 7);
            let a = r#"{"type":"usage","request_id":"a","tokens":1,"cost_usd":0.004}"#;
            assert!(send(&f, &mut p, a));
            if clear {
                clear_process_usage_state(&f.db, &f.proc_id);
            }
            assert!(send(&f, &mut p, a));
            assert!(send(
                &f,
                &mut p,
                r#"{"type":"usage","request_id":"b","tokens":1,"cost_usd":0.004}"#
            ));
            let report = agg(&f);
            assert_eq!(
                (report.requests, report.costs["USD"]),
                (2, 1),
                "clear={clear}"
            );
        }
    }

    #[test]
    fn p1r4_raw_budget_after_replay() {
        for clear in [false, true] {
            let f = fixture();
            limit(&f);
            let mut p = real(&f, 7);
            let a = r#"{"type":"usage","request_id":"a","tokens":1,"cost_usd":0.004}"#;
            assert!(send(&f, &mut p, a));
            if clear {
                clear_process_usage_state(&f.db, &f.proc_id);
            }
            assert!(send(&f, &mut p, a));
            let continued = send(
                &f,
                &mut p,
                r#"{"type":"usage","request_id":"b","tokens":1,"cost_usd":0.094}"#,
            );
            let report = agg(&f);
            assert_eq!(
                (
                    continued,
                    report.requests,
                    report.costs["USD"],
                    report.exhausted()
                ),
                (false, 2, 10, true),
                "clear={clear}"
            );
        }
    }

    #[test]
    fn p1r4_exact_budget_boundary() {
        for clear in [false, true] {
            let f = fixture();
            limit(&f);
            let mut p = real(&f, 7);
            for id in ["a", "b"] {
                let row = format!(
                    r#"{{"type":"usage","request_id":"{id}","tokens":1,"cost_usd":0.004}}"#
                );
                assert!(send(&f, &mut p, &row));
                if clear {
                    clear_process_usage_state(&f.db, &f.proc_id);
                }
                assert!(send(&f, &mut p, &row));
            }
            let continued = send(
                &f,
                &mut p,
                r#"{"type":"usage","request_id":"c","tokens":1,"cost_usd":0.092}"#,
            );
            let report = agg(&f);
            assert_eq!(
                (
                    continued,
                    report.requests,
                    report.costs["USD"],
                    report.exhausted()
                ),
                (false, 3, 10, true),
                "clear={clear}"
            );
        }
    }

    #[test]
    fn p1r4_assistant_missing_then_cost() {
        let f = fixture();
        let mut p = real(&f, 7);
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"assistant","message":{"id":"m","usage":{"total_tokens":2}}}"#
        ));
        assert!(send(
            &f,
            &mut p,
            r#"{"type":"assistant","message":{"id":"m","usage":{"total_tokens":2}},"cost_usd":0.01}"#
        ));
        end(&f, &mut p);
        let report = agg(&f);
        assert_eq!(
            (report.requests, report.tokens, report.missing_cost),
            (1, Some(2), 0)
        );

        let g = fixture();
        let mut q = real(&g, 7);
        assert!(send(
            &g,
            &mut q,
            r#"{"type":"assistant","message":{"id":"a","usage":{"total_tokens":2}}}"#
        ));
        assert!(send(
            &g,
            &mut q,
            r#"{"type":"assistant","message":{"id":"b","usage":{"total_tokens":3}}}"#
        ));
        assert!(send(
            &g,
            &mut q,
            r#"{"type":"assistant","message":{"id":"a","usage":{"total_tokens":2}},"cost_usd":0.01}"#
        ));
        end(&g, &mut q);
        let other = agg(&g);
        assert_eq!(
            (other.requests, other.tokens, other.missing_cost),
            (2, Some(5), 1),
            "settling a must keep b's stash"
        );
    }
}
