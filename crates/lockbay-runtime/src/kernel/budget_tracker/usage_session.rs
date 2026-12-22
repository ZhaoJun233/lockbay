use super::{
    UsageStatus,
    usage_meter::MeterCtx,
    usage_state::{clear_state, peek_state, with_state},
};
#[cfg(test)]
use super::{
    usage_flow::{
        ClaudeMessageInput, ClaudeResultInput, Settlement, handle_claude_message,
        handle_claude_result, settle_event,
    },
    usage_parse::{ParsedEvent, parse_event_scoped},
};
use lockbay_core::{GoalId, ProcessId, UsagePrecision, UsageReport, UsageSettlement};
use lockbay_store::BoardError;
#[cfg(test)]
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::Path;

/// Parse one projected stdout line, merge token/cost into a single idempotent admit/settle request.
#[cfg(test)]
pub(crate) fn ingest_stdout_usage(
    db: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
    exec_id: &str,
    line: &str,
) -> Result<UsageStatus, BoardError> {
    let trimmed = line.trim();
    if !trimmed.starts_with('{') {
        return Ok(UsageStatus::NoUsage);
    }
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        return Ok(UsageStatus::NoUsage);
    };
    let scope = format!(
        "goal={};proc={};exec={exec_id}",
        goal_id.as_str(),
        proc_id.as_str()
    );
    let Some(event) = parse_event_scoped(&val, Some(&scope)) else {
        return Ok(UsageStatus::NoUsage);
    };
    let mut board = crate::kernel::board_pool::checkout(db)?;
    with_state(db, proc_id, |state| {
        let mut ctx = MeterCtx {
            board: &mut board,
            state,
            goal_id,
            proc_id,
            db,
        };
        match event {
            ParsedEvent::Immediate { key, tokens, cost } => {
                settle_event(&mut ctx, Settlement { key, tokens, cost })
            }
            ParsedEvent::ClaudeMessage { key, tokens, cost } => {
                handle_claude_message(&mut ctx, ClaudeMessageInput { key, tokens, cost })
            }
            ParsedEvent::ClaudeResult { key, tokens, cost } => {
                handle_claude_result(&mut ctx, ClaudeResultInput { key, tokens, cost })
            }
        }
    })
}

/// Flush deferred Claude token totals on abnormal exit/turn close as a visible missing-cost gap.
#[allow(dead_code)]
pub(crate) fn flush_pending_usage(
    db: &Path,
    goal_id: &GoalId,
    proc_id: &ProcessId,
) -> Result<bool, BoardError> {
    let mut board = crate::kernel::board_pool::checkout(db)?;
    with_state(db, proc_id, |state| {
        let Some((pending, precision)) = state.pending_total() else {
            return Ok(false);
        };
        let seq = state.flush_seq.wrapping_add(1);
        let mut hasher = Sha256::new();
        hasher.update(proc_id.as_str().as_bytes());
        hasher.update([0]);
        hasher.update(seq.to_string().as_bytes());
        let digest = format!("{:x}", hasher.finalize());
        let short = digest.get(..32).unwrap_or(digest.as_str());
        let key = format!("lb1:claude-flush:{short}");
        let tokens = match precision {
            UsagePrecision::Estimated => UsageReport::Estimated(pending),
            _ => UsageReport::Exact(pending),
        };
        let settlement = UsageSettlement {
            request_id: key,
            tokens,
            cost: UsageReport::Missing,
        };
        let mut ctx = MeterCtx {
            board: &mut board,
            state,
            goal_id,
            proc_id,
            db,
        };
        let status = ctx.apply_flush(&settlement)?;
        if matches!(status, UsageStatus::NoUsage) {
            return Ok(false);
        }
        ctx.state.clear_pending();
        ctx.state.flush_seq = seq;
        ctx.state.claude_tokens_settled = false;
        Ok(true)
    })
}

/// Drop per-process accumulator state after reap/finalize (wiring hook for closure).
#[allow(dead_code)]
pub(crate) fn clear_process_usage_state(db: &Path, proc_id: &ProcessId) {
    clear_state(db, proc_id);
}

/// 读取内存中尚未随终端 result 结算的 Claude token，供预算检查计入。
pub(crate) fn pending_tokens(db: &Path, proc_id: &ProcessId) -> i64 {
    peek_state(db, proc_id, |state| {
        state.pending_total().map_or(0, |(tokens, _)| tokens.max(0))
    })
    .unwrap_or(0)
}

/// 标记该进程发生计量/落库失败，供监控线程在停止前执行失败收敛。
pub(crate) fn mark_usage_failure(db: &Path, proc_id: &ProcessId) {
    with_state(db, proc_id, |state| {
        state.metering_failed = true;
    });
}

/// 查询进程是否记录过计量/落库失败。
pub(crate) fn usage_metering_failed(db: &Path, proc_id: &ProcessId) -> bool {
    peek_state(db, proc_id, |state| state.metering_failed).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::{
        CapMask, ContextMode, GoalId, IsolationMode, PermissionMode, ProcessId, ProcessKind,
    };
    use lockbay_store::{
        Blackboard, NewGoal, NewProcess,
        usage::{Charge, Limits},
    };
    use std::path::{Path, PathBuf};
    use tempfile::TempDir;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    struct Harness {
        _dir: TempDir,
        db: PathBuf,
        goal_id: GoalId,
        proc_id: ProcessId,
    }

    fn setup(limits: Limits) -> Result<Harness, Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("board.db");
        let goal_id: GoalId = "goal-1".parse()?;
        let proc_id: ProcessId = "proc-root".parse()?;
        let mut board = Blackboard::new(&db)?;
        board.create_goal(&NewGoal {
            goal_id: goal_id.clone(),
            workspace_id: "ws-1".into(),
            title: "Usage".into(),
            prompt: "prompt".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: limits,
        })?;
        board.create_process(&NewProcess {
            process_id: proc_id.clone(),
            goal_id: goal_id.clone(),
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
        Ok(Harness {
            _dir: dir,
            db,
            goal_id,
            proc_id,
        })
    }

    fn usage(
        db: &Path,
        goal_id: &GoalId,
    ) -> Result<lockbay_store::usage::Usage, Box<dyn std::error::Error>> {
        Ok(Blackboard::new(db)?.goal_usage(goal_id)?)
    }

    fn ingest(h: &Harness, line: &str) -> std::result::Result<UsageStatus, BoardError> {
        ingest_exec(h, "exec-a", line)
    }

    fn ingest_exec(
        h: &Harness,
        exec_id: &str,
        line: &str,
    ) -> std::result::Result<UsageStatus, BoardError> {
        ingest_stdout_usage(&h.db, &h.goal_id, &h.proc_id, exec_id, line)
    }

    #[test]
    fn claude_fixture_merges_tokens_and_cost_with_stable_idempotency() -> TestResult {
        let h = setup(Limits {
            tokens: Some(1000),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 1000,
            }),
        })?;
        let assistant = r#"{"type":"assistant","session_id":"s1","message":{"id":"msg_1","content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":10,"output_tokens":2,"cache_creation_input_tokens":1,"cache_read_input_tokens":3}}}"#;
        let result = r#"{"type":"result","subtype":"success","session_id":"s1","total_cost_usd":0.0125,"usage":{"input_tokens":10,"output_tokens":2,"cache_creation_input_tokens":1,"cache_read_input_tokens":3}}"#;

        // With a cost limit configured, Claude message tokens defer until the terminal
        // result so tokens and total_cost_usd merge into one admit/settle request.
        assert_eq!(ingest(&h, assistant)?, UsageStatus::Applied);
        let deferred = usage(&h.db, &h.goal_id)?;
        assert_eq!(deferred.requests, 0);
        assert_eq!(deferred.tokens, None);
        assert_eq!(
            ingest(&h, assistant)?,
            UsageStatus::Duplicate,
            "replayed message must not accumulate twice"
        );

        assert_eq!(ingest(&h, result)?, UsageStatus::Applied);
        let settled = usage(&h.db, &h.goal_id)?;
        assert_eq!(settled.requests, 1);
        assert_eq!(
            settled.tokens,
            Some(16),
            "cache buckets are additive for Claude"
        );
        assert_eq!(settled.costs.get("USD"), Some(&1));
        assert_eq!(settled.missing_tokens, 0);
        assert_eq!(settled.missing_cost, 0);
        assert!(!settled.pending() && !settled.exhausted());

        // Replay is rejected both from memory and after state loss via the store key.
        assert_eq!(ingest(&h, result)?, UsageStatus::Duplicate);
        clear_process_usage_state(&h.db, &h.proc_id);
        assert_eq!(ingest(&h, result)?, UsageStatus::Duplicate);
        let after = usage(&h.db, &h.goal_id)?;
        assert_eq!(after.requests, 1);
        assert_eq!(after.tokens, Some(16));
        assert_eq!(after.costs.get("USD"), Some(&1));
        Ok(())
    }

    #[test]
    fn codex_and_gemini_fixtures_keep_unknown_cost_missing_without_fabrication() -> TestResult {
        let h = setup(Limits {
            tokens: Some(1000),
            cost: None,
        })?;
        let codex = r#"{"type":"turn.completed","turn_id":"t-1","usage":{"input_tokens":100,"cached_input_tokens":40,"output_tokens":20}}"#;
        assert_eq!(ingest(&h, codex)?, UsageStatus::Applied);
        let after_codex = usage(&h.db, &h.goal_id)?;
        assert_eq!(
            after_codex.tokens,
            Some(120),
            "cached_input_tokens is a subset"
        );
        assert!(after_codex.costs.is_empty(), "cost must not be fabricated");
        assert_eq!(after_codex.missing_cost, 1);
        assert!(!after_codex.pending(), "no cost limit configured");

        assert_eq!(
            ingest(&h, codex)?,
            UsageStatus::Duplicate,
            "replay must not double charge"
        );
        let gemini = r#"{"type":"result","session_id":"g-1","stats":{"input_tokens":10,"output_tokens":5,"cached_tokens":4,"thoughts_tokens":5}}"#;
        assert_eq!(ingest(&h, gemini)?, UsageStatus::Applied);
        let after_gemini = usage(&h.db, &h.goal_id)?;
        assert_eq!(after_gemini.requests, 2);
        assert_eq!(after_gemini.tokens, Some(140));
        assert_eq!(after_gemini.missing_cost, 2);
        assert!(after_gemini.costs.is_empty());
        Ok(())
    }

    #[test]
    fn usd_decimal_rounding_and_tiny_amount_accumulation_are_exact() -> TestResult {
        let h = setup(Limits {
            tokens: None,
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 10_000,
            }),
        })?;
        for (idx, cents) in ["0.004", "0.004", "0.004"].iter().enumerate() {
            let line = format!(r#"{{"type":"result","uuid":"u{idx}","total_cost_usd":{cents}}}"#);
            assert_eq!(ingest(&h, &line)?, UsageStatus::Applied);
        }
        let tiny = usage(&h.db, &h.goal_id)?;
        assert_eq!(
            tiny.costs.get("USD"),
            Some(&1),
            "0.012 USD rounds to 1 minor"
        );
        assert_eq!(tiny.requests, 3);
        // Replay of a tiny-cost event must not advance the residual/ledger twice.
        assert_eq!(
            ingest(
                &h,
                r#"{"type":"result","uuid":"u1","total_cost_usd":0.004}"#
            )?,
            UsageStatus::Duplicate
        );
        // Replaying any earlier tiny-cost event must reuse its stored charge without
        // advancing residual rounding, even after in-memory state is dropped.
        assert_eq!(
            ingest(
                &h,
                r#"{"type":"result","uuid":"u0","total_cost_usd":0.004}"#
            )?,
            UsageStatus::Duplicate
        );
        clear_process_usage_state(&h.db, &h.proc_id);
        assert_eq!(
            ingest(
                &h,
                r#"{"type":"result","uuid":"u1","total_cost_usd":0.004}"#
            )?,
            UsageStatus::Duplicate
        );
        assert_eq!(usage(&h.db, &h.goal_id)?.costs.get("USD"), Some(&1));

        let h2 = setup(Limits {
            tokens: None,
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 10_000,
            }),
        })?;
        assert_eq!(
            ingest(
                &h2,
                r#"{"type":"result","uuid":"big","total_cost_usd":1.235}"#
            )?,
            UsageStatus::Applied
        );
        assert_eq!(usage(&h2.db, &h2.goal_id)?.costs.get("USD"), Some(&124));
        Ok(())
    }

    #[test]
    fn currency_mismatch_and_missing_cost_stay_visible_and_block_continuation() -> TestResult {
        let h = setup(Limits {
            tokens: Some(1000),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 100,
            }),
        })?;
        let mismatched =
            r#"{"type":"usage","request_id":"r1","tokens":10,"cost_minor":5,"currency":"EUR"}"#;
        assert_eq!(ingest(&h, mismatched)?, UsageStatus::Applied);
        let gap = usage(&h.db, &h.goal_id)?;
        assert_eq!(gap.tokens, Some(10));
        assert_eq!(gap.missing_cost, 1);
        assert!(
            gap.costs.is_empty(),
            "mismatched currency must not be charged"
        );
        assert!(gap.pending(), "settlement gap must be explicit");

        let followup = r#"{"type":"usage","request_id":"r2","tokens":5}"#;
        assert!(ingest(&h, followup).is_err());
        let blocked = usage(&h.db, &h.goal_id)?;
        assert_eq!(blocked.requests, 1);
        assert_eq!(blocked.tokens, Some(10));
        Ok(())
    }

    #[test]
    fn over_budget_settlement_blocks_followup_and_flush_reports_gap() -> TestResult {
        let h = setup(Limits {
            tokens: Some(100),
            cost: None,
        })?;
        assert_eq!(
            ingest(&h, r#"{"type":"usage","request_id":"big","tokens":150}"#)?,
            UsageStatus::Applied
        );
        let exhausted = usage(&h.db, &h.goal_id)?;
        assert_eq!(exhausted.tokens, Some(150));
        assert!(exhausted.exhausted());
        assert!(ingest(&h, r#"{"type":"usage","request_id":"next","tokens":5}"#).is_err());
        let after = usage(&h.db, &h.goal_id)?;
        assert_eq!(after.requests, 1);
        assert_eq!(after.tokens, Some(150));

        // Deferred Claude tokens flushed on abnormal exit produce a visible cost gap.
        let h2 = setup(Limits {
            tokens: Some(1000),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 100,
            }),
        })?;
        let assistant = r#"{"type":"assistant","message":{"id":"msg_x","content":[{"type":"text","text":"partial"}],"usage":{"input_tokens":30,"output_tokens":20}}}"#;
        assert_eq!(ingest(&h2, assistant)?, UsageStatus::Applied);
        assert_eq!(usage(&h2.db, &h2.goal_id)?.requests, 0);
        assert!(flush_pending_usage(&h2.db, &h2.goal_id, &h2.proc_id)?);
        let flushed = usage(&h2.db, &h2.goal_id)?;
        assert_eq!(flushed.tokens, Some(50));
        assert_eq!(flushed.missing_cost, 1);
        assert!(flushed.pending());
        assert!(!flush_pending_usage(&h2.db, &h2.goal_id, &h2.proc_id)?);
        assert!(ingest(&h2, r#"{"type":"usage","request_id":"after","tokens":1}"#).is_err());
        Ok(())
    }

    #[test]
    fn no_id_terminal_usage_is_scoped_per_execution_and_goal() -> TestResult {
        let h = setup(Limits {
            tokens: None,
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 10_000,
            }),
        })?;
        let result = r#"{"type":"result","subtype":"success","total_cost_usd":0.015,"usage":{"input_tokens":8,"output_tokens":2}}"#;
        assert_eq!(ingest_exec(&h, "exec-1", result)?, UsageStatus::Applied);
        assert_eq!(
            ingest_exec(&h, "exec-1", result)?,
            UsageStatus::Duplicate,
            "replay inside one execution must not double count"
        );
        let first = usage(&h.db, &h.goal_id)?;
        assert_eq!(first.requests, 1);
        assert_eq!(first.tokens, Some(10));
        assert_eq!(first.costs.get("USD"), Some(&2));
        assert_eq!(first.missing_cost, 0);

        // A new execution with identical content settles separately.
        assert_eq!(ingest_exec(&h, "exec-2", result)?, UsageStatus::Applied);
        let second = usage(&h.db, &h.goal_id)?;
        assert_eq!(second.requests, 2);
        assert_eq!(second.tokens, Some(20));
        assert_eq!(second.costs.get("USD"), Some(&3));

        // Another goal with the same content and execution counter also settles separately.
        let goal_b: GoalId = "goal-2".parse()?;
        let proc_b: ProcessId = "proc-b".parse()?;
        let mut board = Blackboard::new(&h.db)?;
        board.create_goal(&NewGoal {
            goal_id: goal_b.clone(),
            workspace_id: "ws-1".into(),
            title: "Second".into(),
            prompt: "prompt".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: Limits::default(),
        })?;
        board.create_process(&NewProcess {
            process_id: proc_b.clone(),
            goal_id: goal_b.clone(),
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
        assert_eq!(
            ingest_stdout_usage(&h.db, &goal_b, &proc_b, "exec-1", result)?,
            UsageStatus::Applied
        );
        let other = usage(&h.db, &goal_b)?;
        assert_eq!(other.requests, 1);
        assert_eq!(other.tokens, Some(10));
        Ok(())
    }

    #[test]
    fn claude_tokens_and_result_cost_merge_without_cost_limit() -> TestResult {
        let h = setup(Limits {
            tokens: Some(10_000),
            cost: None,
        })?;
        let assistant = r#"{"type":"assistant","message":{"content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":8,"output_tokens":2}}}"#;
        let result = r#"{"type":"result","subtype":"success","total_cost_usd":0.015,"usage":{"input_tokens":8,"output_tokens":2}}"#;
        assert_eq!(ingest_exec(&h, "exec-1", assistant)?, UsageStatus::Applied);
        assert_eq!(
            ingest_exec(&h, "exec-1", assistant)?,
            UsageStatus::Duplicate
        );
        let deferred = usage(&h.db, &h.goal_id)?;
        assert_eq!(deferred.requests, 0);
        assert_eq!(deferred.tokens, None);
        assert_eq!(ingest_exec(&h, "exec-1", result)?, UsageStatus::Applied);
        assert_eq!(ingest_exec(&h, "exec-1", result)?, UsageStatus::Duplicate);
        let merged = usage(&h.db, &h.goal_id)?;
        assert_eq!(merged.requests, 1, "{merged:?}");
        assert_eq!(merged.tokens, Some(10));
        assert_eq!(merged.costs.get("USD"), Some(&2));
        assert_eq!(merged.missing_cost, 0);
        assert_eq!(merged.missing_tokens, 0);
        Ok(())
    }

    #[test]
    fn pending_tokens_count_toward_budget_checks_and_still_merge_once() -> TestResult {
        let h = setup(Limits {
            tokens: Some(5),
            cost: None,
        })?;
        let assistant = r#"{"type":"assistant","message":{"id":"first","content":[{"type":"text","text":"over"}],"usage":{"input_tokens":8,"output_tokens":2}}}"#;
        assert_eq!(ingest(&h, assistant)?, UsageStatus::Applied);
        let deferred = usage(&h.db, &h.goal_id)?;
        assert_eq!(deferred.requests, 0);
        assert_eq!(deferred.tokens, None);
        assert_eq!(super::pending_tokens(&h.db, &h.proc_id), 10);
        assert!(super::super::usage_exhausted_with_pending(
            &deferred,
            super::pending_tokens(&h.db, &h.proc_id)
        ));
        assert!(super::super::goal_exhausted_with_pending(
            &h.db, &h.goal_id, &h.proc_id
        )?);

        let under = setup(Limits {
            tokens: Some(100),
            cost: None,
        })?;
        assert_eq!(ingest(&under, assistant)?, UsageStatus::Applied);
        let deferred = usage(&under.db, &under.goal_id)?;
        assert_eq!(deferred.requests, 0);
        assert_eq!(super::pending_tokens(&under.db, &under.proc_id), 10);
        assert!(!super::super::goal_exhausted_with_pending(
            &under.db,
            &under.goal_id,
            &under.proc_id
        )?);
        let result = r#"{"type":"result","subtype":"success","total_cost_usd":0.015}"#;
        assert_eq!(ingest(&under, result)?, UsageStatus::Applied);
        let merged = usage(&under.db, &under.goal_id)?;
        assert_eq!(merged.requests, 1);
        assert_eq!(merged.tokens, Some(10));
        assert_eq!(merged.missing_cost, 0);
        assert_eq!(super::pending_tokens(&under.db, &under.proc_id), 0);
        Ok(())
    }

    #[test]
    fn budget_tracker_exec_clock_bookkeeping_still_works() -> TestResult {
        let tracker = super::super::BudgetTracker::default();
        let gid: GoalId = "goal-ms".parse()?;
        tracker.set_goal_exec_limit(gid.clone(), Some(250));
        assert_eq!(tracker.goal_exec_limit(&gid), Some(250));
        tracker.add_retired_ms(&gid, 40);
        tracker.add_retired_ms(&gid, 60);
        assert_eq!(tracker.retired_ms(&gid), 100);
        tracker.clear_goal(&gid);
        assert_eq!(tracker.goal_exec_limit(&gid), None);
        assert_eq!(tracker.retired_ms(&gid), 0);
        Ok(())
    }
    #[test]
    fn usage_read_failures_propagate_without_committing_seen_or_pending() -> TestResult {
        use crate::kernel::{
            exec_events::consume_usage_settlement,
            monitor_io::{LineControl, OutputContext, OutputPipeline},
            service::AgentOsKernel,
        };
        use lockbay_core::WorkspaceId;
        use lockbay_store::NewGoal;
        let dir = tempfile::tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        let db = root.join(".harness/blackboard.db");
        let goal_id: GoalId = "goal-1".parse()?;
        let proc_id: ProcessId = "proc-root".parse()?;
        let mut board = Blackboard::new(&db)?;
        board.create_goal(&NewGoal {
            goal_id: goal_id.clone(),
            workspace_id: WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string(),
            title: "Usage".into(),
            prompt: "prompt".into(),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::Worktree,
            model_name: None,
            reasoning_effort: None,
            reference_dirs: vec![],
            usage_limits: Limits {
                tokens: Some(5),
                cost: None,
            },
        })?;
        board.create_process(&NewProcess {
            process_id: proc_id.clone(),
            goal_id: goal_id.clone(),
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
        drop(board);
        let kernel = AgentOsKernel::new(dir.path().join("data"), 0, None);
        let ctx = OutputContext {
            db_path: db.clone(),
            goal_id: goal_id.clone(),
            proc_id: proc_id.clone(),
            repo_root: root.clone(),
            terminals: Default::default(),
            context_threshold_pct: 80,
            workspace_id: WorkspaceId::for_resolved_root(root.to_str().ok_or("path")?).to_string(),
            process_log: None,
            root_exec: None,
        };
        let settlement = UsageSettlement {
            request_id: "os1:claude-result:test1".into(),
            tokens: UsageReport::Exact(10),
            cost: UsageReport::Exact(lockbay_core::UsageCharge {
                currency: "USD".into(),
                minor: 13,
            }),
        };
        let mut pipeline = OutputPipeline::new("claude");
        let ext = rusqlite::Connection::open(&db)?;
        ext.execute_batch("alter table goal_meter_limits rename column tokens to removed")?;
        assert!(matches!(
            consume_usage_settlement(&kernel.inner, &ctx, &mut pipeline, &settlement),
            LineControl::Stop
        ));
        ext.execute_batch("alter table goal_meter_limits rename column removed to tokens")?;
        assert!(matches!(
            consume_usage_settlement(&kernel.inner, &ctx, &mut pipeline, &settlement),
            LineControl::Stop
        ));
        let usage = Blackboard::new(&db)?.goal_usage(&goal_id)?;
        assert_eq!(usage.requests, 1, "failed frame must not be marked seen");
        assert_eq!(usage.tokens, Some(10));
        Ok(())
    }

    #[test]
    fn flush_read_failure_retains_pending_tokens_until_repair() -> TestResult {
        let h = setup(Limits {
            tokens: Some(100),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 100,
            }),
        })?;
        let assistant = r#"{"type":"assistant","message":{"id":"msg_f","content":[{"type":"text","text":"partial"}],"usage":{"input_tokens":30,"output_tokens":20}}}"#;
        assert_eq!(ingest(&h, assistant)?, UsageStatus::Applied);
        let ext = rusqlite::Connection::open(&h.db)?;
        ext.execute_batch("alter table goal_meter_limits rename column tokens to removed")?;
        assert!(flush_pending_usage(&h.db, &h.goal_id, &h.proc_id).is_err());
        assert_eq!(pending_tokens(&h.db, &h.proc_id), 50);
        ext.execute_batch("alter table goal_meter_limits rename column removed to tokens")?;
        assert!(flush_pending_usage(&h.db, &h.goal_id, &h.proc_id)?);
        assert_eq!(pending_tokens(&h.db, &h.proc_id), 0);
        assert_eq!(usage(&h.db, &h.goal_id)?.tokens, Some(50));
        Ok(())
    }
    #[test]
    fn atomic_settlement_retries_after_admit_or_update_failures() -> TestResult {
        for mode in ["admit", "result", "flush", "direct"] {
            let h = setup(Limits {
                tokens: Some(100),
                cost: None,
            })?;
            let ext = rusqlite::Connection::open(&h.db)?;
            let msg = r#"{"type":"assistant","message":{"id":"msg_f","content":[{"type":"text","text":"partial"}],"usage":{"input_tokens":30,"output_tokens":20}}}"#;
            let result = r#"{"type":"result","subtype":"success","session_id":"r2","total_cost_usd":0.125,"usage":{"input_tokens":30,"output_tokens":20}}"#;
            if mode != "direct" {
                assert_eq!(ingest(&h, msg)?, UsageStatus::Applied);
            }
            let op = "INSERT";
            ext.execute_batch(&format!(
                "CREATE TRIGGER stop BEFORE {op} ON process_meter_requests BEGIN SELECT RAISE(ABORT,'r2 write');END;"
            ))?;
            for round in 1..=3 {
                if round == 2 {
                    ext.execute_batch("DROP TRIGGER stop")?;
                }
                if mode == "flush" {
                    let res = flush_pending_usage(&h.db, &h.goal_id, &h.proc_id);
                    if round == 1 {
                        assert!(res.is_err(), "flush must propagate write failure");
                        assert_eq!(pending_tokens(&h.db, &h.proc_id), 50);
                    } else if round == 2 {
                        assert!(res?, "retry must settle pending tokens");
                        assert_eq!(pending_tokens(&h.db, &h.proc_id), 0);
                    } else {
                        assert!(!res?, "settled tokens must not flush twice");
                    }
                } else {
                    let res = ingest(&h, result);
                    match round {
                        1 => assert!(res.is_err(), "{mode} write failure must propagate"),
                        2 => assert_eq!(res?, UsageStatus::Applied, "{mode} retry must apply"),
                        _ => assert_eq!(res?, UsageStatus::Duplicate, "{mode} replay"),
                    }
                }
                let usage = usage(&h.db, &h.goal_id)?;
                if round == 1 {
                    if mode != "direct" {
                        assert_eq!(pending_tokens(&h.db, &h.proc_id), 50);
                    }
                    assert_eq!(usage.requests, 0, "{mode} failed write must roll back");
                } else {
                    assert_eq!(usage.requests, 1, "{mode} round {round}");
                    assert_eq!(usage.tokens, Some(50), "{mode} round {round}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn flush_usage_state_propagates_error_before_clearing_state() -> TestResult {
        let h = setup(Limits {
            tokens: Some(100),
            cost: Some(Charge {
                currency: "USD".into(),
                minor: 100,
            }),
        })?;
        let assistant = r#"{"type":"assistant","message":{"id":"msg_f","content":[{"type":"text","text":"partial"}],"usage":{"input_tokens":30,"output_tokens":20}}}"#;
        assert_eq!(ingest(&h, assistant)?, UsageStatus::Applied);
        let ext = rusqlite::Connection::open(&h.db)?;
        ext.execute_batch("CREATE TRIGGER stop BEFORE INSERT ON process_meter_requests BEGIN SELECT RAISE(ABORT,'r2 write');END;")?;
        assert!(super::super::flush_usage_state(&h.db, &h.goal_id, &h.proc_id).is_err());
        assert_eq!(pending_tokens(&h.db, &h.proc_id), 50);
        ext.execute_batch("DROP TRIGGER stop")?;
        super::super::flush_usage_state(&h.db, &h.goal_id, &h.proc_id)?;
        assert_eq!(pending_tokens(&h.db, &h.proc_id), 0);
        assert_eq!(usage(&h.db, &h.goal_id)?.tokens, Some(50));
        Ok(())
    }
}
