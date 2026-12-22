#[cfg(test)]
pub(super) use super::exec_output::OutputPipeline;
pub(super) use super::transcript::monitor_emit::{finish_delta, tick_delta};
use super::{
    budget_tracker::flush_pending_usage, input_queue::StartupGate, process_log::ProcessLogStore,
    service::KernelInner, transcript::ParsedItem,
};
use crate::manual::Terminals;
use lockbay_core::{GoalId, ProcessId, TranscriptKind};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex},
};

type CaptureLockMap = HashMap<(PathBuf, GoalId), Arc<Mutex<()>>>;
static CAPTURE_LOCKS: LazyLock<Mutex<CaptureLockMap>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub(super) struct CaptureAuthority {
    pub(super) db: PathBuf,
    pub(super) goal_id: GoalId,
    pub(super) process_id: ProcessId,
    pub(super) generation: u32,
    pub(super) exec_seq: u64,
    pub(super) live: Arc<Mutex<super::exec_handle::LiveRoot>>,
}

thread_local! {
    static CAPTURE_AUTHORITY: RefCell<Option<CaptureAuthority>> = const { RefCell::new(None) };
}

pub(super) struct RootCaptureRequest<'a> {
    pub db: &'a Path,
    pub goal_id: &'a GoalId,
    pub process_id: &'a ProcessId,
    pub generation: u32,
    pub exec_seq: u64,
}

pub(super) fn clear_root_capture_authority() {
    CAPTURE_AUTHORITY.with(|slot| {
        *slot.borrow_mut() = None;
    });
}

pub(super) fn arm_root_capture(
    request: RootCaptureRequest<'_>,
    live: Arc<Mutex<super::exec_handle::LiveRoot>>,
) {
    CAPTURE_AUTHORITY.with(|slot| {
        *slot.borrow_mut() = Some(CaptureAuthority {
            db: request.db.to_path_buf(),
            goal_id: request.goal_id.clone(),
            process_id: request.process_id.clone(),
            generation: request.generation,
            exec_seq: request.exec_seq,
            live,
        });
    });
}

pub(super) fn take_capture_authority() -> Option<CaptureAuthority> {
    CAPTURE_AUTHORITY.with(|slot| slot.borrow_mut().take())
}

pub(super) fn capture_lock(db: &Path, goal_id: &GoalId) -> Arc<Mutex<()>> {
    let key = (db.to_path_buf(), goal_id.clone());
    let mut locks = CAPTURE_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
    Arc::clone(locks.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
}

pub(super) enum LineControl {
    Continue,
    Stop,
    Handoff,
}

pub(super) struct OutputContext {
    pub db_path: PathBuf,
    pub goal_id: GoalId,
    pub proc_id: ProcessId,
    pub repo_root: PathBuf,
    pub terminals: Terminals,
    pub context_threshold_pct: u8,
    pub workspace_id: String,
    pub process_log: Option<ProcessLogStore>,
    pub root_exec: Option<(u32, u64, StartupGate)>,
}

impl OutputContext {
    pub(super) fn is_current_root(&self, inner: &KernelInner) -> bool {
        clear_root_capture_authority();
        let Some((generation, seq, gate)) = &self.root_exec else {
            return false;
        };
        if !gate.wait()
            || !super::exec_handle::is_current_exec(
                inner,
                &self.goal_id,
                &self.proc_id,
                *generation,
                *seq,
            )
        {
            return false;
        }
        let live = inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&self.goal_id)
            .cloned();
        let Some(live) = live else {
            return false;
        };
        let running = live.lock().is_ok_and(|state| {
            state.process_id == self.proc_id
                && state.generation == *generation
                && state.exec_seq == *seq
                && state.state == super::exec_handle::RootState::Running
        });
        if !running {
            return false;
        }
        arm_root_capture(
            RootCaptureRequest {
                db: &self.db_path,
                goal_id: &self.goal_id,
                process_id: &self.proc_id,
                generation: *generation,
                exec_seq: *seq,
            },
            live,
        );
        true
    }

    fn root_exec_is_current(&self, inner: &KernelInner) -> bool {
        let Some((generation, seq, gate)) = &self.root_exec else {
            return false;
        };
        gate.wait()
            && super::exec_handle::is_current_exec(
                inner,
                &self.goal_id,
                &self.proc_id,
                *generation,
                *seq,
            )
    }

    pub(super) fn push_terminal(&self, safe_line: &str) {
        let trimmed = safe_line.trim_end();
        if trimmed.is_empty() {
            return;
        }
        self.terminals
            .push_process_output(self.proc_id.as_safe_id(), format!("{trimmed}\r\n"));
    }
}

pub(super) fn flush_process_usage(inner: &Arc<KernelInner>, ctx: &OutputContext) {
    if let Err(error) = flush_pending_usage(&ctx.db_path, &ctx.goal_id, &ctx.proc_id) {
        tracing::error!(%error, "usage flush failed");
        return;
    }
    if ctx.root_exec_is_current(inner)
        && let Err(error) = super::session_meta::refresh_confirmed_seq(&ctx.db_path, &ctx.goal_id)
    {
        tracing::error!(%error, "confirmed_seq refresh failed");
    }
}

fn context_pct(value: &Value) -> Option<u8> {
    let pct = value
        .get("context_pct")
        .or_else(|| value.get("context_usage_pct"))
        .or_else(|| value.pointer("/usage/context_pct"))
        .and_then(Value::as_u64)?;
    u8::try_from(pct.min(100)).ok()
}

pub(super) fn display_item(kind: TranscriptKind, text: &str) -> ParsedItem {
    if matches!(
        kind,
        TranscriptKind::Status
            | TranscriptKind::ToolCall
            | TranscriptKind::ToolResult
            | TranscriptKind::Diff
    ) && let Ok(value) = serde_json::from_str::<Value>(text)
        && value.is_object()
    {
        return ParsedItem {
            kind,
            payload_json: text.to_owned(),
            context_pct: context_pct(&value),
        };
    }
    ParsedItem {
        kind,
        payload_json: json!({ "text": text }).to_string(),
        context_pct: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{
        child_proc::ExecClock,
        exec_handle::{LiveRoot, RootState},
        paths::PathScope,
        policy_gate::{PolicyContext, PolicyGate},
        root_guard::RootConfig,
        service::AgentOsKernel,
    };
    use lockbay_core::{CapMask, IsolationMode, PermissionMode, ProcessKind};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    use tempfile::tempdir;

    fn config(repo: &std::path::Path, goal_id: &GoalId) -> RootConfig {
        let gate = PolicyGate::new(PolicyContext {
            kind: ProcessKind::Root,
            cap_mask: CapMask::for_kind(ProcessKind::Root),
            permission_mode: PermissionMode::Auto,
            isolation_mode: IsolationMode::SharedReadWrite,
            scope: PathScope::new(repo, vec![]).unwrap_or_else(|e| panic!("{e}")),
        })
        .unwrap_or_else(|e| panic!("{e}"));
        RootConfig {
            workspace_id: "ws-0123456789ab".into(),
            repo_root: repo.to_path_buf(),
            db_path: repo.join("board.db"),
            goal_id: goal_id.clone(),
            prompt: "p".into(),
            preset_id: "claude".into(),
            model_name: None,
            reasoning_effort: None,
            custom_cmd: None,
            isolation_mode: IsolationMode::SharedReadWrite,
            permission_mode: PermissionMode::Auto,
            skills_index_path: repo.join("skills.json"),
            max_turns: 4,
            context_threshold_pct: 80,
            terminals: Default::default(),
            policy_gate: gate,
            max_exec_ms: None,
        }
    }

    #[test]
    fn session_capture_requires_active_running_root_only() {
        let temp = tempdir().unwrap_or_else(|e| panic!("{e}"));
        let repo = temp.path();
        let kernel = AgentOsKernel::new(repo.join("data"), 0, None);
        let goal_id: GoalId = "goal-monitor01".parse().unwrap_or_else(|e| panic!("{e}"));
        let proc_id: ProcessId = "proc-monitor01".parse().unwrap_or_else(|e| panic!("{e}"));
        let live = LiveRoot {
            process_id: proc_id.clone(),
            generation: 2,
            turns: 1,
            config: config(repo, &goal_id),
            cancel: Arc::new(AtomicBool::new(false)),
            clock: ExecClock::start_running(),
            stdin: None,
            state: RootState::Running,
            exec_seq: 7,
            cwd: repo.to_path_buf(),
            single_turn: false,
            launcher: None,
            on_running: None,
            exec: None,
        };
        let live = Arc::new(Mutex::new(live));
        kernel
            .inner
            .roots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(goal_id.clone(), Arc::clone(&live));
        let gate = StartupGate::new();
        gate.commit();
        let ctx = OutputContext {
            db_path: repo.join("board.db"),
            goal_id: goal_id.clone(),
            proc_id: proc_id.clone(),
            repo_root: repo.to_path_buf(),
            terminals: Default::default(),
            context_threshold_pct: 80,
            workspace_id: "ws-0123456789ab".into(),
            process_log: None,
            root_exec: Some((2, 7, gate)),
        };
        assert!(ctx.is_current_root(&kernel.inner));
        {
            let mut live = live.lock().unwrap_or_else(|e| e.into_inner());
            live.state = RootState::IdleForTurn;
        }
        assert!(!ctx.is_current_root(&kernel.inner));
        {
            let mut live = live.lock().unwrap_or_else(|e| e.into_inner());
            live.state = RootState::Draining;
        }
        assert!(!ctx.is_current_root(&kernel.inner));
        {
            let mut live = live.lock().unwrap_or_else(|e| e.into_inner());
            live.state = RootState::Running;
        }
        let mut wrong_gen = ctx.root_exec.clone();
        if let Some((generation, _, _)) = wrong_gen.as_mut() {
            *generation = 1;
        }
        let mut alt = OutputContext {
            db_path: ctx.db_path.clone(),
            goal_id: goal_id.clone(),
            proc_id: proc_id.clone(),
            repo_root: repo.to_path_buf(),
            terminals: Default::default(),
            context_threshold_pct: 80,
            workspace_id: "ws-0123456789ab".into(),
            process_log: None,
            root_exec: wrong_gen,
        };
        assert!(!alt.is_current_root(&kernel.inner));
        let gate2 = StartupGate::new();
        gate2.commit();
        alt.root_exec = Some((2, 8, gate2));
        assert!(!alt.is_current_root(&kernel.inner));
        alt.root_exec = None;
        assert!(!alt.is_current_root(&kernel.inner));
        let child_ctx = OutputContext {
            db_path: ctx.db_path.clone(),
            goal_id,
            proc_id: "proc-child01".parse().unwrap_or_else(|e| panic!("{e}")),
            repo_root: repo.to_path_buf(),
            terminals: Default::default(),
            context_threshold_pct: 80,
            workspace_id: "ws-0123456789ab".into(),
            process_log: None,
            root_exec: None,
        };
        assert!(!child_ctx.is_current_root(&kernel.inner));
    }
}
