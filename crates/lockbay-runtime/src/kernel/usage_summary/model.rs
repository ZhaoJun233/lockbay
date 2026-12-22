use super::totals::{AgentAmount, LimitsView, TaskAmount, TaskTotals};
use crate::{
    artifacts::{ArtifactError, Result},
    tasks::map_board_err,
};
use lockbay_store::{Blackboard, GoalRecord, usage::UsageAggregate};
use schemars::JsonSchema;
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashSet},
    ops::Range,
};

#[derive(Default, Serialize, JsonSchema)]
pub(super) struct AgentLedger {
    pub(super) totals: AgentAmount,
    pub(super) goals: Vec<Goal>,
    pub(super) goals_count: usize,
    pub(super) by_provider_model: Vec<Group>,
    pub(super) exhausted_count: usize,
    /// Process clock sum for measured goals in this daemon, across all pages.
    pub(super) process_exec_ms: Option<String>,
    pub(super) execution_scope: &'static str,
    pub(super) execution_measured_goals: usize,
    pub(super) execution_unmeasured_goals: usize,
}

#[derive(Default, Serialize, JsonSchema)]
pub(super) struct TaskLedger {
    pub(super) totals: TaskAmount,
    pub(super) tasks: Vec<Task>,
    pub(super) tasks_count: usize,
    pub(super) online_count: usize,
    pub(super) paused_count: usize,
    pub(super) exhausted_count: usize,
    pub(super) lease_ms: u64,
}

#[derive(Serialize, JsonSchema)]
pub(super) struct Task {
    task_id: String,
    usage: TaskAmount,
    usage_limits: LimitsView,
    online: bool,
    paused: bool,
    exhausted: bool,
}

#[derive(Serialize, JsonSchema)]
pub(super) struct Goal {
    goal_id: String,
    title: String,
    state: &'static str,
    processes: Vec<Process>,
    usage: AgentAmount,
    usage_limits: LimitsView,
    pub(super) exhausted: bool,
    exhausted_reason: Option<&'static str>,
    pub(super) process_exec_ms: Option<String>,
}

#[derive(Serialize, JsonSchema)]
struct Process {
    process_id: String,
    kind: &'static str,
    preset_id: String,
    model_name: Option<String>,
    reasoning_effort: Option<String>,
    usage: AgentAmount,
}

#[derive(Serialize, JsonSchema)]
pub(super) struct Group {
    pub(super) preset_id: String,
    pub(super) model_name: String,
    pub(super) usage: AgentAmount,
}

fn key(preset: &str, model: Option<&str>) -> (String, String) {
    let native = crate::kernel::drivers::driver_for(preset)
        .is_ok_and(|driver| driver.meta().display_model.is_some());
    if native && let Some(name) = model.filter(|s| !s.trim().is_empty()) {
        (preset.into(), name.into())
    } else {
        ("unknown".into(), "unknown".into())
    }
}

#[derive(Default)]
pub(super) struct Aggregate {
    pub(super) groups: BTreeMap<(String, String), UsageAggregate>,
    pub(super) totals: UsageAggregate,
    pub(super) elapsed: Option<u128>,
}

impl Aggregate {
    pub(super) fn goal(
        &mut self,
        db: &Blackboard,
        g: GoalRecord,
        elapsed: Option<u64>,
    ) -> Result<Goal> {
        let mut usage = db
            .goal_usage_report_by_process(&g.goal_id)
            .map_err(map_board_err)?;
        let mut total = UsageAggregate::default();
        let mut processes = Vec::new();
        for p in db.list_processes(&g.goal_id).map_err(map_board_err)? {
            let id = p.process_id.to_string();
            let u = usage.remove(&id);
            let group = self
                .groups
                .entry(key(&p.preset_id, p.model_name.as_deref()))
                .or_default();
            if let Some(v) = &u {
                total.merge(v);
                group.merge(v);
                self.totals.merge(v);
            }
            processes.push(Process {
                process_id: id,
                kind: p.kind.as_str(),
                preset_id: p.preset_id,
                model_name: p.model_name,
                reasoning_effort: p.reasoning_effort,
                usage: u.as_ref().map(AgentAmount::from).unwrap_or_default(),
            });
        }
        if !usage.is_empty() {
            return Err(ArtifactError::Conflict("Unmatched process usage".into()));
        }
        if let Some(ms) = elapsed {
            *self.elapsed.get_or_insert(0) += u128::from(ms);
        }
        total.limits = g.usage_limits.clone();
        let exhausted = total.exhausted();
        Ok(Goal {
            goal_id: g.goal_id.to_string(),
            title: g.title,
            state: g.state.as_str(),
            processes,
            usage: AgentAmount::from(&total),
            usage_limits: (&g.usage_limits).into(),
            exhausted,
            exhausted_reason: exhausted.then_some("Goal usage budget exhausted"),
            process_exec_ms: elapsed.map(|n| n.to_string()),
        })
    }
}

pub(super) fn tasks(
    db: &Blackboard,
    online: &HashSet<String>,
    page: Range<usize>,
) -> Result<TaskLedger> {
    let mut ledger = TaskLedger {
        lease_ms: 5000,
        ..Default::default()
    };
    let mut total = TaskTotals::default();
    for (index, t) in db.list().map_err(map_board_err)?.into_iter().enumerate() {
        let usage = db.usage(&t.task_id).map_err(map_board_err)?;
        total.add(&usage);
        let online = online.contains(&t.task_id);
        let exhausted = usage.exhausted();
        let paused = !exhausted && (usage.pending() || usage.limits.enabled() && !online);
        ledger.tasks_count += 1;
        ledger.online_count += usize::from(online);
        ledger.exhausted_count += usize::from(exhausted);
        ledger.paused_count += usize::from(paused);
        if page.contains(&index) {
            ledger.tasks.push(Task {
                task_id: t.task_id,
                usage: (&usage).into(),
                usage_limits: (&usage.limits).into(),
                online,
                paused,
                exhausted,
            });
        }
    }
    ledger.totals = total.view();
    Ok(ledger)
}
