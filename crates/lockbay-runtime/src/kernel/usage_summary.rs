use super::{AgentOsKernel, budget_tracker::total_goal_exec_ms};
use crate::{
    artifacts::{ArtifactError, Result},
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_store::{
    Blackboard, GoalRecord,
    usage::{Limits, Usage},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::Path};
mod totals;
use totals::{Aggregate, Amount, LimitsView, Totals};

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UsageQuery {
    #[serde(default)]
    offset: u32,
    limit: Option<u16>,
}
#[derive(Serialize, JsonSchema)]
pub struct UsageSummary {
    agent_os: AgentLedger,
    task_ledger: TaskLedger,
    offset: u32,
    limit: u16,
}
#[derive(Default, Serialize, JsonSchema)]
struct AgentLedger {
    totals: Amount,
    goals: Vec<Goal>,
    goals_count: usize,
    by_provider_model: Vec<Group>,
    exhausted_count: usize,
    /// Process clock sum for measured goals in this daemon, across all pages.
    process_exec_ms: Option<String>,
    execution_scope: &'static str,
    execution_measured_goals: usize,
    execution_unmeasured_goals: usize,
}
#[derive(Default, Serialize, JsonSchema)]
struct TaskLedger {
    totals: Amount,
    tasks: Vec<Task>,
    tasks_count: usize,
    online_count: usize,
    paused_count: usize,
    exhausted_count: usize,
    lease_ms: u64,
}
#[derive(Serialize, JsonSchema)]
struct Task {
    task_id: String,
    usage: Amount,
    usage_limits: LimitsView,
    online: bool,
    paused: bool,
    exhausted: bool,
}
#[derive(Serialize, JsonSchema)]
struct Goal {
    goal_id: String,
    title: String,
    state: &'static str,
    processes: Vec<Process>,
    usage: Amount,
    usage_limits: LimitsView,
    exhausted: bool,
    exhausted_reason: Option<&'static str>,
    process_exec_ms: Option<String>,
}
#[derive(Serialize, JsonSchema)]
struct Process {
    process_id: String,
    kind: &'static str,
    preset_id: String,
    model_name: Option<String>,
    reasoning_effort: Option<String>,
    usage: Amount,
}
#[derive(Serialize, JsonSchema)]
struct Group {
    preset_id: String,
    model_name: String,
    usage: Amount,
}
fn key(preset: &str, model: Option<&str>) -> (String, String) {
    if matches!(preset, "claude" | "codex" | "gemini")
        && let Some(name) = model.filter(|s| !s.trim().is_empty())
    {
        (preset.into(), name.into())
    } else {
        ("unknown".into(), "unknown".into())
    }
}
impl Aggregate {
    fn goal(&mut self, db: &Blackboard, g: GoalRecord, elapsed: Option<u64>) -> Result<Goal> {
        let mut usage = db
            .goal_usage_by_process(&g.goal_id)
            .map_err(map_board_err)?;
        let mut total = Totals::default();
        let mut processes = Vec::new();
        for p in db.list_processes(&g.goal_id).map_err(map_board_err)? {
            let id = p.process_id.to_string();
            let u = usage.remove(&id);
            let group = self
                .groups
                .entry(key(&p.preset_id, p.model_name.as_deref()))
                .or_default();
            if let Some(v) = &u {
                total.add(v);
                group.add(v);
                self.totals.add(v);
            }
            processes.push(Process {
                process_id: id,
                kind: p.kind.as_str(),
                preset_id: p.preset_id,
                model_name: p.model_name,
                reasoning_effort: p.reasoning_effort,
                usage: u.as_ref().map(Amount::from).unwrap_or_default(),
            });
        }
        if !usage.is_empty() {
            return Err(ArtifactError::Conflict("Unmatched process usage".into()));
        }
        if let Some(ms) = elapsed {
            *self.elapsed.get_or_insert(0) += u128::from(ms);
        }
        let exhausted = total.exhausted(&g.usage_limits);
        Ok(Goal {
            goal_id: g.goal_id.to_string(),
            title: g.title,
            state: g.state.as_str(),
            processes,
            usage: total.view(),
            usage_limits: (&g.usage_limits).into(),
            exhausted,
            exhausted_reason: exhausted.then_some("Goal usage budget exhausted"),
            process_exec_ms: elapsed.map(|n| n.to_string()),
        })
    }
}
fn tasks(
    db: &Blackboard,
    online: &HashSet<String>,
    page: std::ops::Range<usize>,
) -> Result<TaskLedger> {
    let mut ledger = TaskLedger {
        lease_ms: 5000,
        ..Default::default()
    };
    let mut total = Totals::default();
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
impl AgentOsKernel {
    pub fn usage_summary(
        &self,
        ws: &str,
        root: &Path,
        hub: &Terminals,
        q: UsageQuery,
    ) -> Result<UsageSummary> {
        let limit = q.limit.unwrap_or(50);
        if !(1..=200).contains(&limit) {
            return Err(ArtifactError::Invalid("Invalid page size".into()));
        }
        let start = q.offset as usize;
        let page = start..start.saturating_add(usize::from(limit));
        let mut summary = UsageSummary {
            offset: q.offset,
            limit,
            agent_os: AgentLedger {
                execution_scope: "current_daemon_process_sum",
                ..Default::default()
            },
            task_ledger: TaskLedger {
                lease_ms: 5000,
                ..Default::default()
            },
        };
        let path = db_path(root)?;
        if !path.try_exists()? {
            return Ok(summary);
        }
        let online = hub.online_tasks();
        let db = Blackboard::read_snapshot(&path)
            .map_err(|_| ArtifactError::Conflict("Snapshot unavailable".into()))?;
        let ledger = &mut summary.agent_os;
        let mut agg = Aggregate::default();
        for (index, g) in db
            .list_goals(Some(ws))
            .map_err(map_board_err)?
            .into_iter()
            .enumerate()
        {
            let elapsed = (!g.state.is_terminal())
                .then(|| total_goal_exec_ms(&self.inner, &g.goal_id))
                .transpose()?;
            let row = agg.goal(&db, g, elapsed)?;
            ledger.goals_count += 1;
            ledger.execution_measured_goals += usize::from(row.process_exec_ms.is_some());
            ledger.exhausted_count += usize::from(row.exhausted);
            if page.contains(&index) {
                ledger.goals.push(row);
            }
        }
        ledger.execution_unmeasured_goals = ledger.goals_count - ledger.execution_measured_goals;
        ledger.process_exec_ms = agg.elapsed.map(|v| v.to_string());
        ledger.totals = agg.totals.view();
        ledger.by_provider_model = agg
            .groups
            .into_iter()
            .map(|((preset_id, model_name), total)| Group {
                preset_id,
                model_name,
                usage: total.view(),
            })
            .collect();
        summary.task_ledger = tasks(&db, &online, page)?;
        Ok(summary)
    }
}
