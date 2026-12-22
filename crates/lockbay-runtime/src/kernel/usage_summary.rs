use super::{AgentOsKernel, budget_tracker::total_goal_exec_ms};
use crate::{
    artifacts::{ArtifactError, Result},
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_store::Blackboard;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::path::Path;

mod model;
mod totals;
use model::{AgentLedger, Aggregate, Group, TaskLedger};
use totals::AgentAmount;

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
        ledger.totals = AgentAmount::from(&agg.totals);
        ledger.by_provider_model = agg
            .groups
            .into_iter()
            .map(|((preset_id, model_name), total)| Group {
                preset_id,
                model_name,
                usage: AgentAmount::from(&total),
            })
            .collect();
        summary.task_ledger = model::tasks(&db, &online, page)?;
        Ok(summary)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::usage_summary::totals::TaskAmount;
    use lockbay_store::usage::{Charge, Limits, Usage, UsageAggregate};
    use std::collections::BTreeMap;

    #[test]
    fn usage_summary_keeps_decimal_strings_and_task_ledger_protocol()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut costs = BTreeMap::new();
        costs.insert("USD".to_owned(), 14_000_000_000_000_000_000i128);
        let aggregate = UsageAggregate {
            limits: Limits::default(),
            tokens: Some(18_000_000_000_000_000_000i128),
            costs,
            requests: 2,
            estimated_tokens_count: 1,
            estimated_cost_count: 0,
            missing_tokens: 0,
            missing_cost: 0,
            pending: 0,
        };
        let mut legacy_costs = BTreeMap::new();
        legacy_costs.insert("EUR".to_owned(), 13i128);
        let legacy = Usage {
            limits: Limits {
                tokens: Some(50),
                cost: Some(Charge {
                    currency: "EUR".into(),
                    minor: 100,
                }),
            },
            tokens: Some(42),
            costs: legacy_costs,
            requests: 1,
            missing_tokens: 0,
            missing_cost: 0,
        };
        let summary = UsageSummary {
            agent_os: AgentLedger {
                totals: AgentAmount::from(&aggregate),
                ..Default::default()
            },
            task_ledger: TaskLedger {
                totals: TaskAmount::from(&legacy),
                ..Default::default()
            },
            offset: 0,
            limit: 50,
        };
        let json = serde_json::to_value(&summary)?;
        let total = &json["agent_os"]["totals"];
        assert_eq!(total["tokens"], "18000000000000000000");
        assert_eq!(total["costs"]["USD"], "14000000000000000000");
        assert_eq!(total["estimated_tokens_count"], 1);
        assert_eq!(total["pending"], 0);
        assert_eq!(total.as_object().map(|map| map.len()), Some(8));
        let task = &json["task_ledger"]["totals"];
        assert_eq!(task["tokens"], "42");
        assert_eq!(task["costs"], serde_json::json!({"EUR": "13"}));
        assert_eq!(task.as_object().map(|map| map.len()), Some(5));
        assert!(task.get("estimated_tokens_count").is_none());
        assert!(task.get("pending").is_none());
        Ok(())
    }
}
