use super::{JsonSchema, Serialize};
use lockbay_store::usage::{Limits, Usage, UsageAggregate};
use std::collections::BTreeMap;

/// Agent OS 侧线格式：token 与 minor 为十进制字符串，附双维度精度计数。
#[derive(Default, Serialize, JsonSchema)]
pub(super) struct AgentAmount {
    tokens: Option<String>,
    costs: BTreeMap<String, String>,
    requests: i64,
    missing_tokens: i64,
    missing_cost: i64,
    estimated_tokens_count: i64,
    estimated_cost_count: i64,
    pending: i64,
}

impl From<&UsageAggregate> for AgentAmount {
    fn from(value: &UsageAggregate) -> Self {
        Self {
            tokens: value.tokens.map(|n| n.to_string()),
            costs: value
                .costs
                .iter()
                .map(|(currency, minor)| (currency.clone(), minor.to_string()))
                .collect(),
            requests: value.requests,
            missing_tokens: value.missing_tokens,
            missing_cost: value.missing_cost,
            estimated_tokens_count: value.estimated_tokens_count,
            estimated_cost_count: value.estimated_cost_count,
            pending: value.pending,
        }
    }
}

/// 旧 `task_ledger` 协议维持原 5 字段，绝不新增精度计数。
#[derive(Default, Serialize, JsonSchema)]
pub(super) struct TaskAmount {
    tokens: Option<String>,
    costs: BTreeMap<String, String>,
    requests: i64,
    missing_tokens: i64,
    missing_cost: i64,
}

#[derive(Default)]
pub(super) struct TaskTotals {
    tokens: Option<i128>,
    costs: BTreeMap<String, i128>,
    requests: i64,
    missing_tokens: i64,
    missing_cost: i64,
}

impl TaskTotals {
    pub(super) fn add(&mut self, usage: &Usage) {
        if let Some(tokens) = usage.tokens {
            *self.tokens.get_or_insert(0) += tokens;
        }
        for (currency, minor) in &usage.costs {
            *self.costs.entry(currency.clone()).or_default() += minor;
        }
        self.requests += usage.requests;
        self.missing_tokens += usage.missing_tokens;
        self.missing_cost += usage.missing_cost;
    }

    pub(super) fn view(&self) -> TaskAmount {
        TaskAmount {
            tokens: self.tokens.map(|n| n.to_string()),
            costs: self
                .costs
                .iter()
                .map(|(currency, minor)| (currency.clone(), minor.to_string()))
                .collect(),
            requests: self.requests,
            missing_tokens: self.missing_tokens,
            missing_cost: self.missing_cost,
        }
    }
}

impl From<&Usage> for TaskAmount {
    fn from(usage: &Usage) -> Self {
        let mut total = TaskTotals::default();
        total.add(usage);
        total.view()
    }
}

#[derive(Serialize, JsonSchema)]
pub(super) struct LimitsView {
    tokens: Option<String>,
    cost: Option<Cost>,
}

#[derive(Serialize, JsonSchema)]
struct Cost {
    currency: String,
    minor: String,
}

impl From<&Limits> for LimitsView {
    fn from(value: &Limits) -> Self {
        Self {
            tokens: value.tokens.map(|n| n.to_string()),
            cost: value.cost.as_ref().map(|cost| Cost {
                currency: cost.currency.clone(),
                minor: cost.minor.to_string(),
            }),
        }
    }
}
