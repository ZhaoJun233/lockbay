use crate::usage::Limits;
use lockbay_core::{InvalidUsageValue, UsageAggregateCounts, UsageCharge, UsageReport};
use std::collections::BTreeMap;

/// 落库的单个请求记录快照，供调用方按数据库状态判定幂等、升级或冲突。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageRequestRecord {
    pub settled: bool,
    pub tokens: UsageReport<i64>,
    pub cost: UsageReport<UsageCharge>,
}

/// v2 双维度用量聚合：requests 仅统计已结算（settled=1）行，pending 单列未结算行。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UsageAggregate {
    pub limits: Limits,
    pub tokens: Option<i128>,
    pub costs: BTreeMap<String, i128>,
    pub requests: i64,
    pub estimated_tokens_count: i64,
    pub estimated_cost_count: i64,
    pub missing_tokens: i64,
    pub missing_cost: i64,
    pub pending: i64,
}

impl UsageAggregate {
    pub fn counts(&self) -> UsageAggregateCounts {
        UsageAggregateCounts {
            requests: self.requests,
            estimated_tokens_count: self.estimated_tokens_count,
            estimated_cost_count: self.estimated_cost_count,
            missing_tokens: self.missing_tokens,
            missing_cost: self.missing_cost,
            pending: self.pending,
        }
    }

    pub fn validate(&self) -> Result<(), InvalidUsageValue> {
        self.counts().validate()?;
        if let Some(tokens) = self.tokens
            && tokens < 0
        {
            return Err(InvalidUsageValue::Negative {
                kind: "tokens_total",
                value: i64::try_from(tokens).unwrap_or(i64::MAX),
            });
        }
        for (currency, minor) in &self.costs {
            if currency.len() != 3 || !currency.bytes().all(|b| b.is_ascii_uppercase()) {
                return Err(InvalidUsageValue::Currency(currency.clone()));
            }
            if *minor < 0 {
                return Err(InvalidUsageValue::Negative {
                    kind: "cost_total",
                    value: i64::try_from(*minor).unwrap_or(i64::MAX),
                });
            }
        }
        Ok(())
    }

    /// 合并另一份汇总的读数与计数（用于 ProviderModel 与总计聚合），limits 保持不变。
    pub fn merge(&mut self, other: &Self) {
        if let Some(tokens) = other.tokens {
            *self.tokens.get_or_insert(0) += tokens;
        }
        for (currency, minor) in &other.costs {
            *self.costs.entry(currency.clone()).or_default() += *minor;
        }
        self.requests += other.requests;
        self.estimated_tokens_count += other.estimated_tokens_count;
        self.estimated_cost_count += other.estimated_cost_count;
        self.missing_tokens += other.missing_tokens;
        self.missing_cost += other.missing_cost;
        self.pending += other.pending;
    }

    pub fn exhausted(&self) -> bool {
        self.limits
            .tokens
            .is_some_and(|limit| self.tokens >= Some(limit.into()))
            || self.limits.cost.as_ref().is_some_and(|limit| {
                self.costs.get(&limit.currency).copied() >= Some(limit.minor.into())
            })
    }

    /// 有限额维度仍存在缺报或未结算行时视为 pending，阻断下一次准入。
    pub fn pending(&self) -> bool {
        (self.limits.tokens.is_some() && (self.missing_tokens > 0 || self.pending > 0))
            || (self.limits.cost.is_some() && (self.missing_cost > 0 || self.pending > 0))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UsageApplyOutcome {
    Applied(UsageAggregate),
    Upgraded(UsageAggregate),
    Duplicate(UsageAggregate),
}

impl UsageApplyOutcome {
    pub fn aggregate(&self) -> &UsageAggregate {
        match self {
            Self::Applied(aggregate) | Self::Upgraded(aggregate) | Self::Duplicate(aggregate) => {
                aggregate
            }
        }
    }

    pub fn is_duplicate(&self) -> bool {
        matches!(self, Self::Duplicate(_))
    }
}
