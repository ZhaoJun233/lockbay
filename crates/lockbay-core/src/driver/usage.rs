use crate::usage::UsageSettlement;
use alloc::string::String;
use core::ops::Deref;
use serde::{Deserialize, Serialize};

/// 无损十进制费用元数据：保留币种与原始十进制字符串，供消费侧按残差累计。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DriverRawCost {
    pub currency: String,
    pub decimal: String,
}

/// 私有 Driver 用量事件：可透明访问 `UsageSettlement`，同时携带原始十进制费用。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DriverUsage {
    pub settlement: UsageSettlement,
    pub raw_cost: Option<DriverRawCost>,
}

impl DriverUsage {
    pub fn new(settlement: UsageSettlement, raw_cost: Option<DriverRawCost>) -> Self {
        Self {
            settlement,
            raw_cost,
        }
    }
}

impl Deref for DriverUsage {
    type Target = UsageSettlement;

    fn deref(&self) -> &UsageSettlement {
        &self.settlement
    }
}

impl From<UsageSettlement> for DriverUsage {
    fn from(settlement: UsageSettlement) -> Self {
        Self {
            settlement,
            raw_cost: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DriverRawCost, DriverUsage};
    use crate::test_support::roundtrip;
    use crate::usage::{UsageCharge, UsageReport, UsageSettlement};
    use alloc::string::String;

    #[test]
    fn driver_usage_derefs_to_settlement_and_roundtrips_raw_cost() {
        let settlement = UsageSettlement {
            request_id: String::from("req-1"),
            tokens: UsageReport::Exact(3),
            cost: UsageReport::Estimated(UsageCharge {
                currency: String::from("USD"),
                minor: 0,
            }),
        };
        let usage = DriverUsage::new(
            settlement.clone(),
            Some(DriverRawCost {
                currency: String::from("USD"),
                decimal: String::from("0.004"),
            }),
        );
        assert_eq!(usage.request_id, "req-1");
        assert_eq!(
            usage.raw_cost.as_ref().map(|raw| raw.decimal.as_str()),
            Some("0.004")
        );
        assert_eq!(roundtrip(&usage).ok(), Some(usage));
        let plain = DriverUsage::from(settlement);
        assert_eq!(plain.raw_cost, None);
    }
}
