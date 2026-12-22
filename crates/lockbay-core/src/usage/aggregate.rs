use super::InvalidUsageValue;
use serde::{Deserialize, Serialize};

/// 双维度汇总计数：exact 计数由 requests - missing - estimated 严格推导。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageAggregateCounts {
    pub requests: i64,
    pub estimated_tokens_count: i64,
    pub estimated_cost_count: i64,
    pub missing_tokens: i64,
    pub missing_cost: i64,
    pub pending: i64,
}

impl UsageAggregateCounts {
    pub fn validate(&self) -> Result<(), InvalidUsageValue> {
        for (kind, value) in [
            ("requests", self.requests),
            ("estimated_tokens_count", self.estimated_tokens_count),
            ("estimated_cost_count", self.estimated_cost_count),
            ("missing_tokens", self.missing_tokens),
            ("missing_cost", self.missing_cost),
            ("pending", self.pending),
        ] {
            if value < 0 {
                return Err(InvalidUsageValue::Negative { kind, value });
            }
        }
        let tokens_non_exact = self
            .missing_tokens
            .checked_add(self.estimated_tokens_count)
            .filter(|count| *count <= self.requests);
        if tokens_non_exact.is_none() {
            return Err(InvalidUsageValue::Inconsistent { kind: "tokens" });
        }
        let cost_non_exact = self
            .missing_cost
            .checked_add(self.estimated_cost_count)
            .filter(|count| *count <= self.requests);
        if cost_non_exact.is_none() {
            return Err(InvalidUsageValue::Inconsistent { kind: "cost" });
        }
        Ok(())
    }

    pub fn exact_tokens_count(&self) -> Option<i64> {
        let rest = self.requests.checked_sub(self.missing_tokens)?;
        rest.checked_sub(self.estimated_tokens_count)
            .filter(|count| *count >= 0)
    }

    pub fn exact_cost_count(&self) -> Option<i64> {
        let rest = self.requests.checked_sub(self.missing_cost)?;
        rest.checked_sub(self.estimated_cost_count)
            .filter(|count| *count >= 0)
    }
}

#[cfg(test)]
mod tests {
    use super::UsageAggregateCounts;
    use crate::test_support::roundtrip;

    #[test]
    fn counts_derive_exact_from_requests_minus_missing_and_estimated() {
        let counts = UsageAggregateCounts {
            requests: 10,
            estimated_tokens_count: 2,
            estimated_cost_count: 1,
            missing_tokens: 3,
            missing_cost: 1,
            pending: 2,
        };
        assert!(counts.validate().is_ok());
        assert_eq!(counts.exact_tokens_count(), Some(5));
        assert_eq!(counts.exact_cost_count(), Some(8));

        let empty = UsageAggregateCounts::default();
        assert!(empty.validate().is_ok());
        assert_eq!(empty.exact_tokens_count(), Some(0));
        assert_eq!(empty.exact_cost_count(), Some(0));
    }

    #[test]
    fn counts_reject_negative_or_inconsistent_totals() {
        let negative = UsageAggregateCounts {
            pending: -1,
            ..UsageAggregateCounts::default()
        };
        assert!(negative.validate().is_err());

        let overflowing = UsageAggregateCounts {
            requests: i64::MAX,
            missing_tokens: i64::MAX,
            estimated_tokens_count: 1,
            ..UsageAggregateCounts::default()
        };
        assert!(overflowing.validate().is_err());
        assert_eq!(overflowing.exact_tokens_count(), None);

        let underflow = UsageAggregateCounts {
            requests: 1,
            missing_cost: 2,
            ..UsageAggregateCounts::default()
        };
        assert!(underflow.validate().is_err());
        assert_eq!(underflow.exact_cost_count(), None);
    }

    #[test]
    fn counts_serde_roundtrip_uses_wire_field_names() {
        let counts = UsageAggregateCounts {
            requests: 3,
            estimated_tokens_count: 1,
            estimated_cost_count: 0,
            missing_tokens: 0,
            missing_cost: 1,
            pending: 1,
        };
        assert_eq!(roundtrip(&counts).ok(), Some(counts));
    }
}
