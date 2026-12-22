use super::UsagePrecision;
use serde::{Deserialize, Serialize};

/// 单维度读数：Exact / Estimated 携带非负读数，Missing 表示未提供。
/// 线格式为外部标签 snake_case：`{"exact": 5}`、`{"estimated": 0}`、`"missing"`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageReport<T> {
    Exact(T),
    Estimated(T),
    Missing,
}

impl<T> UsageReport<T> {
    pub const fn precision(&self) -> UsagePrecision {
        match self {
            Self::Exact(_) => UsagePrecision::Exact,
            Self::Estimated(_) => UsagePrecision::Estimated,
            Self::Missing => UsagePrecision::Missing,
        }
    }

    pub const fn value(&self) -> Option<&T> {
        match self {
            Self::Exact(value) | Self::Estimated(value) => Some(value),
            Self::Missing => None,
        }
    }

    pub const fn is_missing(&self) -> bool {
        matches!(self, Self::Missing)
    }
}

#[cfg(test)]
mod tests {
    use super::UsageReport;
    use crate::test_support::roundtrip;
    use crate::usage::UsagePrecision;

    #[test]
    fn report_exposes_precision_value_and_missingness() {
        let exact = UsageReport::Exact(0i64);
        assert_eq!(exact.precision(), UsagePrecision::Exact);
        assert_eq!(exact.value(), Some(&0));
        assert!(!exact.is_missing());

        let estimated = UsageReport::Estimated(7i64);
        assert_eq!(estimated.precision(), UsagePrecision::Estimated);
        assert_eq!(estimated.value(), Some(&7));
        assert!(!estimated.is_missing());

        let missing: UsageReport<i64> = UsageReport::Missing;
        assert_eq!(missing.precision(), UsagePrecision::Missing);
        assert_eq!(missing.value(), None);
        assert!(missing.is_missing());
    }

    #[test]
    fn report_serde_roundtrips_all_variants() {
        for report in [
            UsageReport::Exact(0i64),
            UsageReport::Estimated(i64::MAX),
            UsageReport::Missing,
        ] {
            assert_eq!(roundtrip(&report).ok(), Some(report));
        }
    }
}
