use super::InvalidUsageValue;
use core::{fmt, str::FromStr};
use serde::{Deserialize, Serialize};

/// 单维度用量精度，顺序即单调升级序：Missing < Estimated < Exact。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsagePrecision {
    Missing,
    Estimated,
    Exact,
}

impl UsagePrecision {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Estimated => "estimated",
            Self::Exact => "exact",
        }
    }

    /// 严格单调升级：仅允许 Missing -> Estimated/Exact 与 Estimated -> Exact，降级与同精度均返回 false。
    pub const fn can_upgrade_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Missing, Self::Estimated | Self::Exact) | (Self::Estimated, Self::Exact)
        )
    }
}

impl fmt::Display for UsagePrecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for UsagePrecision {
    type Err = InvalidUsageValue;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "missing" => Ok(Self::Missing),
            "estimated" => Ok(Self::Estimated),
            "exact" => Ok(Self::Exact),
            _ => Err(InvalidUsageValue::Format {
                kind: "usage_precision",
                value: raw.into(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::UsagePrecision;
    use alloc::string::ToString;

    #[test]
    fn precision_strings_roundtrip_and_reject_unknown() {
        for precision in [
            UsagePrecision::Missing,
            UsagePrecision::Estimated,
            UsagePrecision::Exact,
        ] {
            assert_eq!(precision.as_str().parse::<UsagePrecision>(), Ok(precision));
            assert_eq!(precision.to_string(), precision.as_str());
        }
        assert!("EXACT".parse::<UsagePrecision>().is_err());
        assert!("unknown".parse::<UsagePrecision>().is_err());
    }

    #[test]
    fn precision_only_upgrades_monotonically() {
        use UsagePrecision::{Estimated, Exact, Missing};
        assert!(Missing.can_upgrade_to(Estimated));
        assert!(Missing.can_upgrade_to(Exact));
        assert!(Estimated.can_upgrade_to(Exact));

        assert!(!Missing.can_upgrade_to(Missing));
        assert!(!Estimated.can_upgrade_to(Missing));
        assert!(!Estimated.can_upgrade_to(Estimated));
        assert!(!Exact.can_upgrade_to(Missing));
        assert!(!Exact.can_upgrade_to(Estimated));
        assert!(!Exact.can_upgrade_to(Exact));

        assert!(Missing < Estimated && Estimated < Exact);
    }
}
