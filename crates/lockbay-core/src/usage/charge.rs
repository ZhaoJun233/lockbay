use super::InvalidUsageValue;
use alloc::string::String;
use serde::{Deserialize, Serialize};

/// 费用读数：3 位大写 ASCII 币种 + 非负最小货币单位（0 合法）。
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageCharge {
    pub currency: String,
    pub minor: i64,
}

impl UsageCharge {
    pub fn new(currency: impl Into<String>, minor: i64) -> Result<Self, InvalidUsageValue> {
        let charge = Self {
            currency: currency.into(),
            minor,
        };
        charge.validate()?;
        Ok(charge)
    }

    pub fn validate(&self) -> Result<(), InvalidUsageValue> {
        if self.currency.len() != 3 || !self.currency.bytes().all(|byte| byte.is_ascii_uppercase())
        {
            return Err(InvalidUsageValue::Currency(self.currency.clone()));
        }
        if self.minor < 0 {
            return Err(InvalidUsageValue::Negative {
                kind: "minor",
                value: self.minor,
            });
        }
        Ok(())
    }

    pub fn is_valid(&self) -> bool {
        self.validate().is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::UsageCharge;
    use crate::test_support::roundtrip;
    use alloc::string::String;

    #[test]
    fn zero_minor_and_uppercase_currency_are_valid() {
        let charge = UsageCharge::new("USD", 0);
        assert!(charge.is_ok());
        assert_eq!(
            charge.ok(),
            Some(UsageCharge {
                currency: String::from("USD"),
                minor: 0
            })
        );
        assert!(UsageCharge::new("JPY", 123).is_ok());
    }

    #[test]
    fn invalid_currency_or_negative_minor_is_rejected() {
        for currency in ["usd", "Usd", "US", "USDT", "U$D", "ÜSD", ""] {
            assert!(
                UsageCharge::new(currency, 0).is_err(),
                "currency {currency:?} must be rejected"
            );
            let invalid = UsageCharge {
                currency: String::from(currency),
                minor: 0,
            };
            assert!(!invalid.is_valid());
        }
        assert!(UsageCharge::new("USD", -1).is_err());
        assert!(UsageCharge::new("USD", i64::MIN).is_err());
        assert!(
            UsageCharge {
                currency: String::from("USD"),
                minor: -5
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn charge_serde_roundtrips() {
        let charge = UsageCharge {
            currency: String::from("CNY"),
            minor: 42,
        };
        assert_eq!(roundtrip(&charge).ok(), Some(charge));
    }
}
