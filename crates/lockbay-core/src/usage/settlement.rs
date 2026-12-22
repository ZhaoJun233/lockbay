use super::{InvalidUsageValue, UsageCharge, UsageReport};
use alloc::string::String;
use serde::{Deserialize, Serialize};

/// 单次请求的双维度结算：token 与费用各自独立标注精度，互不推导。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageSettlement {
    pub request_id: String,
    pub tokens: UsageReport<i64>,
    pub cost: UsageReport<UsageCharge>,
}

impl UsageSettlement {
    pub fn validate(&self) -> Result<(), InvalidUsageValue> {
        if self.request_id.trim().is_empty() {
            return Err(InvalidUsageValue::Empty { kind: "request_id" });
        }
        if let Some(&tokens) = self.tokens.value()
            && tokens < 0
        {
            return Err(InvalidUsageValue::Negative {
                kind: "tokens",
                value: tokens,
            });
        }
        if let Some(cost) = self.cost.value() {
            cost.validate()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::UsageSettlement;
    use crate::test_support::roundtrip;
    use crate::usage::{UsageCharge, UsageReport};
    use alloc::string::String;

    fn valid_settlement() -> UsageSettlement {
        UsageSettlement {
            request_id: String::from("req-1"),
            tokens: UsageReport::Exact(0),
            cost: UsageReport::Estimated(UsageCharge {
                currency: String::from("USD"),
                minor: 0,
            }),
        }
    }

    #[test]
    fn settlement_accepts_zero_and_missing_dimensions() {
        assert!(valid_settlement().validate().is_ok());

        let missing = UsageSettlement {
            request_id: String::from("req-2"),
            tokens: UsageReport::Missing,
            cost: UsageReport::Missing,
        };
        assert!(missing.validate().is_ok());
    }

    #[test]
    fn settlement_rejects_negative_empty_and_bad_currency() {
        let negative_tokens = UsageSettlement {
            tokens: UsageReport::Estimated(-1),
            ..valid_settlement()
        };
        assert!(negative_tokens.validate().is_err());

        let empty_request = UsageSettlement {
            request_id: String::from("   "),
            ..valid_settlement()
        };
        assert!(empty_request.validate().is_err());

        let negative_minor = UsageSettlement {
            cost: UsageReport::Exact(UsageCharge {
                currency: String::from("USD"),
                minor: -1,
            }),
            ..valid_settlement()
        };
        assert!(negative_minor.validate().is_err());

        let bad_currency = UsageSettlement {
            cost: UsageReport::Estimated(UsageCharge {
                currency: String::from("usd"),
                minor: 1,
            }),
            ..valid_settlement()
        };
        assert!(bad_currency.validate().is_err());
    }

    #[test]
    fn settlement_serde_roundtrips() {
        for settlement in [
            valid_settlement(),
            UsageSettlement {
                request_id: String::from("req-3"),
                tokens: UsageReport::Missing,
                cost: UsageReport::Missing,
            },
        ] {
            assert_eq!(roundtrip(&settlement).ok(), Some(settlement));
        }
    }
}
