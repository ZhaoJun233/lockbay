use lockbay_core::driver::DriverRawCost;
use lockbay_core::{UsageCharge, UsageReport};
use serde_json::Value;

const NANO_PER_MINOR: i128 = 10_000_000;
const HALF_MINOR: i128 = 5_000_000;
const MAX_DIGITS: usize = 30;

fn nonneg(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(number) => number
            .as_i64()
            .filter(|value| *value >= 0)
            .or_else(|| number.as_u64().and_then(|raw| i64::try_from(raw).ok())),
        _ => None,
    }
}

fn sum_nonneg(fields: &[Option<i64>]) -> Option<i64> {
    let mut sum = 0i128;
    let mut any = false;
    for value in fields.iter().flatten() {
        any = true;
        sum = sum.saturating_add(i128::from(*value));
    }
    any.then(|| i64::try_from(sum).unwrap_or(i64::MAX))
}

/// Claude 输入/缓存字段是互不重叠的加性桶；缓存不是 input 的子集。
pub(crate) fn claude_tokens(usage: &Value) -> Option<UsageReport<i64>> {
    if let Some(total) = nonneg(usage.get("total_tokens")) {
        return Some(UsageReport::Exact(total));
    }
    let fields: Vec<Option<i64>> = [
        "input_tokens",
        "output_tokens",
        "cache_creation_input_tokens",
        "cache_read_input_tokens",
    ]
    .into_iter()
    .map(|key| nonneg(usage.get(key)))
    .collect();
    sum_nonneg(&fields).map(UsageReport::Exact)
}

/// Codex `cached_input_tokens` 是 `input_tokens` 的子集，绝不重复累加。
pub(crate) fn codex_tokens(usage: &Value) -> Option<UsageReport<i64>> {
    let input = nonneg(usage.get("input_tokens")).or_else(|| nonneg(usage.get("prompt_tokens")));
    let output =
        nonneg(usage.get("output_tokens")).or_else(|| nonneg(usage.get("completion_tokens")));
    if input.is_some() || output.is_some() {
        let sum = i128::from(input.unwrap_or(0)).saturating_add(i128::from(output.unwrap_or(0)));
        return Some(UsageReport::Exact(i64::try_from(sum).unwrap_or(i64::MAX)));
    }
    nonneg(usage.get("total_tokens"))
        .or_else(|| nonneg(usage.get("cached_input_tokens")))
        .or_else(|| nonneg(usage.get("cached_tokens")))
        .map(UsageReport::Exact)
}

/// Gemini `stats.total_tokens` 为累计值；`cached_tokens` 是子集，不额外相加。
pub(crate) fn gemini_tokens(stats: &Value) -> Option<UsageReport<i64>> {
    if let Some(total) = nonneg(stats.get("total_tokens")) {
        return Some(UsageReport::Exact(total));
    }
    if let Some(tokens) = nonneg(stats.get("tokens")) {
        return Some(UsageReport::Exact(tokens));
    }
    let input = nonneg(stats.get("input_tokens")).or_else(|| nonneg(stats.get("prompt_tokens")));
    let output =
        nonneg(stats.get("output_tokens")).or_else(|| nonneg(stats.get("completion_tokens")));
    let thoughts =
        nonneg(stats.get("thoughts_tokens")).or_else(|| nonneg(stats.get("thought_tokens")));
    sum_nonneg(&[input, output, thoughts]).map(UsageReport::Exact)
}

pub(crate) fn legacy_tokens(val: &Value) -> Option<UsageReport<i64>> {
    if let Some(usage) = val.get("usage").filter(|usage| usage.is_object()) {
        if let Some(total) = nonneg(usage.get("total_tokens")) {
            return Some(UsageReport::Exact(total));
        }
        let input =
            nonneg(usage.get("input_tokens")).or_else(|| nonneg(usage.get("prompt_tokens")));
        let output =
            nonneg(usage.get("output_tokens")).or_else(|| nonneg(usage.get("completion_tokens")));
        if let Some(sum) = sum_nonneg(&[input, output]) {
            return Some(UsageReport::Exact(sum));
        }
    }
    nonneg(val.get("tokens")).map(UsageReport::Exact)
}

/// 十进制美元转整数 minor（半分进位）；存在亚分余数时标记为非精确估算。
pub(crate) fn parse_usd_minor(raw: &str) -> Option<(i64, bool)> {
    let nano = parse_usd_nano(raw)?;
    let minor = nano.checked_add(HALF_MINOR)?.div_euclid(NANO_PER_MINOR);
    let exact = nano % NANO_PER_MINOR == 0;
    i64::try_from(minor).ok().map(|minor| (minor, exact))
}

pub(super) fn parse_usd_nano(raw: &str) -> Option<i128> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    let text = text.strip_prefix('+').unwrap_or(text);
    if text.starts_with('-') {
        return None;
    }
    let (mantissa, exp10) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => {
            if mantissa.is_empty() || exponent.is_empty() {
                return None;
            }
            let parsed: i64 = exponent.parse().ok()?;
            if parsed.unsigned_abs() > 64 {
                return None;
            }
            (mantissa, parsed)
        }
        None => (text, 0),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((int_part, frac_part)) => {
            if int_part.is_empty() && frac_part.is_empty() {
                return None;
            }
            (int_part, frac_part)
        }
        None if mantissa.is_empty() => return None,
        None => (mantissa, ""),
    };
    let digit_len = int_part.len().saturating_add(frac_part.len());
    if digit_len == 0 || digit_len > MAX_DIGITS {
        return None;
    }
    let mut digits = String::with_capacity(digit_len);
    digits.push_str(int_part);
    digits.push_str(frac_part);
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let value: i128 = digits.parse().ok()?;
    let frac_len = i64::try_from(frac_part.len()).ok()?;
    let shift = exp10.checked_sub(frac_len)?.checked_add(9)?;
    if shift >= 0 {
        let pow = 10i128.checked_pow(u32::try_from(shift).ok()?)?;
        value.checked_mul(pow)
    } else {
        let k = u32::try_from(shift.unsigned_abs()).ok()?;
        if k > MAX_DIGITS as u32 {
            return Some(0);
        }
        let divisor = 10i128.checked_pow(k)?;
        let quotient = value / divisor;
        let remainder = value % divisor;
        let rounded_up = remainder
            .checked_mul(2)
            .is_some_and(|twice| twice >= divisor);
        Some(if rounded_up { quotient + 1 } else { quotient })
    }
}

pub(super) struct ParsedCost {
    pub(super) report: UsageReport<UsageCharge>,
    pub(super) raw: Option<DriverRawCost>,
}

/// 解析十进制费用：同时保留单帧舍入读数与原始十进制字符串。
pub(super) fn decimal_cost(val: &Value, pointers: &[&str]) -> Option<ParsedCost> {
    for pointer in pointers {
        let Some(node) = val.pointer(pointer) else {
            continue;
        };
        let raw = match node {
            Value::String(text) => text.trim().to_owned(),
            Value::Number(number) => number.to_string(),
            _ => continue,
        };
        if raw.is_empty() {
            continue;
        }
        let Some((minor, exact)) = parse_usd_minor(&raw) else {
            continue;
        };
        let charge = UsageCharge {
            currency: "USD".to_owned(),
            minor,
        };
        let report = if exact {
            UsageReport::Exact(charge)
        } else {
            UsageReport::Estimated(charge)
        };
        return Some(ParsedCost {
            report,
            raw: Some(DriverRawCost {
                currency: "USD".to_owned(),
                decimal: raw,
            }),
        });
    }
    None
}

/// 解析整数 minor 费用（无亚分残差语义）。
pub(super) fn minor_cost(val: &Value) -> Option<ParsedCost> {
    let minor = match val.get("cost_minor")? {
        Value::Number(number) => number
            .as_i64()
            .filter(|minor| *minor >= 0)
            .or_else(|| number.as_u64().and_then(|raw| i64::try_from(raw).ok()))?,
        _ => return None,
    };
    let currency = val
        .get("currency")
        .and_then(Value::as_str)
        .unwrap_or("USD")
        .trim();
    if currency.len() != 3 || !currency.bytes().all(|byte| byte.is_ascii_uppercase()) {
        return None;
    }
    Some(ParsedCost {
        report: UsageReport::Exact(UsageCharge {
            currency: currency.to_owned(),
            minor,
        }),
        raw: None,
    })
}
