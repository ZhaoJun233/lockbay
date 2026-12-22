use lockbay_core::{UsageCharge, UsagePrecision, UsageReport};

/// Nano-USD resolution: 1 USD = 1e9 units, 1 USD minor (cent) = 1e7 units.
pub(super) const NANO_PER_MINOR: i128 = 10_000_000;
const HALF_MINOR: i128 = 5_000_000;
const MAX_DIGITS: usize = 30;

/// Parse a non-negative decimal dollar string into exact nano-USD with half-up rounding.
pub(super) fn parse_usd_nano(raw: &str) -> Option<i128> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    let text = text.strip_prefix('+').unwrap_or(text);
    if text.starts_with('-') {
        return None;
    }
    let (mantissa, exp10) = split_exponent(text)?;
    let (int_part, frac_part) = split_fraction(mantissa)?;
    let digit_len = int_part.len().saturating_add(frac_part.len());
    if digit_len == 0 || digit_len > MAX_DIGITS {
        return None;
    }
    let mut digits = String::with_capacity(digit_len);
    digits.push_str(int_part);
    digits.push_str(frac_part);
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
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

/// Accumulate exact nano-USD into half-up minor units, carrying residual for tiny amounts.
pub(super) fn accumulate_minor(residual: &mut i128, units: i128) -> i64 {
    let total = residual.saturating_add(units);
    let minor = total.saturating_add(HALF_MINOR).div_euclid(NANO_PER_MINOR);
    *residual = total.saturating_sub(minor.saturating_mul(NANO_PER_MINOR));
    i64::try_from(minor.max(0)).unwrap_or(i64::MAX)
}

fn split_exponent(text: &str) -> Option<(&str, i64)> {
    let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else {
        return Some((text, 0));
    };
    if mantissa.is_empty() || exponent.is_empty() {
        return None;
    }
    let parsed: i64 = exponent.parse().ok()?;
    if parsed.unsigned_abs() > 64 {
        return None;
    }
    Some((mantissa, parsed))
}

fn split_fraction(mantissa: &str) -> Option<(&str, &str)> {
    match mantissa.split_once('.') {
        Some((int_part, frac_part)) => {
            if int_part.is_empty() && frac_part.is_empty() {
                return None;
            }
            Some((int_part, frac_part))
        }
        None if mantissa.is_empty() => None,
        None => Some((mantissa, "")),
    }
}

pub(super) fn cost_precision(report: &UsageReport<UsageCharge>) -> UsagePrecision {
    match report {
        UsageReport::Exact(_) => UsagePrecision::Exact,
        UsageReport::Estimated(_) => UsagePrecision::Estimated,
        UsageReport::Missing => UsagePrecision::Missing,
    }
}

pub(super) fn cost_report(
    currency: &str,
    precision: UsagePrecision,
    minor: i64,
) -> UsageReport<UsageCharge> {
    let charge = UsageCharge {
        currency: currency.to_owned(),
        minor,
    };
    match precision {
        UsagePrecision::Exact => UsageReport::Exact(charge),
        _ => UsageReport::Estimated(charge),
    }
}

pub(super) fn same_currency(report: &UsageReport<UsageCharge>, currency: &str) -> bool {
    report
        .value()
        .is_some_and(|charge| charge.currency == currency)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usd_decimal_rounds_half_up_at_minor_resolution() {
        let mut residual = 0;
        assert_eq!(
            accumulate_minor(&mut residual, parse_usd_nano("0.005").unwrap_or(0)),
            1
        );
        let mut residual = 0;
        assert_eq!(
            accumulate_minor(&mut residual, parse_usd_nano("0.004").unwrap_or(0)),
            0
        );
        let mut residual = 0;
        assert_eq!(
            accumulate_minor(&mut residual, parse_usd_nano("1.235").unwrap_or(0)),
            124
        );
        let mut residual = 0;
        assert_eq!(
            accumulate_minor(&mut residual, parse_usd_nano("0.0123").unwrap_or(0)),
            1
        );
        assert_eq!(parse_usd_nano("1e-5"), Some(10_000));
        assert_eq!(parse_usd_nano(".005"), Some(5_000_000));
        assert_eq!(parse_usd_nano("-0.01"), None);
        assert_eq!(parse_usd_nano("NaN"), None);
    }

    #[test]
    fn tiny_amounts_accumulate_without_losing_fractional_cents() {
        let units = parse_usd_nano("0.004").unwrap_or(0);
        let mut residual = 0;
        let mut total_minor = 0;
        for _ in 0..3 {
            total_minor += accumulate_minor(&mut residual, units);
        }
        // 0.012 USD cumulative rounds half-up to 1 minor unit.
        assert_eq!(total_minor, 1);
        // Residual is retained for future events regardless of intermediate rounding.
        assert!(residual.abs() < NANO_PER_MINOR / 2);
        let next = accumulate_minor(&mut residual, parse_usd_nano("0.004").unwrap_or(0));
        assert_eq!(total_minor + next, 2, "0.016 USD rounds to 2 minor");
    }
}
