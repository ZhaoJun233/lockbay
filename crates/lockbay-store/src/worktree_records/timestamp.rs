//! 零依赖 RFC3339 解析与固定宽度 UTC 毫秒 `Z` 规范化。

use crate::BoardError;

const NANOS_PER_MILLI: i128 = 1_000_000;
const MILLIS_PER_SECOND: i128 = 1_000;
const SECONDS_PER_DAY: i64 = 86_400;

fn invalid(label: &str, raw: &str, detail: &str) -> BoardError {
    BoardError::Validation(format!(
        "invalid {label} RFC3339 timestamp '{raw}': {detail}"
    ))
}

fn read_digits(
    bytes: &[u8],
    start: usize,
    len: usize,
    label: &str,
    raw: &str,
) -> Result<u32, BoardError> {
    let slice = bytes
        .get(start..start + len)
        .ok_or_else(|| invalid(label, raw, "truncated field"))?;
    if !slice.iter().all(u8::is_ascii_digit) {
        return Err(invalid(label, raw, "expected ASCII digits"));
    }
    let mut value = 0u32;
    for &byte in slice {
        value = value * 10 + u32::from(byte - b'0');
    }
    Ok(value)
}

fn expect_byte(
    bytes: &[u8],
    index: usize,
    expected: u8,
    label: &str,
    raw: &str,
) -> Result<(), BoardError> {
    if bytes.get(index) == Some(&expected) {
        Ok(())
    } else {
        Err(invalid(
            label,
            raw,
            &format!("expected '{}' at byte {index}", expected as char),
        ))
    }
}

fn is_leap(year: u32) -> bool {
    year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400))
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/// 公历日期转 1970-01-01 起的天数（Howard Hinnant 算法）。
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (i64::from(month) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// 1970-01-01 起的天数转公历日期。
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    (year, month as u32, day as u32)
}

/// 解析 RFC3339 为 UTC 纪元纳秒；非法格式、越界字段或尾随字符显式报错。
pub(super) fn parse_utc_nanos(raw: &str, label: &str) -> Result<i128, BoardError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(BoardError::Validation(format!("{label} must be non-empty")));
    }
    let bytes = trimmed.as_bytes();
    if bytes.len() < 20 {
        return Err(invalid(label, trimmed, "too short"));
    }
    let year = read_digits(bytes, 0, 4, label, trimmed)?;
    expect_byte(bytes, 4, b'-', label, trimmed)?;
    let month = read_digits(bytes, 5, 2, label, trimmed)?;
    expect_byte(bytes, 7, b'-', label, trimmed)?;
    let day = read_digits(bytes, 8, 2, label, trimmed)?;
    if !matches!(bytes[10], b'T' | b't') {
        return Err(invalid(label, trimmed, "expected 'T' separator"));
    }
    let hour = read_digits(bytes, 11, 2, label, trimmed)?;
    expect_byte(bytes, 13, b':', label, trimmed)?;
    let minute = read_digits(bytes, 14, 2, label, trimmed)?;
    expect_byte(bytes, 16, b':', label, trimmed)?;
    let second = read_digits(bytes, 17, 2, label, trimmed)?;
    if year == 0 || !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return Err(invalid(label, trimmed, "date out of range"));
    }
    if hour > 23 || minute > 59 || second > 59 {
        return Err(invalid(label, trimmed, "time of day out of range"));
    }
    let mut index = 19;
    let mut nanos = 0u32;
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let mut digits_seen = 0usize;
        while let Some(&byte) = bytes.get(index) {
            if !byte.is_ascii_digit() {
                break;
            }
            if digits_seen < 9 {
                nanos = nanos * 10 + u32::from(byte - b'0');
            }
            digits_seen += 1;
            index += 1;
        }
        if digits_seen == 0 {
            return Err(invalid(label, trimmed, "missing fractional digits"));
        }
        if digits_seen < 9 {
            let scale = 10u32.pow((9 - digits_seen) as u32);
            nanos *= scale;
        }
    }
    let offset_seconds: i64 = match bytes.get(index).copied() {
        Some(b'Z' | b'z') => {
            index += 1;
            0
        }
        Some(sign @ (b'+' | b'-')) => {
            index += 1;
            let offset_hour = read_digits(bytes, index, 2, label, trimmed)?;
            expect_byte(bytes, index + 2, b':', label, trimmed)?;
            let offset_minute = read_digits(bytes, index + 3, 2, label, trimmed)?;
            if offset_hour > 23 || offset_minute > 59 {
                return Err(invalid(label, trimmed, "offset out of range"));
            }
            index += 5;
            let magnitude = i64::from(offset_hour) * 3_600 + i64::from(offset_minute) * 60;
            if sign == b'+' { magnitude } else { -magnitude }
        }
        _ => return Err(invalid(label, trimmed, "missing timezone designator")),
    };
    if index != bytes.len() {
        return Err(invalid(label, trimmed, "trailing characters"));
    }
    let days = days_from_civil(i64::from(year), month, day);
    let seconds = days * SECONDS_PER_DAY
        + i64::from(hour) * 3_600
        + i64::from(minute) * 60
        + i64::from(second)
        - offset_seconds;
    Ok(i128::from(seconds) * 1_000_000_000 + i128::from(nanos))
}

/// 转为固定宽度 `YYYY-MM-DDTHH:MM:SS.fffZ`（UTC 毫秒，多余亚毫秒截断）。
pub(super) fn canonical_utc_millis(raw: &str, label: &str) -> Result<String, BoardError> {
    let nanos = parse_utc_nanos(raw, label)?;
    let millis = nanos.div_euclid(NANOS_PER_MILLI);
    let seconds = millis.div_euclid(MILLIS_PER_SECOND);
    let millis_part = millis.rem_euclid(MILLIS_PER_SECOND);
    let days = i64::try_from(seconds.div_euclid(i128::from(SECONDS_PER_DAY)))
        .map_err(|_| invalid(label, raw.trim(), "date out of range"))?;
    let second_of_day = seconds.rem_euclid(i128::from(SECONDS_PER_DAY));
    let (year, month, day) = civil_from_days(days);
    if !(1..=9999).contains(&year) {
        return Err(invalid(label, raw.trim(), "year outside four-digit range"));
    }
    let hour = second_of_day / 3_600;
    let minute = (second_of_day % 3_600) / 60;
    let second = second_of_day % 60;
    Ok(format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis_part:03}Z"
    ))
}
