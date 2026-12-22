use super::{
    decode::Protocol,
    usage_tokens::{
        ParsedCost, claude_tokens, codex_tokens, decimal_cost, gemini_tokens, legacy_tokens,
        minor_cost,
    },
};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::driver::DriverUsage;
use lockbay_core::{ExecKey, UsageReport, UsageSettlement};
use serde_json::Value;
use sha2::{Digest, Sha256};

struct Extracted {
    namespace: &'static str,
    tokens: Option<UsageReport<i64>>,
    cost: Option<ParsedCost>,
    explicit: bool,
}

/// 从原始 stdout 行捕获合法 `session_id`/`thread_id`（仅私有事件使用）。
pub(crate) fn parse_session(raw_line: &str) -> Option<String> {
    let trimmed = raw_line.trim();
    if !trimmed.starts_with('{')
        || (!trimmed.contains("\"session_id\"") && !trimmed.contains("\"thread_id\""))
    {
        return None;
    }
    let value: Value = serde_json::from_str(trimmed).ok()?;
    ["session_id", "thread_id"].into_iter().find_map(|key| {
        let raw = value.get(key)?.as_str()?;
        valid_session(raw).then(|| raw.to_owned())
    })
}

fn valid_session(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 128
        && !raw.starts_with('-')
        && raw
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
}

/// 解析一行原始协议输出为私有 `DriverUsage`；无用量/无法解析为 JSON 时返回 None。
pub(crate) fn parse_usage(
    protocol: Protocol,
    key: &ExecKey,
    raw_line: &str,
) -> Result<Option<DriverUsage>> {
    let trimmed = raw_line.trim();
    if !trimmed.starts_with('{') {
        return Ok(None);
    }
    let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
        return Ok(None);
    };
    if !value.is_object() {
        return Ok(None);
    }
    let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
    let Some(extracted) = extract_usage(protocol, kind, &value) else {
        return Ok(None);
    };
    let has_tokens = extracted.tokens.is_some();
    let has_cost = extracted.cost.is_some();
    // 显式空报（如 `usage:{}`）保留为双 Missing 结算，交由上层终结缺报。
    if !has_tokens && !has_cost && !extracted.explicit {
        return Ok(None);
    }
    let estimated = is_estimated_hint(&value);
    let tokens = apply_estimate(extracted.tokens.unwrap_or(UsageReport::Missing), estimated);
    let (cost_report, raw_cost) = match extracted.cost {
        Some(parsed) => (Some(apply_estimate(parsed.report, estimated)), parsed.raw),
        None => (None, None),
    };
    let cost = cost_report.unwrap_or(UsageReport::Missing);
    let settlement = UsageSettlement {
        request_id: request_id(extracted.namespace, key, &value),
        tokens,
        cost,
    };
    settlement
        .validate()
        .map_err(|err| E::Invalid(format!("invalid decoded usage settlement: {err}")))?;
    Ok(Some(DriverUsage::new(settlement, raw_cost)))
}

fn extract_usage(protocol: Protocol, kind: &str, val: &Value) -> Option<Extracted> {
    match (protocol, kind) {
        (Protocol::Claude, "assistant") => {
            let usage = val.pointer("/message/usage")?;
            Some(Extracted {
                namespace: "claude-msg",
                tokens: claude_tokens(usage),
                cost: claude_cost(val),
                explicit: true,
            })
        }
        (Protocol::Claude, "result") => {
            let has_usage = val.get("usage").is_some_and(Value::is_object);
            let tokens = val
                .get("usage")
                .filter(|usage| usage.is_object())
                .and_then(claude_tokens);
            let cost = claude_cost(val);
            let explicit = has_usage || cost.is_some();
            (tokens.is_some() || cost.is_some() || explicit).then_some(Extracted {
                namespace: "claude-result",
                tokens,
                cost,
                explicit,
            })
        }
        (Protocol::Codex, "turn.completed") => {
            let usage = val.get("usage").filter(|usage| usage.is_object())?;
            let tokens = codex_tokens(usage);
            let cost =
                decimal_cost(val, &["/total_cost_usd", "/cost_usd"]).or_else(|| minor_cost(val));
            Some(Extracted {
                namespace: "codex-turn",
                tokens,
                cost,
                explicit: true,
            })
        }
        (Protocol::Gemini, "result") => {
            let stats = val.get("stats").filter(|stats| stats.is_object());
            let tokens = stats.and_then(gemini_tokens);
            let cost = gemini_cost(val);
            let explicit = stats.is_some() || cost.is_some();
            (tokens.is_some() || cost.is_some() || explicit).then_some(Extracted {
                namespace: "gemini-result",
                tokens,
                cost,
                explicit,
            })
        }
        (_, "usage") => {
            let tokens = legacy_tokens(val);
            let cost =
                decimal_cost(val, &["/total_cost_usd", "/cost_usd"]).or_else(|| minor_cost(val));
            let explicit = val.get("usage").is_some_and(Value::is_object);
            (tokens.is_some() || cost.is_some() || explicit).then_some(Extracted {
                namespace: "usage",
                tokens,
                cost,
                explicit,
            })
        }
        (Protocol::Custom, "result") if val.get("usage").is_some() => {
            let cost =
                decimal_cost(val, &["/total_cost_usd", "/cost_usd"]).or_else(|| minor_cost(val));
            Some(Extracted {
                namespace: "usage",
                tokens: legacy_tokens(val),
                cost,
                explicit: true,
            })
        }
        _ => None,
    }
}

fn claude_cost(val: &Value) -> Option<ParsedCost> {
    decimal_cost(val, &["/total_cost_usd", "/cost_usd"]).or_else(|| minor_cost(val))
}

fn gemini_cost(val: &Value) -> Option<ParsedCost> {
    let pointers = [
        "/stats/total_cost_usd",
        "/stats/cost_usd",
        "/total_cost_usd",
        "/cost_usd",
    ];
    decimal_cost(val, &pointers)
        .or_else(|| minor_cost(val))
        .or_else(|| val.get("stats").and_then(minor_cost))
}

fn is_estimated_hint(val: &Value) -> bool {
    let check = |node: &Value| {
        node.get("estimated").and_then(Value::as_bool) == Some(true)
            || node.get("usage_estimated").and_then(Value::as_bool) == Some(true)
    };
    check(val) || val.get("usage").is_some_and(check) || val.get("stats").is_some_and(check)
}

fn apply_estimate<T>(report: UsageReport<T>, estimated: bool) -> UsageReport<T> {
    match (report, estimated) {
        (UsageReport::Exact(value), true) => UsageReport::Estimated(value),
        (report, _) => report,
    }
}

const EXPLICIT_POINTERS: [(&str, &str); 5] = [
    ("request", "/request_id"),
    ("uuid", "/uuid"),
    ("response", "/response_id"),
    ("id", "/id"),
    ("message", "/message/id"),
];

fn explicit_ids(val: &Value) -> Vec<String> {
    EXPLICIT_POINTERS
        .iter()
        .filter_map(|(label, pointer)| {
            let id = val.pointer(pointer)?.as_str()?;
            (!id.is_empty()).then(|| format!("{label}={id}"))
        })
        .collect()
}

fn request_id(namespace: &str, key: &ExecKey, val: &Value) -> String {
    let explicit = explicit_ids(val);
    let mut hasher = Sha256::new();
    hasher.update(namespace.as_bytes());
    hasher.update([0]);
    if explicit.is_empty() {
        hasher.update(val.to_string().as_bytes());
        hasher.update([0]);
        hasher.update(key.goal_id.as_str().as_bytes());
        hasher.update([0]);
        hasher.update(key.process_id.as_str().as_bytes());
        hasher.update([0]);
        hasher.update(key.generation.to_string().as_bytes());
        hasher.update([0]);
        hasher.update(key.exec_seq.to_string().as_bytes());
    } else {
        for id in &explicit {
            hasher.update(id.as_bytes());
            hasher.update([0]);
        }
    }
    let digest = format!("{:x}", hasher.finalize());
    let short = digest.get(..32).unwrap_or(digest.as_str());
    format!("os1:{namespace}:{short}")
}
