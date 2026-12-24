use crate::security::ApiError;
use axum::http::{HeaderMap, StatusCode};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HookClient {
    CliHook,
    AgentKernel,
}

/// 严格读取唯一头：缺失、重复、非可见 ASCII/UTF-8 或空白值一律拒绝，绝不静默取第一个。
fn exactly_one<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
    label: &'static str,
) -> Result<&'a str, ApiError> {
    let mut values = headers.get_all(name).iter();
    let Some(first) = values.next() else {
        return Err(bad(format!("Missing {label} header")));
    };
    if values.next().is_some() {
        return Err(bad(format!("Duplicate {label} header")));
    }
    let value = first
        .to_str()
        .map_err(|_| bad(format!("Invalid {label} header")))?;
    if value.trim().is_empty() {
        return Err(bad(format!("Empty {label} header")));
    }
    Ok(value)
}

fn bad(message: String) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, message)
}

/// 仅接受互不降级的两种身份域：cli-hook 与 agent-kernel；desktop-ui 等别名一律硬拒绝。
pub(super) fn client_domain(headers: &HeaderMap) -> Result<HookClient, ApiError> {
    match exactly_one(headers, "x-lockbay-client", "X-Lockbay-Client")? {
        "cli-hook" => Ok(HookClient::CliHook),
        "agent-kernel" => Ok(HookClient::AgentKernel),
        _ => Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "Missing or invalid X-Lockbay-Client header",
        )),
    }
}

pub(super) fn kernel_bearer_token(headers: &HeaderMap) -> Result<&str, ApiError> {
    if client_domain(headers)? != HookClient::AgentKernel {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "Missing or invalid X-Lockbay-Client header",
        ));
    }
    bearer_token(headers)
}

pub(super) fn bearer_token(headers: &HeaderMap) -> Result<&str, ApiError> {
    let unauthorized = || {
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            "Missing or invalid Authorization Bearer token",
        )
    };
    let raw = exactly_one(headers, "authorization", "Authorization").map_err(|_| unauthorized())?;
    raw.strip_prefix("Bearer ")
        .filter(|token| !token.is_empty() && !token.contains(char::is_whitespace))
        .ok_or_else(unauthorized)
}
