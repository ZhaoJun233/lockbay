use crate::{
    api::App,
    hook_headers::{HookClient, bearer_token, client_domain},
    hook_kernel, hook_request,
    manual::{id, notifier},
    security::{self, ApiError},
    task_request::non_blank_str,
};
use axum::{
    Json,
    body::Bytes,
    extract::{State, rejection::BytesRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use lockbay_core::SafeId;
use lockbay_runtime::manual::CheckResult;
use serde_json::Value;
use std::path::Path;

fn bad(s: &str) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, s)
}

fn optional(raw: Option<&Value>, field: &str) -> Result<Option<SafeId>, ApiError> {
    match raw {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(v)) if v.trim().is_empty() => Ok(None),
        Some(Value::String(v)) => Ok(Some(id(v, field)?)),
        _ => Err(bad(&format!("{field}: Input should be a valid string"))),
    }
}

/// `/api/policy/check` 按 `X-Lockbay-Client` 身份域硬分流：cli-hook 走冻结旧轨，agent-kernel 走内核策略。
pub(super) async fn check(
    State(app): State<App>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Response, ApiError> {
    let client = client_domain(&headers)?;
    bearer_token(&headers)?;
    if *app.stopping.borrow() {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "Workspace session is closing",
        ));
    }
    let bytes = body.map_err(|_| bad("body: Invalid request payload"))?;
    match client {
        HookClient::CliHook => cli_hook(app, &headers, &bytes)
            .await
            .map(IntoResponse::into_response),
        HookClient::AgentKernel => {
            // 身份域交叉拒绝先于请求体解析：桌面令牌不得进入内核策略域。
            if app.auth.verify_bearer(&headers) {
                return Err(ApiError::new(
                    StatusCode::FORBIDDEN,
                    "Desktop daemon token is forbidden on kernel endpoints",
                ));
            }
            let req = hook_request::parse_kernel_policy(&bytes)?;
            hook_kernel::handle(app, headers, req).await
        }
    }
}

async fn cli_hook(
    app: App,
    headers: &HeaderMap,
    bytes: &[u8],
) -> Result<Json<CheckResult>, ApiError> {
    security::bearer(headers, &app.auth)?;
    let v: Value =
        serde_json::from_slice(bytes).map_err(|_| bad("body: Invalid request payload"))?;
    let o = v
        .as_object()
        .ok_or_else(|| bad("body: Invalid request payload"))?;
    let owner = optional(o.get("workspace_id"), "body.workspace_id")?;
    optional(o.get("task_id"), "body.task_id")?; // Scope is assigned by the slot, never by the caller.
    let agent = id(&non_blank_str(o, "agent_id", 64)?, "body.agent_id")?;
    let cmd = non_blank_str(o, "command", 32768)?;
    let cwd = non_blank_str(o, "cwd", 4096)?;
    let bus = app.clone();
    let decision = app
        .access(move |r| {
            let unknown = || ApiError::new(StatusCode::FORBIDDEN, "Unknown or inactive workspace");
            let ws = owner
                .or_else(|| r.snapshot().active_workspace_id?.parse().ok())
                .ok_or_else(unknown)?;
            let notify = notifier(&bus, &ws.to_string());
            let s = r.scope(ws).map_err(|_| unknown())?;
            Ok(s.terminals()
                .check(&agent, cmd, (s.root(), Path::new(&cwd)), notify)?)
        })
        .await?;
    Ok(Json(decision.resolve().await))
}
