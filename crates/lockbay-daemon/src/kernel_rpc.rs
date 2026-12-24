use crate::{
    api::App, goals::workspace_root_and_terminals, hook_headers::kernel_bearer_token,
    processes::parse_process_id, security::ApiError,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        Path, State,
        rejection::{BytesRejection, JsonRejection},
    },
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use lockbay_core::{CapMask, ProcessId, SafeId};
use lockbay_runtime::{
    kernel::{McpCallBody, McpListRequest, ProcessClaims, ProcessView, ReapRequest, TokenError},
    mcp_hub::{McpCallRequest, McpError, McpToolInfo},
    skills::SkillDocument,
};
use serde_json::Value;

pub(super) fn public_routes() -> Router<App> {
    Router::new()
        .route(
            "/api/kernel/processes/{proc_id}/skills/{skill_id}",
            get(read_skill),
        )
        .route("/api/kernel/processes/{proc_id}/mcp/list", post(mcp_list))
        .route("/api/kernel/processes/{proc_id}/mcp/call", post(mcp_call))
        .route("/api/kernel/processes/{proc_id}/reap", post(reap_process))
        .merge(crate::kernel_rpc_p2::routes())
        .merge(crate::transcript::ws_routes())
}

/// 严格校验内核进程令牌：要求 `X-Lockbay-Client: agent-kernel`，显式拒绝桌面 `daemon.token`，
/// 并绑定 `CapMask` 与路径 `{proc_id}` 归属。
pub(super) async fn authenticate_kernel(
    headers: &HeaderMap,
    app: &App,
    target_proc: &ProcessId,
    required_cap: CapMask,
) -> Result<ProcessClaims, ApiError> {
    let claims = authenticate_kernel_token(headers, app, target_proc, required_cap)?;
    let ws: SafeId = claims
        .workspace_id
        .parse()
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid workspace_id claim"))?;
    let (root, _) = workspace_root_and_terminals(app, ws).await?;
    let kernel = app.kernel.clone();
    let verify_claims = claims.clone();
    tokio::task::spawn_blocking(move || kernel.verify_process_claims(&verify_claims, &root))
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(crate::policy_approvals::map_error)?;
    Ok(claims)
}

fn authenticate_kernel_token(
    headers: &HeaderMap,
    app: &App,
    target_proc: &ProcessId,
    required_cap: CapMask,
) -> Result<ProcessClaims, ApiError> {
    if *app.stopping.borrow() {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "Workspace session is closing",
        ));
    }
    let raw_token = kernel_bearer_token(headers)?;
    if app.auth.verify_bearer(headers) {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "Desktop daemon token is forbidden on kernel endpoints",
        ));
    }
    let claims = app
        .kernel
        .tokens()
        .authorize(raw_token, required_cap)
        .map_err(|err| match err {
            TokenError::Unauthorized => ApiError::new(StatusCode::UNAUTHORIZED, err.to_string()),
            TokenError::Forbidden { .. } => ApiError::new(StatusCode::FORBIDDEN, err.to_string()),
            TokenError::InvalidClaims(msg) => ApiError::new(StatusCode::BAD_REQUEST, msg),
        })?;
    if claims.process_id != *target_proc {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "Process token does not match target process_id",
        ));
    }
    Ok(claims)
}

fn map_mcp_err(err: McpError) -> ApiError {
    let status = match &err {
        McpError::Forbidden(_) => StatusCode::FORBIDDEN,
        McpError::NotFound(_) => StatusCode::NOT_FOUND,
        McpError::Config(_) => StatusCode::BAD_REQUEST,
        McpError::Unavailable(_) | McpError::Timeout(_) => StatusCode::CONFLICT,
        McpError::Protocol(_) | McpError::Io(_) => return ApiError::internal(),
    };
    ApiError::new(status, err.to_string())
}

async fn read_skill(
    State(app): State<App>,
    Path((raw_proc, skill_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<SkillDocument>, ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::SKILLS).await?;
    let ws: SafeId = claims
        .workspace_id
        .parse()
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid workspace_id claim"))?;
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let doc = tokio::task::spawn_blocking(move || kernel.read_skill(&root, &skill_id))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok(Json(doc))
}

async fn mcp_list(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<McpListRequest>, JsonRejection>,
) -> Result<Json<Vec<McpToolInfo>>, ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::MCP_RO).await?;
    let Json(req) =
        body.map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?;
    let hub = app.kernel.mcp_hub();
    let tools =
        tokio::task::spawn_blocking(move || hub.list_tools(&req.server_id, claims.cap_mask))
            .await
            .map_err(|_| ApiError::internal())?
            .map_err(map_mcp_err)?;
    Ok(Json(tools))
}

async fn mcp_call(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<McpCallBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::MCP_RO).await?;
    let Json(req) =
        body.map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?;
    let hub = app.kernel.mcp_hub();
    let call = McpCallRequest {
        server_id: req.server_id,
        tool_name: req.tool_name,
        arguments: req.arguments,
        cap_mask: claims.cap_mask,
    };
    let result = tokio::task::spawn_blocking(move || hub.call_tool(&call))
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(map_mcp_err)?;
    Ok(Json(result))
}

async fn reap_process(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<ProcessView>, ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::REAP).await?;
    let bytes =
        body.map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?;
    let req = if bytes.is_empty() {
        ReapRequest::default()
    } else {
        serde_json::from_slice::<ReapRequest>(&bytes)
            .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?
    };
    let ws: SafeId = claims
        .workspace_id
        .parse()
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid workspace_id claim"))?;
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || kernel.reap_process(&root, &pid, req))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok(Json(view))
}

#[cfg(test)]
mod tests {
    use crate::{
        api::{ServeConfig, router},
        auth::AuthState,
    };
    use axum::{body::Body, http::Request};
    use lockbay_core::{CapMask, GoalId, ProcessId, ProcessKind};
    use lockbay_runtime::{Directory, Registry, kernel::NewTokenClaims, personal::Personal};
    use std::fs;

    #[test]
    fn kernel_credentials_require_unique_headers_and_exact_bearer_syntax()
    -> Result<(), Box<dyn std::error::Error>> {
        use axum::http::HeaderValue;
        let mut headers = Request::builder()
            .header("x-lockbay-client", "agent-kernel")
            .header("authorization", "Bearer token")
            .body(())?
            .into_parts()
            .0
            .headers;
        assert_eq!(super::kernel_bearer_token(&headers).ok(), Some("token"));
        for name in ["x-lockbay-client", "authorization"] {
            let mut dup = headers.clone();
            dup.append(name, headers[name].clone());
            assert!(super::kernel_bearer_token(&dup).is_err());
            for bytes in [&b""[..], b" \t", b"\x80"] {
                let mut invalid = headers.clone();
                invalid.insert(name, HeaderValue::from_bytes(bytes)?);
                assert!(super::kernel_bearer_token(&invalid).is_err());
            }
            let mut missing = headers.clone();
            missing.remove(name);
            assert!(super::kernel_bearer_token(&missing).is_err());
        }
        for raw in [
            " Bearer token",
            "Bearer  token",
            "Bearer token ",
            "Bearer \ttoken",
            "Bearer token\t",
            "Bearer to ken",
        ] {
            headers.insert("authorization", HeaderValue::from_static(raw));
            assert!(super::kernel_bearer_token(&headers).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn kernel_rpc_rejects_daemon_token_and_unauthorized_cap_mask()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;
        let repo = temp.path().join("repo");
        let data = temp.path().join("data");
        fs::create_dir_all(data.join("mcp.d"))?;
        fs::create_dir(&repo)?;
        fs::write(
            data.join("mcp.d/rw.toml"),
            "version = 1\nenabled = true\ncommand = \"python\"\nargs = [\"-V\"]\nread_only = false\n",
        )?;
        let registry = Registry::start(
            &repo,
            Directory {
                data: &data,
                legacy: None,
            },
        )?;
        let ws_id = registry
            .snapshot()
            .active_workspace_id
            .ok_or("missing active workspace")?;
        let (router, app) = router(
            registry,
            ServeConfig {
                data_dir: data.clone(),
                personal: Personal::open(&data)?,
                auth: AuthState::init(&data)?,
                parent_pid: None,
                api_port: 0,
                allow_dev_origin: false,
            },
        );
        let service = hyper_util::service::TowerToHyperService::new(router.into_service::<Body>());
        let daemon_token = fs::read_to_string(data.join("daemon.token"))?;
        let goal_id: GoalId = "goal-captest".parse()?;
        let probe_id: ProcessId = "proc-probe01".parse()?;
        let probe_token = app.kernel.tokens().issue(NewTokenClaims {
            workspace_id: ws_id,
            goal_id,
            process_id: probe_id.clone(),
            kind: ProcessKind::Probe,
            cap_mask: CapMask::for_kind(ProcessKind::Probe),
            depth: 1,
            generation: 1,
            exec_seq: 1,
        })?;

        // 1) daemon.token on kernel RPC -> 403 FORBIDDEN
        let req_daemon = Request::builder()
            .method("GET")
            .uri(format!(
                "/api/kernel/processes/{probe_id}/skills/lockbay.kernel"
            ))
            .header("host", "localhost")
            .header("x-lockbay-client", "agent-kernel")
            .header("authorization", format!("Bearer {}", daemon_token.trim()))
            .body(Body::empty())?;
        let resp = hyper::service::Service::call(&service, req_daemon).await?;
        assert_eq!(resp.status(), 403);

        // 2) Probe token lacks REAP -> 403 FORBIDDEN
        let req_reap = Request::builder()
            .method("POST")
            .uri(format!("/api/kernel/processes/{probe_id}/reap"))
            .header("host", "localhost")
            .header("x-lockbay-client", "agent-kernel")
            .header("authorization", format!("Bearer {}", probe_token.expose()))
            .header("content-type", "application/json")
            .body(Body::from("{}"))?;
        let resp = hyper::service::Service::call(&service, req_reap).await?;
        assert_eq!(resp.status(), 403);

        // 3) Probe token lacks MCP_RW -> calling write tool returns 403 FORBIDDEN
        let req_mcp_write = Request::builder()
            .method("POST")
            .uri(format!("/api/kernel/processes/{probe_id}/mcp/call"))
            .header("host", "localhost")
            .header("x-lockbay-client", "agent-kernel")
            .header("authorization", format!("Bearer {}", probe_token.expose()))
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"server_id":"rw","tool_name":"write_file","arguments":{}}"#,
            ))?;
        let resp = hyper::service::Service::call(&service, req_mcp_write).await?;
        assert_eq!(resp.status(), 403);

        // 4) Unregistered/stale process token is rejected even with SKILLS capability (403)
        let req_skill = Request::builder()
            .method("GET")
            .uri(format!(
                "/api/kernel/processes/{probe_id}/skills/lockbay.kernel"
            ))
            .header("host", "localhost")
            .header("x-lockbay-client", "agent-kernel")
            .header("authorization", format!("Bearer {}", probe_token.expose()))
            .body(Body::empty())?;
        let resp = hyper::service::Service::call(&service, req_skill).await?;
        assert_eq!(resp.status(), 403);
        Ok(())
    }
}
