use crate::{
    api::{App, workspace_id},
    goals::workspace_root_and_terminals,
    kernel_maint::effective_ttl,
    security::{ApiError, allowed_origins},
};
use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Path, Query, Request, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::{Method, StatusCode, header},
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
};
use lockbay_runtime::{
    ArtifactError, WorkspaceAccess,
    kernel::{
        AuditPage, AuditQuery, AuditReadError, TeardownRequest, TeardownResponse, WorktreeLedger,
    },
    mcp_hub::{HubSnapshot, McpError, ToolSnapshot},
    skills::{SkillDocument, SkillScope, validate_skill_id},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub(super) mod settings;

pub(super) fn routes(app: App) -> Router<App> {
    Router::new()
        .route("/api/workspaces/{ws_id}/skills/{skill_id}", get(skill))
        .route("/api/mcp/hub/servers", get(servers))
        .route("/api/mcp/hub/servers/{id}/tools", get(tools))
        .route("/api/mcp/hub/servers/{id}/probe", post(probe))
        .route("/api/workspaces/{ws_id}/worktrees", get(ledger))
        .route(
            "/api/workspaces/{ws_id}/worktrees/{id}/teardown",
            post(teardown),
        )
        .route("/api/audit/events", get(events))
        .layer(DefaultBodyLimit::max(4096))
        .merge(settings::routes())
        .route_layer(middleware::from_fn_with_state(app, guard))
}
fn invalid() -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, "Invalid secondary page request")
}
async fn guard(State(app): State<App>, req: Request, next: Next) -> Result<Response, ApiError> {
    let mut origins = req.headers().get_all(header::ORIGIN).iter();
    if origins.next().is_some_and(|o| {
        !allowed_origins(app.allow_dev_origin)
            .iter()
            .any(|v| o == *v)
    }) || origins.next().is_some()
    {
        return Err(ApiError::new(StatusCode::FORBIDDEN, "Untrusted Origin"));
    }
    let mut types = req.headers().get_all(header::CONTENT_TYPE).iter();
    let ty = types.next();
    let writes = matches!(*req.method(), Method::POST | Method::PATCH);
    let accepts_query = req.uri().path() == "/api/audit/events"
        || req
            .extensions()
            .get::<axum::extract::MatchedPath>()
            .is_some_and(|p| p.as_str() == "/api/workspaces/{ws_id}/usage/summary");
    if types.next().is_some()
        || (ty.is_some() || writes) && ty.is_none_or(|v| v != "application/json")
        || req.uri().query().is_some() && !accepts_query
        || !writes
            && (req.headers().contains_key(header::TRANSFER_ENCODING)
                || req
                    .headers()
                    .get(header::CONTENT_LENGTH)
                    .is_some_and(|v| v != "0"))
    {
        return Err(invalid());
    }
    Ok(next.run(req).await)
}
#[derive(Serialize, JsonSchema)]
pub(super) struct SkillDetail {
    #[serde(flatten)]
    doc: SkillDocument,
    source: SkillScope,
    body_bytes: usize,
}
async fn skill(
    State(app): State<App>,
    Path((ws, id)): Path<(String, String)>,
) -> Result<Json<SkillDetail>, ApiError> {
    validate_skill_id(&id).map_err(|_| invalid())?;
    let (root, _) = workspace_root_and_terminals(&app, workspace_id(ws)?).await?;
    let doc = tokio::task::spawn_blocking(move || app.kernel.read_skill(&root, &id))
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(|e| match e {
            ArtifactError::Missing(_) => ApiError::new(StatusCode::NOT_FOUND, "Skill not found"),
            _ => ApiError::internal(),
        })?;
    Ok(Json(SkillDetail {
        source: doc.scope,
        body_bytes: doc.body.len(),
        doc,
    }))
}
async fn servers(State(app): State<App>) -> Json<HubSnapshot> {
    Json(app.kernel.mcp_hub().snapshot())
}
fn mcp_error(e: McpError) -> ApiError {
    match e {
        McpError::NotFound(_) => ApiError::new(StatusCode::NOT_FOUND, "Unknown MCP server"),
        McpError::Unavailable(_) => {
            ApiError::new(StatusCode::CONFLICT, "MCP server disabled or busy")
        }
        McpError::Timeout(_) => {
            ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "MCP probe timed out")
        }
        _ => ApiError::internal(),
    }
}
async fn tools(
    State(app): State<App>,
    Path(id): Path<String>,
) -> Result<Json<ToolSnapshot>, ApiError> {
    id.parse::<lockbay_core::SafeId>().map_err(|_| invalid())?;
    app.kernel
        .mcp_hub()
        .cached_tools(&id)
        .map(Json)
        .map_err(mcp_error)
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ProbeRequest {}
async fn probe(
    State(app): State<App>,
    Path(id): Path<String>,
    body: Result<Json<ProbeRequest>, JsonRejection>,
) -> Result<Json<ToolSnapshot>, ApiError> {
    let Json(ProbeRequest {}) = body.map_err(|_| invalid())?;
    id.parse::<lockbay_core::SafeId>().map_err(|_| invalid())?;
    tokio::task::spawn_blocking(move || app.kernel.mcp_hub().probe(&id))
        .await
        .map_err(|_| ApiError::internal())?
        .map(Json)
        .map_err(mcp_error)
}
async fn ledger(
    State(app): State<App>,
    Path(ws): Path<String>,
) -> Result<Json<WorktreeLedger>, ApiError> {
    let kernel = app.kernel.clone();
    app.on_worktrees(workspace_id(ws)?, move |root, _| {
        let result = kernel
            .worktree_ledger(root, effective_ttl())
            .map_err(|e| match e {
                ArtifactError::Conflict(_) => {
                    ApiError::new(StatusCode::CONFLICT, "Worktree snapshot unavailable")
                }
                _ => ApiError::internal(),
            })?;
        Ok(move |_: &mut WorkspaceAccess<'_>| Ok(Json(result)))
    })
    .await
}
async fn teardown(
    State(app): State<App>,
    Path((ws, raw)): Path<(String, String)>,
    body: Result<Json<TeardownRequest>, JsonRejection>,
) -> Result<Json<TeardownResponse>, ApiError> {
    let Json(request) = body.map_err(|_| invalid())?;
    let id = raw.parse().map_err(|_| invalid())?;
    let kernel = app.kernel.clone();
    app.on_worktrees_with_timeout(
        workspace_id(ws)?,
        std::time::Duration::from_secs(15),
        move |root, hub| {
            let response = kernel.prepare_worktree_teardown(root, hub, &id, request)?;
            Ok(move |_: &mut WorkspaceAccess<'_>| Ok(Json(response)))
        },
    )
    .await
}
async fn events(
    State(app): State<App>,
    query: Result<Query<AuditQuery>, QueryRejection>,
) -> Result<Json<AuditPage>, ApiError> {
    let Query(q) = query.map_err(|_| invalid())?;
    tokio::task::spawn_blocking(move || app.kernel.audit_page(q))
        .await
        .map_err(|_| ApiError::internal())?
        .map(Json)
        .map_err(|e| match e {
            AuditReadError::Invalid => invalid(),
            AuditReadError::Busy => {
                ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Audit database busy")
            }
            AuditReadError::Unavailable => ApiError::internal(),
        })
}
