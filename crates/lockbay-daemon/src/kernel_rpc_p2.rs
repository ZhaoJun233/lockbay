use crate::{
    api::App, goals::workspace_root_and_terminals, kernel_rpc::authenticate_kernel,
    processes::parse_process_id, security::ApiError,
};
use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    routing::post,
};
use lockbay_core::{CapMask, SafeId};
use lockbay_runtime::kernel::{
    AskParentRequest, AwaitProcessesRequest, AwaitProcessesResponse, ForkWorkerRequest,
    ProcessAskView, ProcessView, ReplyAskRequest, SpawnProbeRequest,
};
use std::time::Duration;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/api/kernel/processes/{proc_id}/fork", post(fork_worker))
        .route("/api/kernel/processes/{proc_id}/probe", post(spawn_probe))
        .route(
            "/api/kernel/processes/{proc_id}/await",
            post(await_processes),
        )
        .route("/api/kernel/processes/{proc_id}/ask", post(ask_parent))
        .route("/api/kernel/processes/{proc_id}/reply", post(reply_ask))
        .merge(crate::kernel_rpc_p2b::routes())
}

fn parse_ws_claim(raw: &str) -> Result<SafeId, ApiError> {
    raw.parse()
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid workspace_id claim"))
}

fn bad_body(err: JsonRejection) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}"))
}

async fn fork_worker(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<ForkWorkerRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ProcessView>), ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::FORK).await?;
    let Json(req) = body.map_err(bad_body)?;
    let ws = parse_ws_claim(&claims.workspace_id)?;
    let (root, terminals) = workspace_root_and_terminals(&app, ws).await?;
    let wt_guard = tokio::time::timeout(Duration::from_secs(10), terminals.lock_worktrees())
        .await
        .map_err(|_| ApiError::new(StatusCode::CONFLICT, "Workspace worktrees busy"))?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || {
        let _guard = wt_guard;
        kernel.fork_worker(&claims, &root, terminals, req)
    })
    .await
    .map_err(|_| ApiError::internal())??;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn spawn_probe(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<SpawnProbeRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ProcessView>), ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::PROBE).await?;
    let Json(req) = body.map_err(bad_body)?;
    let ws = parse_ws_claim(&claims.workspace_id)?;
    let (root, terminals) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let view =
        tokio::task::spawn_blocking(move || kernel.spawn_probe(&claims, &root, terminals, req))
            .await
            .map_err(|_| ApiError::internal())??;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn await_processes(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<AwaitProcessesRequest>, JsonRejection>,
) -> Result<Json<AwaitProcessesResponse>, ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::AWAIT).await?;
    let Json(req) = body.map_err(bad_body)?;
    let ws = parse_ws_claim(&claims.workspace_id)?;
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let res = tokio::task::spawn_blocking(move || kernel.await_processes(&claims, &root, req))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok(Json(res))
}

async fn ask_parent(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<AskParentRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ProcessAskView>), ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::ASK_PARENT).await?;
    let Json(req) = body.map_err(bad_body)?;
    let ws = parse_ws_claim(&claims.workspace_id)?;
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || kernel.ask_parent(&claims, &root, req))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn reply_ask(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<ReplyAskRequest>, JsonRejection>,
) -> Result<Json<ProcessAskView>, ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::REPLY).await?;
    let Json(req) = body.map_err(bad_body)?;
    let ws = parse_ws_claim(&claims.workspace_id)?;
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let view =
        tokio::task::spawn_blocking(move || kernel.reply_or_escalate_ask(&claims, &root, req))
            .await
            .map_err(|_| ApiError::internal())??;
    Ok(Json(view))
}
