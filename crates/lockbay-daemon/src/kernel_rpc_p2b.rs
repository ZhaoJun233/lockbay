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
    MergeWorkerRequest, MergeWorkerResponse, ProcessView, SpawnReviewRequest, SubmitVerdictRequest,
    VerdictView,
};
use std::time::Duration;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/api/kernel/processes/{proc_id}/review", post(spawn_review))
        .route(
            "/api/kernel/processes/{proc_id}/verdict",
            post(submit_verdict),
        )
        .route("/api/kernel/processes/{proc_id}/merge", post(merge_worker))
}

fn parse_ws_claim(raw: &str) -> Result<SafeId, ApiError> {
    raw.parse()
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid workspace_id claim"))
}

fn bad_body(err: JsonRejection) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}"))
}

async fn spawn_review(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<SpawnReviewRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ProcessView>), ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::REVIEW).await?;
    let Json(req) = body.map_err(bad_body)?;
    let ws = parse_ws_claim(&claims.workspace_id)?;
    let (root, terminals) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let view =
        tokio::task::spawn_blocking(move || kernel.spawn_review(&claims, &root, terminals, req))
            .await
            .map_err(|_| ApiError::internal())??;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn submit_verdict(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<SubmitVerdictRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<VerdictView>), ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::VERDICT).await?;
    let Json(req) = body.map_err(bad_body)?;
    let ws = parse_ws_claim(&claims.workspace_id)?;
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || kernel.submit_verdict(&claims, &root, req))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn merge_worker(
    State(app): State<App>,
    Path(raw_proc): Path<String>,
    headers: HeaderMap,
    body: Result<Json<MergeWorkerRequest>, JsonRejection>,
) -> Result<Json<MergeWorkerResponse>, ApiError> {
    let pid = parse_process_id(raw_proc)?;
    let claims = authenticate_kernel(&headers, &app, &pid, CapMask::MERGE).await?;
    let Json(req) = body.map_err(bad_body)?;
    let ws = parse_ws_claim(&claims.workspace_id)?;
    let (root, terminals) = workspace_root_and_terminals(&app, ws).await?;
    // 与既有工作区 Worktree 操作共享串行互斥锁，确保顺序合入与清理零并发竞争。
    let wt_guard = tokio::time::timeout(Duration::from_secs(10), terminals.lock_worktrees())
        .await
        .map_err(|_| ApiError::new(StatusCode::CONFLICT, "Workspace worktrees busy"))?;
    let kernel = app.kernel.clone();
    let resp = tokio::task::spawn_blocking(move || {
        let _guard = wt_guard;
        kernel.merge_worker(&claims, &root, &terminals, req)
    })
    .await
    .map_err(|_| ApiError::internal())??;
    Ok(Json(resp))
}
