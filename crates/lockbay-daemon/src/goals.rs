use crate::{
    api::{App, workspace_id},
    events::Event,
    security::ApiError,
};
use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    http::StatusCode,
    routing::{get, patch, post},
};
use lockbay_core::{GoalId, SafeId};
use lockbay_runtime::{
    kernel::{
        AgentOsKernel, AgentOsPresetView, CreateGoalRequest, GoalMessageRequest, GoalView,
        KernelNotice, UpdatePermissionRequest,
    },
    manual::Terminals,
};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::broadcast;

#[rustfmt::skip]
pub(super) fn make_kernel(data_dir: PathBuf, api_port: u16, events: broadcast::Sender<Event>) -> Arc<AgentOsKernel> {
    let notify = Arc::new(move |notice: KernelNotice| {
        let ev = match notice {
            KernelNotice::GoalUpdated { workspace_id, payload } => Event::GoalUpdated { workspace_id, payload },
            KernelNotice::ProcessUpdated { workspace_id, payload } => Event::ProcessUpdated { workspace_id, payload },
            KernelNotice::ProcessReaped { workspace_id, payload } => Event::ProcessReaped { workspace_id, payload },
            KernelNotice::ProcessAskRequired { workspace_id, payload } => Event::ProcessAskRequired { workspace_id, payload },
            KernelNotice::ReviewCompleted { workspace_id, payload } => Event::ReviewCompleted { workspace_id, payload },
        };
        let _ = events.send(ev);
    });
    Arc::new(AgentOsKernel::new(data_dir, api_port, Some(notify)))
}
pub(super) fn desktop_routes() -> Router<App> {
    Router::new()
        .route("/api/agent-os/presets", get(list_presets))
        .route(
            "/api/workspaces/{ws_id}/goals",
            get(list_goals).post(create_goal),
        )
        .route(
            "/api/workspaces/{ws_id}/goals/{goal_id}/message",
            post(send_message),
        )
        .route(
            "/api/workspaces/{ws_id}/goals/{goal_id}/permission",
            patch(update_permission),
        )
        .route(
            "/api/workspaces/{ws_id}/goals/{goal_id}/resume",
            post(resume_goal),
        )
        .route(
            "/api/workspaces/{ws_id}/goals/{goal_id}/cancel",
            post(cancel_goal),
        )
        .merge(crate::processes::routes())
        .merge(crate::asks::routes())
        .merge(crate::skills::routes())
        .merge(crate::transcript::http_routes())
}

pub(super) fn parse_goal_id(raw: String) -> Result<GoalId, ApiError> {
    raw.parse().map_err(|err: lockbay_core::InvalidId| {
        ApiError::new(StatusCode::BAD_REQUEST, format!("path.goal_id: {err}"))
    })
}

pub(super) async fn workspace_root_and_terminals(
    app: &App,
    ws: SafeId,
) -> Result<(PathBuf, Terminals), ApiError> {
    app.access(move |r| {
        let scope = r.scope(ws)?;
        Ok((scope.root().to_path_buf(), scope.terminals()))
    })
    .await
}

async fn list_presets() -> Result<Json<Vec<AgentOsPresetView>>, ApiError> {
    let presets = tokio::task::spawn_blocking(AgentOsPresetView::list)
        .await
        .map_err(|_| ApiError::internal())?;
    Ok(Json(presets))
}

async fn create_goal(
    State(app): State<App>,
    Path(raw_ws): Path<String>,
    body: Result<Json<CreateGoalRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<GoalView>), ApiError> {
    let ws = workspace_id(raw_ws)?;
    let Json(req) =
        body.map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?;
    let (root, terminals) = workspace_root_and_terminals(&app, ws.clone()).await?;
    let wt_guard = if req.isolation_mode == "worktree" {
        Some(
            tokio::time::timeout(Duration::from_secs(10), terminals.lock_worktrees())
                .await
                .map_err(|_| ApiError::new(StatusCode::CONFLICT, "Workspace worktrees busy"))?,
        )
    } else {
        None
    };
    let kernel = app.kernel.clone();
    let ws_str = ws.to_string();
    let view = tokio::task::spawn_blocking(move || {
        let _guard = wt_guard;
        kernel.create_goal(&ws_str, &root, terminals, req)
    })
    .await
    .map_err(|_| ApiError::internal())??;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn list_goals(
    State(app): State<App>,
    Path(raw_ws): Path<String>,
) -> Result<Json<Vec<GoalView>>, ApiError> {
    let ws = workspace_id(raw_ws)?;
    let (root, _) = workspace_root_and_terminals(&app, ws.clone()).await?;
    let kernel = app.kernel.clone();
    let ws_str = ws.to_string();
    let goals = tokio::task::spawn_blocking(move || kernel.list_goals(&ws_str, &root))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok(Json(goals))
}

async fn send_message(
    State(app): State<App>,
    Path((raw_ws, raw_goal)): Path<(String, String)>,
    body: Result<Json<GoalMessageRequest>, JsonRejection>,
) -> Result<Json<GoalView>, ApiError> {
    let ws = workspace_id(raw_ws)?;
    let gid = parse_goal_id(raw_goal)?;
    let Json(req) =
        body.map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?;
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || kernel.send_goal_message(&root, &gid, req))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok(Json(view))
}

async fn update_permission(
    State(app): State<App>,
    Path((raw_ws, raw_goal)): Path<(String, String)>,
    body: Result<Json<UpdatePermissionRequest>, JsonRejection>,
) -> Result<Json<GoalView>, ApiError> {
    let ws = workspace_id(raw_ws)?;
    let gid = parse_goal_id(raw_goal)?;
    let Json(req) =
        body.map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?;
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || kernel.update_goal_permission(&root, &gid, req))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok(Json(view))
}

async fn cancel_goal(
    State(app): State<App>,
    Path((raw_ws, raw_goal)): Path<(String, String)>,
) -> Result<Json<GoalView>, ApiError> {
    let ws = workspace_id(raw_ws)?;
    let gid = parse_goal_id(raw_goal)?;
    let (root, terminals) = workspace_root_and_terminals(&app, ws).await?;
    let wt_guard = tokio::time::timeout(Duration::from_secs(10), terminals.lock_worktrees())
        .await
        .map_err(|_| ApiError::new(StatusCode::CONFLICT, "Workspace worktrees busy"))?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || {
        let _guard = wt_guard;
        kernel.cancel_goal(&root, &gid)
    })
    .await
    .map_err(|_| ApiError::internal())??;
    Ok(Json(view))
}

#[rustfmt::skip]
async fn resume_goal(
    State(app): State<App>,
    Path((raw_ws, raw_goal)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    body: Result<Json<lockbay_runtime::kernel::ResumeGoalRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<GoalView>), ApiError> {
    let ws = workspace_id(raw_ws)?;
    let gid = parse_goal_id(raw_goal)?;
    let mut req = body.map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?.0;
    req.resolve_key(headers.get("idempotency-key").and_then(|v| v.to_str().ok()));
    let (root, terminals) = ensure_workspace_open(&app, ws).await?;
    let wt_guard = tokio::time::timeout(Duration::from_secs(10), terminals.lock_worktrees())
        .await.map_err(|_| ApiError::new(StatusCode::CONFLICT, "Workspace worktrees busy"))?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || { let _guard = wt_guard; kernel.resume_goal(&root, terminals, &gid, req) })
        .await.map_err(|_| ApiError::internal())??;
    Ok((StatusCode::CREATED, Json(view)))
}

#[rustfmt::skip]
async fn ensure_workspace_open(app: &App, ws: SafeId) -> Result<(PathBuf, Terminals), ApiError> {
    match workspace_root_and_terminals(app, ws.clone()).await {
        Ok(pair) => Ok(pair),
        Err(err) => {
            let recent = app.access(|r| Ok(r.snapshot().recent_workspaces)).await?;
            let Some(path) = recent.into_iter().find(|p| lockbay_core::WorkspaceId::for_resolved_root(p).to_string() == ws.as_str()) else { return Err(err); };
            let prepare = app.access(move |r| Ok(r.prepare_open(PathBuf::from(path)))).await?;
            let change = tokio::task::spawn_blocking(prepare).await.map_err(|_| ApiError::internal())??;
            app.change(change).await?;
            workspace_root_and_terminals(app, ws).await
        }
    }
}
