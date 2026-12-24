use crate::{
    api::{App, workspace_id},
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
        AgentOsKernel, AgentOsPresetView, AgentOsSnapshotView, CreateGoalRequest,
        GoalMessageRequest, GoalView, UpdatePermissionRequest,
    },
    manual::Terminals,
};
use std::{path::PathBuf, sync::Arc, time::Duration};

/// Agent OS 通知不再广播至旧 `/ws/events`；控制面事件统一由 SQLite 事件流与会话唤醒投递。
pub(super) fn make_kernel(data_dir: PathBuf, api_port: u16) -> Arc<AgentOsKernel> {
    let kernel = AgentOsKernel::new(data_dir, api_port, None);
    let disabled = std::env::var("LOCKBAY_POLICY_APPROVAL_CHANNEL").is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "off" | "disabled" | "none" | "0"
        )
    });
    let timeout = std::env::var("LOCKBAY_POLICY_APPROVAL_TIMEOUT_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(3600));
    kernel.configure_policy_approvals(!disabled, timeout);
    Arc::new(kernel)
}
pub(super) fn desktop_routes() -> Router<App> {
    Router::new()
        .route("/api/agent-os/presets", get(list_presets))
        .route(
            "/api/workspaces/{ws_id}/agent-os/snapshot",
            get(agent_os_snapshot),
        )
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

async fn agent_os_snapshot(
    State(app): State<App>,
    Path(raw_ws): Path<String>,
) -> Result<Json<AgentOsSnapshotView>, ApiError> {
    let ws = workspace_id(raw_ws)?;
    let (root, _) = workspace_root_and_terminals(&app, ws.clone()).await?;
    let ws_str = ws.to_string();
    let kernel = app.kernel.clone();
    let guard_app = app.clone();
    let view = tokio::task::spawn_blocking(move || -> Result<AgentOsSnapshotView, ApiError> {
        guard_app.ensure_workspace_ready(&ws_str, &root)?;
        Ok(kernel.read_workspace_agent_os_snapshot(&root, &ws_str)?)
    })
    .await
    .map_err(|_| ApiError::internal())??;
    Ok(Json(view))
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
