use super::{parse_goal_id, workspace_root_and_terminals};
use crate::{
    api::{App, workspace_id},
    security::ApiError,
};
use axum::{
    Json,
    extract::{Path, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
};
use lockbay_core::SafeId;
use lockbay_runtime::{
    kernel::{GoalView, ResumeGoalRequest},
    manual::Terminals,
};
use std::{path::PathBuf, time::Duration};

pub(super) async fn resume_goal(
    State(app): State<App>,
    Path((raw_ws, raw_goal)): Path<(String, String)>,
    headers: HeaderMap,
    body: Result<Json<ResumeGoalRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<GoalView>), ApiError> {
    let ws = workspace_id(raw_ws)?;
    let gid = parse_goal_id(raw_goal)?;
    let mut req = body
        .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?
        .0;
    req.resolve_key(headers.get("idempotency-key").and_then(|v| v.to_str().ok()));
    let (root, terminals) = ensure_workspace_open(&app, ws).await?;
    let wt_guard = tokio::time::timeout(Duration::from_secs(10), terminals.lock_worktrees())
        .await
        .map_err(|_| ApiError::new(StatusCode::CONFLICT, "Workspace worktrees busy"))?;
    let kernel = app.kernel.clone();
    let view = tokio::task::spawn_blocking(move || {
        let _guard = wt_guard;
        kernel.resume_goal(&root, terminals, &gid, req)
    })
    .await
    .map_err(|_| ApiError::internal())??;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn ensure_workspace_open(app: &App, ws: SafeId) -> Result<(PathBuf, Terminals), ApiError> {
    match workspace_root_and_terminals(app, ws.clone()).await {
        Ok(pair) => Ok(pair),
        Err(err) => {
            let recent = app.access(|r| Ok(r.snapshot().recent_workspaces)).await?;
            let Some(path) = recent.into_iter().find(|p| {
                lockbay_core::WorkspaceId::for_resolved_root(p).to_string() == ws.as_str()
            }) else {
                return Err(err);
            };
            let prepare = app
                .access(move |r| Ok(r.prepare_open(PathBuf::from(path))))
                .await?;
            let change = tokio::task::spawn_blocking(prepare)
                .await
                .map_err(|_| ApiError::internal())??;
            app.change(change).await?;
            workspace_root_and_terminals(app, ws).await
        }
    }
}
