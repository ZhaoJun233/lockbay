use crate::{
    api::{App, workspace_id},
    events::{Event, TaskDeletedPayload},
    security::ApiError,
    task_request::{decode_create, decode_retry},
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use lockbay_core::SafeId;
use lockbay_runtime::WorkspaceAccess;
use lockbay_runtime::tasks::TaskBoard;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/api/workspaces/{ws_id}/tasks", get(list).post(create))
        .route("/api/workspaces/{ws_id}/tasks/{task_id}/retry", post(retry))
        .route("/api/workspaces/{ws_id}/tasks/{task_id}", delete(remove))
        .route("/api/workspaces/{ws_id}/tasks/{task_id}/log", get(log))
        .route(
            "/api/workspaces/{ws_id}/tasks/{task_id}/usage/requests",
            get(crate::metering::receipts),
        )
        .route(
            "/api/workspaces/{ws_id}/tasks/{task_id}/usage",
            get(crate::metering::status),
        )
}

fn task_id(raw: &str) -> Result<SafeId, ApiError> {
    raw.parse().map_err(|e: lockbay_core::InvalidId| {
        ApiError::new(StatusCode::BAD_REQUEST, format!("path.task_id: {e}"))
    })
}

async fn list(State(app): State<App>, Path(ws): Path<String>) -> Result<Response, ApiError> {
    let ws = workspace_id(ws)?;
    let tasks = app
        .on_board(ws, move |scope| {
            Ok(TaskBoard::new(scope.root(), &scope.agents()).list()?)
        })
        .await?;
    Ok(Json(tasks).into_response())
}

async fn create(
    State(app): State<App>,
    Path(ws): Path<String>,
    body: Result<Json<crate::metering::Creation>, axum::extract::rejection::JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(raw) =
        body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "body: Invalid request payload"))?;
    let input = decode_create(serde_json::Value::Object(raw.fields))?;
    let owner = ws.clone();
    let ws = workspace_id(ws)?;
    let events = app.events.clone();
    let publish = move |task: lockbay_runtime::tasks::TaskSpec| {
        let payload = serde_json::to_value(&task).map_err(|_| ApiError::internal())?;
        let _ = events.send(Event::TaskUpdated {
            workspace_id: owner,
            payload,
        });
        Ok(task)
    };
    let created = if input.depends_on.is_empty() {
        app.on_board(ws, move |s| {
            publish(TaskBoard::new(s.root(), &s.agents()).create_metered(input, &raw.usage_limits)?)
        })
        .await?
    } else {
        app.on_worktrees(ws, move |root, hub| {
            let insert =
                TaskBoard::new(root, &hub.snapshot()).prepare_create(input, raw.usage_limits)?;
            Ok(move |_: &mut WorkspaceAccess<'_>| publish(insert()?))
        })
        .await?
    };
    Ok(Json(created).into_response())
}

async fn retry(
    State(app): State<App>,
    Path((ws, raw_id)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let id = task_id(&raw_id)?;
    let input = decode_retry(&body)?;
    let owner = ws.clone();
    let ws = workspace_id(ws)?;
    let events = app.events.clone();
    let updated = app
        .on_worktrees(ws, move |root, hub| {
            let publish = TaskBoard::new(root, &hub.snapshot()).prepare_retry(&id, input)?;
            Ok(move |_: &mut WorkspaceAccess<'_>| {
                let task = publish()?;
                let payload = serde_json::to_value(&task).map_err(|_| ApiError::internal())?;
                let _ = events.send(Event::TaskUpdated {
                    workspace_id: owner,
                    payload,
                });
                Ok(task)
            })
        })
        .await?;
    Ok(Json(updated).into_response())
}

async fn remove(
    State(app): State<App>,
    Path((ws, raw_id)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let id = task_id(&raw_id)?;
    let owner = ws.clone();
    let ws = workspace_id(ws)?;
    let events = app.events.clone();
    let deleted = app
        .on_worktrees(ws, move |root, hub| {
            let publish = TaskBoard::new(root, &hub.snapshot()).prepare_delete(&id)?;
            Ok(move |_: &mut WorkspaceAccess<'_>| {
                let (result, updates) = publish()?;
                for payload in updates {
                    let _ = events.send(Event::TaskUpdated {
                        workspace_id: owner.clone(),
                        payload,
                    });
                }
                let _ = events.send(Event::TaskDeleted {
                    workspace_id: owner,
                    payload: TaskDeletedPayload {
                        task_id: result.task_id.clone(),
                    },
                });
                Ok(result)
            })
        })
        .await?;
    Ok(Json(deleted).into_response())
}

async fn log(
    State(app): State<App>,
    Path((ws, raw_id)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let id = task_id(&raw_id)?;
    let ws = workspace_id(ws)?;
    let result = app
        .on_board(ws, move |scope| {
            Ok(TaskBoard::new(scope.root(), &scope.agents()).read_log(&id)?)
        })
        .await?;
    Ok(Json(result).into_response())
}
