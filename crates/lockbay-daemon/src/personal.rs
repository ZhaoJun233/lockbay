use crate::{
    api::App,
    security::{ApiError, allowed_origins},
};
use axum::extract::{
    DefaultBodyLimit, Path, Query,
    rejection::{BytesRejection, PathRejection, QueryRejection},
};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use lockbay_runtime::personal::{Deleted, MemoryError, NewRecord, Page, Personal, Record};
use lockbay_runtime::personal::{Discovery, Jobs, Servers};

pub(super) fn routes(app: App) -> Router<App> {
    Router::new()
        .route("/api/agents/discover", get(discover))
        .route("/api/mcp/servers", get(servers))
        .route("/api/schedules/jobs", get(jobs))
        .route("/api/memory/records", get(records).post(create))
        .route("/api/memory/records/{id}", axum::routing::delete(remove))
        .layer(DefaultBodyLimit::max(16384))
        .route_layer(middleware::from_fn_with_state(app, guard))
}
fn invalid() -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, "Invalid personal request")
}
pub(super) async fn cache_policy(req: Request, next: Next) -> Response {
    let personal = req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .is_some_and(|path| {
            matches!(
                path.as_str(),
                "/api/workspaces/{ws_id}/usage/summary"
                    | "/api/diagnostics"
                    | "/api/policy/simulate"
                    | "/api/settings/defaults"
                    | "/api/workspaces/{ws_id}/skills/{skill_id}"
                    | "/api/mcp/hub/servers"
                    | "/api/mcp/hub/servers/{id}/tools"
                    | "/api/mcp/hub/servers/{id}/probe"
                    | "/api/workspaces/{ws_id}/worktrees"
                    | "/api/workspaces/{ws_id}/worktrees/{id}/teardown"
                    | "/api/audit/events"
                    | "/api/workspaces/{ws_id}/tasks/{task_id}/usage"
                    | "/api/workspaces/{ws_id}/tasks/{task_id}/usage/requests"
                    | "/api/workspaces/{ws_id}/tasks/{task_id}/usage/events"
                    | "/api/workspaces/{ws_id}/goals/{goal_id}/transcript"
                    | "/api/workspaces/{ws_id}/goals/{goal_id}/resume"
                    | "/api/diagnostics/providers"
                    | "/api/workspaces/{ws_id}/processes/{proc_id}/log"
                    | "/api/workspaces/{ws_id}/processes/{proc_id}/review"
                    | "/api/workspaces/{ws_id}/processes/{proc_id}/usage"
                    | "/api/usage/gateway"
                    | "/api/agent-os/shutdown-active"
                    | "/api/internal/ownership-challenge"
                    | "/api/internal/managed-shutdown"
                    | "/api/agents/discover"
                    | "/api/mcp/servers"
                    | "/api/schedules/jobs"
                    | "/api/memory/records"
                    | "/api/memory/records/{id}"
            )
        });
    let mut response = next.run(req).await;
    if personal {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    response
}
async fn guard(State(app): State<App>, req: Request, next: Next) -> Response {
    let mut origins = req.headers().get_all(header::ORIGIN).iter();
    let untrusted = origins.next().is_some_and(|origin| {
        !allowed_origins(app.allow_dev_origin)
            .iter()
            .any(|allowed| origin == *allowed)
    }) || origins.next().is_some();
    let mut types = req.headers().get_all(header::CONTENT_TYPE).iter();
    let wrong_type = req.method() == Method::POST
        && (types.next() != Some(&HeaderValue::from_static("application/json"))
            || types.next().is_some());
    if untrusted {
        ApiError::new(StatusCode::FORBIDDEN, "Untrusted Origin").into_response()
    } else if wrong_type
        || (req.uri().query().is_some()
            && !(req.method() == Method::GET && req.uri().path() == "/api/memory/records"))
        || (*req.method() != Method::POST
            && (req.headers().contains_key(header::TRANSFER_ENCODING)
                || req
                    .headers()
                    .get(header::CONTENT_LENGTH)
                    .is_some_and(|length| length != "0")))
    {
        invalid().into_response()
    } else {
        next.run(req).await
    }
}
async fn discover(State(app): State<App>) -> Result<Json<Discovery>, ApiError> {
    tokio::task::spawn_blocking(move || Json(app.personal.discover()))
        .await
        .map_err(|_| ApiError::internal())
}
async fn servers(State(app): State<App>) -> Json<Servers> {
    Json(app.personal.servers())
}
async fn jobs(State(app): State<App>) -> Json<Jobs> {
    Json(app.personal.jobs())
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    after: Option<String>,
    limit: Option<String>,
}

async fn memory<T: Send + 'static>(
    app: App,
    operation: impl FnOnce(&Personal) -> Result<T, MemoryError> + Send + 'static,
) -> Result<Json<T>, ApiError> {
    tokio::task::spawn_blocking(move || {
        if *app.stopping.borrow() {
            return Err(ApiError::new(StatusCode::CONFLICT, "Stopping"));
        }
        operation(&app.personal).map(Json).map_err(|error| {
            let status = match error {
                MemoryError::Disabled => StatusCode::FORBIDDEN,
                MemoryError::Invalid => StatusCode::BAD_REQUEST,
                MemoryError::Missing => StatusCode::NOT_FOUND,
                MemoryError::Busy => StatusCode::CONFLICT,
                MemoryError::Internal => return ApiError::internal(),
            };
            ApiError::new(status, error.to_string())
        })
    })
    .await
    .map_err(|_| ApiError::internal())?
}
async fn records(
    State(app): State<App>,
    query: Result<Query<Cursor>, QueryRejection>,
) -> Result<Json<Page>, ApiError> {
    let Query(cursor) = query.map_err(|_| invalid())?;
    let raw = cursor.limit.as_deref().unwrap_or("20");
    let limit = raw
        .parse::<u8>()
        .ok()
        .filter(|_| raw.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(invalid)?;
    memory(app, move |hub| hub.records(cursor.after.as_deref(), limit)).await
}
async fn create(
    State(app): State<App>,
    body: Result<axum::body::Bytes, BytesRejection>,
) -> Result<(StatusCode, Json<Record>), ApiError> {
    let bytes = body.map_err(|error| {
        if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
            ApiError::new(error.status(), "Payload too large")
        } else {
            invalid()
        }
    })?;
    let input = NewRecord::decode(&bytes).ok_or_else(invalid)?;
    Ok((
        StatusCode::CREATED,
        memory(app, move |hub| hub.create(input)).await?,
    ))
}
async fn remove(
    State(app): State<App>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<Deleted>, ApiError> {
    let Path(id) = path.map_err(|_| invalid())?;
    memory(app, move |hub| hub.delete(&id)).await
}

#[cfg(test)]
mod tests {
    use crate::{
        api::{ServeConfig, router},
        auth::AuthState,
    };
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use lockbay_runtime::{Directory, Registry, personal::Personal};
    use std::fs;
    #[tokio::test]
    async fn stopping_rejection_is_uncacheable() -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;
        let repo = temp.path().join("repo");
        let data = temp.path().join("data");
        fs::create_dir(&repo)?;
        let registry = Registry::start(
            &repo,
            Directory {
                data: &data,
                legacy: None,
            },
        )?;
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
        app.stopping.send_replace(true);
        let bearer = fs::read_to_string(data.join("daemon.token"))?;
        let request = Request::builder()
            .uri("/api/agents/discover")
            .header("host", "localhost")
            .header("x-lockbay-client", "desktop-ui")
            .header("authorization", format!("Bearer {bearer}"))
            .body(Body::empty())?;
        let service = hyper_util::service::TowerToHyperService::new(router.into_service::<Body>());
        let response = hyper::service::Service::call(&service, request).await?;
        assert_eq!(response.status(), 409);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024).await?)?;
        assert_eq!(body["code"], "CONFLICT");
        assert!(body["message"].is_string());
        Ok(())
    }
}
