use crate::{
    api::{App, workspace_id},
    events::Event,
    security::ApiError,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use lockbay_core::SafeId;
use lockbay_runtime::{
    AgentSlot,
    manual::{Approval, Decision, Killed, Notice, Notify, Start, StartContext},
};
use std::sync::Arc;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/api/workspaces/{ws_id}/agents/{id}/start", post(start))
        .route("/api/workspaces/{ws_id}/agents/{id}/kill", post(kill))
        .route("/api/workspaces/{ws_id}/agents/{id}/review", get(review))
        .route("/api/workspaces/{ws_id}/approvals", get(pending))
        .route("/api/workspaces/{ws_id}/approvals/{id}", post(decide))
}
pub(super) fn id(raw: &str, field: &str) -> Result<SafeId, ApiError> {
    raw.parse().map_err(|e: lockbay_core::InvalidId| {
        ApiError::new(StatusCode::BAD_REQUEST, format!("{field}: {e}"))
    })
}
pub(super) fn notifier(app: &App, ws: &str) -> Notify {
    let bus = app.events.clone();
    let ws = ws.to_owned();
    Arc::new(move |notice| {
        let workspace_id = ws.clone();
        let event = match notice {
            Notice::Task(task) => Event::TaskUpdated {
                workspace_id,
                payload: serde_json::json!(task),
            },
            Notice::Slot(payload) => Event::AgentStatus {
                workspace_id,
                payload,
            },
            Notice::Required(payload) => Event::ApprovalRequired {
                workspace_id,
                payload,
            },
            Notice::Resolved(payload) => Event::ApprovalResolved {
                workspace_id,
                payload,
            },
        };
        let _ = bus.send(event);
    })
}
async fn start(
    State(app): State<App>,
    Path((ws, aid)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<AgentSlot>, ApiError> {
    let agent = id(&aid, "path.agent_id")?;
    let owner = workspace_id(ws.clone())?;
    let notify = notifier(&app, &ws);
    let api_port = app.api_port;
    let req = if body.is_empty() {
        Start::default()
    } else {
        serde_json::from_slice::<Option<Start>>(&body)
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "body: Invalid request payload"))?
            .unwrap_or_default()
    };
    app.on_worktrees(owner, move |root, hub| {
        let ctx = StartContext {
            root: root.to_owned(),
            workspace_id: ws,
            api_port,
            notify,
        };
        let slot = hub.start(&agent, req, ctx)?;
        Ok(move |_: &mut lockbay_runtime::WorkspaceAccess<'_>| Ok(Json(slot)))
    })
    .await
}
async fn kill(
    State(app): State<App>,
    Path((ws, aid)): Path<(String, String)>,
) -> Result<Json<Killed>, ApiError> {
    let agent = id(&aid, "path.agent_id")?;
    let notify = notifier(&app, &ws);
    let ws = workspace_id(ws)?;
    // 先在全局锁内校验工作区并克隆 Terminals，释放锁后再阻塞等待进程树退出。
    let terminals = app.access(move |r| Ok(r.scope(ws)?.terminals())).await?;
    let killed = tokio::task::spawn_blocking(move || terminals.kill(&agent, notify))
        .await
        .map_err(|_| ApiError::internal())??;
    Ok(Json(killed))
}
async fn review(
    State(app): State<App>,
    Path((ws, aid)): Path<(String, String)>,
) -> Result<impl axum::response::IntoResponse, ApiError> {
    let agent = id(&aid, "path.agent_id")?;
    let ws = workspace_id(ws)?;
    let terminals = app
        .access(move |registry| Ok(registry.scope(ws)?.terminals()))
        .await?;
    let snapshot = terminals
        .manual_review(&agent)
        .map(|(text, truncated)| serde_json::json!({"text": text, "truncated": truncated}));
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(snapshot),
    ))
}
async fn pending(
    State(app): State<App>,
    Path(ws): Path<String>,
) -> Result<Json<Vec<Approval>>, ApiError> {
    let ws = workspace_id(ws)?;
    let ws_str = ws.to_string();
    let terminals = app.access(move |r| Ok(r.scope(ws)?.terminals())).await?;
    let mut list = terminals.pending();
    list.extend(
        app.kernel
            .pending_policy_approvals(&ws_str)
            .into_iter()
            .map(crate::policy_approvals::to_approval),
    );
    Ok(Json(list))
}
async fn decide(
    State(app): State<App>,
    Path((ws, raw)): Path<(String, String)>,
    body: Result<Json<Decision>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Approval>, ApiError> {
    let req = id(&raw, "path.request_id")?;
    let ws = workspace_id(ws)?;
    let ws_str = ws.to_string();
    let Json(d) =
        body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "body: Invalid request payload"))?;
    let kernel = app.kernel.clone();
    app.access(move |r| {
        let scope = r.scope(ws)?;
        match kernel.decide_policy_approval(&ws_str, req.as_str(), d.approved) {
            Ok(approval) => Ok(Json(crate::policy_approvals::to_approval(approval))),
            Err(lockbay_runtime::kernel::PolicyError::NotFound(_)) => {
                Ok(Json(scope.terminals().decide(&req, d)?))
            }
            Err(err) => Err(crate::policy_approvals::map_error(err)),
        }
    })
    .await
}
