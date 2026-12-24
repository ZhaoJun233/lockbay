use crate::{
    api::{App, workspace_id},
    events::Event,
    security::ApiError,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use lockbay_core::SafeId;
use lockbay_runtime::{
    WorkspaceAccess,
    files::{Edit, Files},
    kernel::{AgentOsKernel, WorktreeOwner},
    worktrees::Worktree,
};
use serde::Deserialize;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/api/workspaces/{ws_id}/files", get(list))
        .route("/api/workspaces/{ws_id}/file", get(read).put(write))
        .route("/api/workspaces/{ws_id}/worktrees/{id}/diff", get(diff))
        .route("/api/workspaces/{ws_id}/worktrees/{id}/merge", post(merge))
        .route("/api/workspaces/{ws_id}/worktrees/{id}", delete(remove))
        .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
}

impl App {
    pub(super) async fn on_worktrees<T, P, F>(&self, ws: SafeId, prepare: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&std::path::Path, &lockbay_runtime::manual::Terminals) -> Result<P, ApiError>
            + Send
            + 'static,
        P: FnOnce(&mut WorkspaceAccess<'_>) -> Result<T, ApiError>,
    {
        let id = ws.clone();
        let hub = self.access(move |r| Ok(r.scope(id)?.terminals())).await?;
        let guard = tokio::time::timeout(std::time::Duration::from_secs(5), hub.lock_worktrees())
            .await
            .map_err(|_| ApiError::new(StatusCode::CONFLICT, "Workspace worktrees busy"))?;
        let app = self.clone();
        // One blocking job owns the guard through publication even on HTTP cancellation.
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let registry = || app.registry.lock().map_err(|_| ApiError::internal());
            let root = {
                let mut r = registry()?;
                if hub.is_closed() || *app.stopping.borrow() {
                    return Err(ApiError::new(
                        StatusCode::CONFLICT,
                        "Workspace session closed",
                    ));
                }
                r.scope(ws.clone())?.root().to_owned()
            };
            app.ensure_workspace_ready(ws.as_str(), &root)?;
            let publish = prepare(&root, &hub)?;
            // Close is excluded by the guard. Revalidate the root lease and
            // finish accepted mutations even during graceful shutdown.
            let mut r = registry()?;
            let mut scope = r.scope(ws)?;
            hub.with_board(|| publish(&mut scope))
        })
        .await
        .map_err(|_| ApiError::internal())?
    }
}
fn invalid(msg: impl Into<String>) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, msg)
}
fn id(raw: &str, field: &str) -> Result<SafeId, ApiError> {
    raw.parse()
        .map_err(|e: lockbay_core::InvalidId| invalid(format!("{field}: {e}")))
}

async fn scope<T: serde::Serialize + Send + 'static>(
    app: App,
    ws: String,
    f: impl FnOnce(&std::path::Path) -> Result<T, ApiError> + Send + 'static,
) -> Result<Json<T>, ApiError> {
    let ws = workspace_id(ws)?;
    app.on_worktrees(ws, move |root, _| {
        let value = f(root)?;
        Ok(move |_: &mut WorkspaceAccess<'_>| Ok(Json(value)))
    })
    .await
}

#[derive(Deserialize)]
struct FileQuery {
    path: Option<String>,
    worktree_id: Option<String>,
}

impl FileQuery {
    fn files(&self, root: &std::path::Path) -> Result<Files, ApiError> {
        let wt = self
            .worktree_id
            .as_deref()
            .map(|v| id(v, "query.worktree_id"))
            .transpose()?;
        Ok(Files::open(root, wt.as_ref())?)
    }
}

async fn list(
    State(app): State<App>,
    Path(ws): Path<String>,
    Query(q): Query<FileQuery>,
) -> Result<Response, ApiError> {
    Ok(scope(app, ws, move |root| {
        let path = q
            .path
            .as_deref()
            .unwrap_or("")
            .parse()
            .map_err(lockbay_runtime::ArtifactError::from)?;
        Ok(q.files(root)?.list(&path)?)
    })
    .await?
    .into_response())
}
async fn read(
    State(app): State<App>,
    Path(ws): Path<String>,
    Query(q): Query<FileQuery>,
) -> Result<Response, ApiError> {
    Ok(scope(app, ws, move |root| {
        let path = q
            .path
            .as_deref()
            .ok_or_else(|| invalid("query.path: Field required"))?
            .parse()
            .map_err(lockbay_runtime::ArtifactError::from)?;
        Ok(q.files(root)?.read(&path)?)
    })
    .await?
    .into_response())
}

fn check_legacy_write(
    kernel: &AgentOsKernel,
    root: &std::path::Path,
    ws: &str,
    id: &SafeId,
) -> Result<(), ApiError> {
    match kernel.classify_worktree_owner_at(root, ws, id.as_str())? {
        WorktreeOwner::KernelManaged | WorktreeOwner::Unresolved => Err(ApiError::new(
            StatusCode::CONFLICT,
            "Legacy writes are disabled for kernel-managed or unresolved worktrees",
        )),
        WorktreeOwner::TaskManaged | WorktreeOwner::Unknown => Ok(()),
    }
}
async fn write(
    State(app): State<App>,
    Path(ws): Path<String>,
    body: Result<Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Json(body) = body.map_err(|_| invalid("body: Invalid request payload"))?;
    let b = crate::edit_request::decode(body)?;
    let kernel = app.kernel.clone();
    scope(app, ws.clone(), move |root| {
        if let Some(id) = &b.worktree {
            check_legacy_write(&kernel, root, &ws, id)?;
        }
        let path = b
            .path
            .parse()
            .map_err(lockbay_runtime::ArtifactError::from)?;
        Ok(Files::open(root, b.worktree.as_ref())?.write(
            &path,
            &Edit {
                content: b.content,
                expected_etag: b.etag,
                force_overwrite: b.force,
            },
        )?)
    })
    .await
}

async fn diff(
    State(app): State<App>,
    Path((ws, raw)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    let wt = id(&raw, "path.worktree_id")?;
    scope(
        app,
        ws,
        move |root| Ok(Worktree::locate(root, &wt)?.diff()?),
    )
    .await
}
async fn merge(
    State(app): State<App>,
    Path((ws, raw)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let wt = id(&raw, "path.worktree_id")?;
    let events = app.events.clone();
    let owner = ws.clone();
    let kernel = app.kernel.clone();
    app.on_worktrees(workspace_id(ws)?, move |root, hub| {
        check_legacy_write(&kernel, root, &owner, &wt)?;
        let result = Worktree::locate(root, &wt)?.inactive(hub)?.merge()?;
        Ok(move |s: &mut WorkspaceAccess<'_>| {
            if result.merged {
                let _ = events.send(Event::WorkspaceChanged {
                    workspace_id: owner,
                    payload: s.publish_merge(&result),
                });
            }
            Ok(Json(result).into_response())
        })
    })
    .await
}
async fn remove(
    State(app): State<App>,
    Path((ws, raw)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let wt = id(&raw, "path.worktree_id")?;
    let notify = crate::manual::notifier(&app, &ws);
    let events = app.events.clone();
    let owner = ws.clone();
    let kernel = app.kernel.clone();
    app.on_worktrees(workspace_id(ws)?, move |root, hub| {
        check_legacy_write(&kernel, root, &owner, &wt)?;
        let removal = Worktree::locate(root, &wt)?.prepare_inactive_removal(hub, &notify)?;
        Ok(move |s: &mut WorkspaceAccess<'_>| {
            let (result, updates) = removal.publish().inspect_err(|_| {
                s.terminals().forget_worktree(&wt, &notify);
            })?;
            for payload in updates {
                let _ = events.send(Event::TaskUpdated {
                    workspace_id: owner.clone(),
                    payload,
                });
            }
            s.terminals().forget_worktree(&wt, &notify);
            Ok(Json(result).into_response())
        })
    })
    .await
}
