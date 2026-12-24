use crate::{
    auth::{AuthState, WsTicket},
    events::Event,
    security::{self, ApiError},
};
use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
    routing::{delete, get, post},
};
use lockbay_core::SafeId;
use lockbay_runtime::{Agents, Change, Health, Registry, Snapshot, preview::PreviewPool};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

pub(super) struct ServeConfig {
    pub(super) data_dir: std::path::PathBuf,
    pub(super) personal: lockbay_runtime::personal::Personal,
    pub(super) parent_pid: Option<u32>,
    pub(super) api_port: u16,
    pub(super) auth: AuthState,
    pub(super) allow_dev_origin: bool,
}

#[derive(Clone)]
pub(super) struct App {
    pub(super) personal: Arc<lockbay_runtime::personal::Personal>,
    opening: Arc<tokio::sync::Mutex<()>>,
    pub(super) registry: Arc<Mutex<Registry>>,
    pub(super) kernel: Arc<lockbay_runtime::kernel::AgentOsKernel>,
    pub(super) events: broadcast::Sender<Event>,
    pub(super) parent_pid: Option<u32>,
    pub(super) api_port: u16,
    pub(super) auth: AuthState,
    pub(super) allow_dev_origin: bool,
    pub(super) preview: Arc<PreviewPool>,
    pub(super) stopping: tokio::sync::watch::Sender<bool>,
    pub(super) leases: Arc<crate::workspace_leases::WorkspaceLeases>,
}

impl App {
    pub(super) async fn on_board<T: Send + 'static>(
        &self,
        ws: SafeId,
        f: impl FnOnce(&mut lockbay_runtime::WorkspaceAccess<'_>) -> Result<T, ApiError>
        + Send
        + 'static,
    ) -> Result<T, ApiError> {
        self.access(move |r| {
            let mut scope = r.scope(ws)?;
            scope.terminals().with_board(|| f(&mut scope))
        })
        .await
    }
    pub(super) async fn shutdown(&self) {
        self.stopping.send_replace(true);
        // 停机封锁同步置位，确保挂起审批的批准后复核立即感知守护进程已停机。
        self.kernel.begin_instance_shutdown();
        let reg = self.registry.clone();
        let prv = self.preview.clone();
        let krn = self.kernel.clone();
        if let Ok(gone) = tokio::task::spawn_blocking(move || {
            krn.shutdown();
            // A queued worktree operation may need the registry before a worker can exit.
            let terminals = reg
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .begin_shutdown();
            for hub in terminals {
                hub.close();
            }
            prv.retire(None)
        })
        .await
        {
            gone.drain().await;
        }
    }
    pub(super) async fn access<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Registry) -> Result<T, ApiError> + Send + 'static,
    ) -> Result<T, ApiError> {
        let (registry, stopping) = (self.registry.clone(), self.stopping.clone());
        tokio::task::spawn_blocking(move || {
            let mut registry = registry.lock().map_err(|_| ApiError::internal())?;
            if *stopping.borrow() {
                return Err(ApiError::closing());
            }
            f(&mut registry)
        })
        .await
        .map_err(|_| ApiError::internal())?
    }
}

pub(super) fn router(registry: Registry, cfg: ServeConfig) -> (Router, App) {
    let origins = security::allowed_origins(cfg.allow_dev_origin);
    let events = broadcast::channel(1024).0;
    let kernel = crate::goals::make_kernel(cfg.data_dir, cfg.api_port);
    let state = App {
        personal: Arc::new(cfg.personal),
        opening: Arc::default(),
        registry: Arc::new(Mutex::new(registry)),
        kernel,
        events,
        parent_pid: cfg.parent_pid,
        api_port: cfg.api_port,
        auth: cfg.auth,
        allow_dev_origin: cfg.allow_dev_origin,
        preview: Arc::new(PreviewPool::new(cfg.api_port, origins)),
        stopping: tokio::sync::watch::channel(false).0,
        leases: Arc::new(crate::workspace_leases::WorkspaceLeases::default()),
    };
    let guard = middleware::from_fn_with_state(state.clone(), require_desktop);
    let protected = Router::new()
        .route("/api/auth/ws-ticket", post(ws_ticket))
        .route("/api/workspaces", get(snapshot).post(open))
        .route("/api/workspaces/{ws_id}/focus", post(focus))
        .route("/api/workspaces/{ws_id}", delete(close))
        .route("/api/workspaces/{ws_id}/agents", get(agents))
        .merge(crate::artifacts::routes())
        .merge(crate::tasks::routes())
        .merge(crate::discovery::routes())
        .merge(crate::manual::routes())
        .merge(crate::scheduler::routes())
        .merge(crate::preview::routes())
        .merge(crate::goals::desktop_routes())
        .merge(crate::personal::routes(state.clone()))
        .merge(crate::secondary::routes(state.clone()))
        .route_layer(guard);
    let router = protected
        .merge(crate::metering::gateway(state.clone()))
        .merge(crate::kernel_rpc::public_routes())
        .route("/api/policy/check", post(crate::hook::check))
        .route("/api/health", get(health))
        .route("/ws/events", get(crate::events::upgrade))
        .route("/ws/events/{ws_id}", get(crate::control_ws::upgrade))
        .route(
            "/ws/terminal/{ws_id}/{agent_id}",
            get(crate::terminal::upgrade),
        )
        .fallback(security::not_found)
        .method_not_allowed_fallback(security::method_not_allowed)
        .layer(security::cors(cfg.allow_dev_origin))
        .layer(middleware::from_fn(security::local_host))
        .layer(middleware::from_fn(crate::personal::cache_policy))
        .with_state(state.clone());
    (router, state)
}

async fn require_desktop(
    State(app): State<App>,
    req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    security::desktop(req.headers(), app.parent_pid, &app.auth)?;
    if *app.stopping.borrow() {
        return Err(ApiError::closing());
    }
    Ok(next.run(req).await)
}

async fn ws_ticket(State(app): State<App>) -> Json<WsTicket> {
    Json(app.auth.issue_ws_ticket())
}

async fn health(State(app): State<App>) -> Result<Json<Health>, ApiError> {
    let pid = app.parent_pid;
    let inspect = app.access(|r| Ok(r.inspection())).await?;
    let observed = tokio::task::spawn_blocking(inspect)
        .await
        .map_err(|_| ApiError::internal())?;
    app.access(move |r| Ok(Json(r.health(pid, observed)))).await
}

async fn snapshot(State(app): State<App>) -> Result<Json<Snapshot>, ApiError> {
    app.access(|r| Ok(Json(r.snapshot()))).await
}

async fn agents(State(app): State<App>, Path(raw): Path<String>) -> Result<Json<Agents>, ApiError> {
    let id = workspace_id(raw)?;
    app.access(move |r| Ok(Json(r.scope(id)?.agents()))).await
}

async fn open(
    State(app): State<App>,
    body: Result<Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Result<Response, ApiError> {
    let bad = |msg| ApiError::new(StatusCode::BAD_REQUEST, msg);
    let Json(body) = body.map_err(|_| bad("body: Invalid request payload"))?;
    let fields = body.as_object().ok_or_else(|| {
        bad("body: Input should be a valid dictionary or object to extract fields from")
    })?;
    let root = crate::task_request::non_blank_str(fields, "repo_root", 4096)?;
    let _open = app.opening.clone().lock_owned().await;
    let target_path = root.clone();
    let prepare = app.access(move |r| Ok(r.prepare_open(root.into()))).await?;
    let change = tokio::task::spawn_blocking(prepare)
        .await
        .map_err(|_| ApiError::internal())??;
    // 新挂载工作区先锁外对账，失败时绝不写入 registry 或广播打开事件。
    if let Change::Prepared(_) = &change {
        let target = tokio::task::spawn_blocking(move || {
            crate::workspace_leases::resolve_open_target(std::path::Path::new(&target_path))
        })
        .await
        .map_err(|_| ApiError::internal())??;
        let reconcile_app = app.clone();
        tokio::task::spawn_blocking(move || {
            reconcile_app.reconcile_target(&target.id, &target.root)
        })
        .await
        .map_err(|_| ApiError::internal())??;
    }
    app.change(change).await
}

pub(super) fn workspace_id(raw: String) -> Result<SafeId, ApiError> {
    raw.parse().map_err(|err: lockbay_core::InvalidId| {
        ApiError::new(StatusCode::BAD_REQUEST, format!("path.ws_id: {err}"))
    })
}

async fn focus(State(app): State<App>, Path(raw): Path<String>) -> Result<Response, ApiError> {
    app.change(Change::Focus(workspace_id(raw)?)).await
}
async fn close(State(app): State<App>, Path(raw): Path<String>) -> Result<Response, ApiError> {
    app.change(Change::Close(workspace_id(raw)?)).await
}
