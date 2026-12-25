use crate::{
    api::App,
    security::{self, ApiError},
};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
};
use lockbay_core::SafeId;
use lockbay_runtime::{
    kernel::{ShutdownActiveResponse, ShutdownTarget, ownership_proof},
    personal::write_restricted_file,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{
    io,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::watch;

mod managed;
use managed::{managed_shutdown, ownership_challenge};

pub(super) const OWNERSHIP_RECORD: &str = "daemon.ownership";
/// 受管 daemon 的本机私有归属：`<data_dir>/daemon.ownership` 单行保存挑战与停机私钥；
/// `shutdown_secret` 永不进入任何 HTTP 响应。
#[derive(Clone)]
pub(super) struct Ownership {
    pid: u32,
    ephemeral_parent_pid: Option<u32>,
    instance_id: String,
    challenge: String,
    shutdown_secret: String,
    record_path: PathBuf,
}

impl Ownership {
    pub(super) fn init(data_dir: &Path, ephemeral_parent_pid: Option<u32>) -> io::Result<Self> {
        let pid = std::process::id();
        let instance_id = uuid::Uuid::new_v4().simple().to_string();
        let random64 = || {
            format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            )
        };
        let (challenge, shutdown_secret) = (random64(), random64());
        let parent = ephemeral_parent_pid
            .map(|p| p.to_string())
            .unwrap_or_else(|| "none".into());
        let record = format!(
            "lockbay-ownership-v2 {instance_id} {challenge} {shutdown_secret} {pid} {parent}"
        );
        write_restricted_file(data_dir, OWNERSHIP_RECORD, &record)?;
        Ok(Self {
            pid,
            ephemeral_parent_pid,
            instance_id,
            challenge,
            shutdown_secret,
            record_path: data_dir.join(OWNERSHIP_RECORD),
        })
    }

    pub(super) fn cleanup(&self) {
        let _ = std::fs::remove_file(&self.record_path);
    }

    fn parent_text(&self) -> String {
        self.ephemeral_parent_pid
            .map(|p| p.to_string())
            .unwrap_or_else(|| "none".into())
    }

    fn challenge_line(&self) -> String {
        format!(
            "lockbay-challenge-v2 {} {} {} {}",
            self.instance_id,
            self.challenge,
            self.pid,
            self.parent_text()
        )
    }

    fn proof(&self, nonce: &str) -> String {
        ownership_proof(&self.challenge, nonce)
    }
}

#[derive(Debug, Serialize, JsonSchema)]
pub(super) struct OwnershipChallengeResponse {
    pub pid: u32,
    pub ephemeral_parent_pid: Option<u32>,
    pub instance_id: String,
    pub challenge: String,
    pub nonce: String,
    pub proof: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ManagedShutdownRequest {
    pub parent_pid: u32,
    pub instance_id: String,
    pub shutdown_secret: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub(super) struct ManagedShutdownResponse {
    pub accepted: bool,
    pub pid: u32,
    pub instance_id: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct ChallengeQuery {
    pub nonce: Option<String>,
}
struct ShutdownState {
    app: App,
    ownership: Ownership,
    shutdown: watch::Sender<bool>,
}

/// 注册跨工作区停机端点与私有归属握手端点（合并到主路由；独立携带 CORS、Host 校验与 no-store）。
pub(super) fn routes(app: App, ownership: Ownership, shutdown: watch::Sender<bool>) -> Router {
    let dev_origin = app.allow_dev_origin;
    let state = Arc::new(ShutdownState {
        app,
        ownership,
        shutdown,
    });
    let active = Router::new()
        .route("/api/agent-os/shutdown-active", post(shutdown_active))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_shutdown_auth,
        ));
    let internal = Router::new()
        .route(
            "/api/internal/ownership-challenge",
            get(ownership_challenge),
        )
        .route("/api/internal/managed-shutdown", post(managed_shutdown));
    active
        .merge(internal)
        .layer(middleware::from_fn(security::local_host))
        .layer(security::cors(dev_origin))
        .layer(middleware::from_fn(no_store))
        .with_state(state)
}

async fn no_store(req: Request, next: Next) -> Response {
    let mut response = next.run(req).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn require_shutdown_auth(
    State(state): State<Arc<ShutdownState>>,
    req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    security::desktop(req.headers(), state.app.parent_pid, &state.app.auth)?;
    check_managed_parent(req.headers(), state.app.parent_pid)?;
    if *state.app.stopping.borrow() {
        return Err(ApiError::closing());
    }
    Ok(next.run(req).await)
}

/// 受管模式下强制要求 `X-Lockbay-Parent-Pid` 存在且精确匹配；外部模式沿用显式授权语义。
fn check_managed_parent(headers: &HeaderMap, actual: Option<u32>) -> Result<(), ApiError> {
    let Some(expected) = actual else {
        return Ok(());
    };
    let raw = headers
        .get("x-lockbay-parent-pid")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Some(raw) = raw else {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Missing X-Lockbay-Parent-Pid header",
        ));
    };
    match raw.parse::<u64>().ok().filter(|n| *n > 0) {
        Some(n) if n == u64::from(expected) => Ok(()),
        Some(_) => Err(ApiError::new(
            StatusCode::CONFLICT,
            "Backend instance belongs to a different desktop window",
        )),
        None => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid X-Lockbay-Parent-Pid header",
        )),
    }
}

async fn shutdown_active(
    State(state): State<Arc<ShutdownState>>,
) -> Result<Json<ShutdownActiveResponse>, ApiError> {
    let kernel = state.app.kernel.clone();
    kernel.begin_shutdown();
    let targets = state
        .app
        .access(|registry| {
            let mounted: Vec<(String, PathBuf)> = registry
                .snapshot()
                .workspaces
                .into_iter()
                .map(|w| (w.meta.workspace_id, PathBuf::from(w.meta.repo_root)))
                .collect();
            let mut out = Vec::with_capacity(mounted.len());
            for (ws_id, root) in mounted {
                if let Ok(safe) = ws_id.parse::<SafeId>() {
                    let terminals = registry.scope(safe)?.terminals();
                    out.push(ShutdownTarget {
                        workspace_id: ws_id,
                        repo_root: root,
                        terminals,
                    });
                }
            }
            Ok(out)
        })
        .await?;
    let result = tokio::task::spawn_blocking(move || kernel.shutdown_active(targets))
        .await
        .map_err(|_| ApiError::internal())?;
    Ok(Json(result))
}
