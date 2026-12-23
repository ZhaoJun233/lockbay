use crate::{
    api::{App, workspace_id},
    events::{Owner, verify_ws},
    security::ApiError,
};
use axum::{
    extract::{Path, Query, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde::Deserialize;

mod session;

#[derive(Deserialize)]
pub(super) struct ControlQuery {
    ticket: Option<String>,
    parent_pid: Option<String>,
    epoch: Option<String>,
    after_seq: Option<String>,
}

/// 控制面游标 WS 握手：复用 Origin/单次票据校验并解析已打开工作区及当前租约代次。
pub(super) async fn upgrade(
    State(app): State<App>,
    Path(raw_ws): Path<String>,
    headers: HeaderMap,
    Query(q): Query<ControlQuery>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let owner = Owner {
        parent_pid: q.parent_pid.clone(),
        ticket: q.ticket.clone(),
    };
    verify_ws(&headers, &owner, &app)?;
    let ws_id = workspace_id(raw_ws)?;
    let after_seq = parse_after_seq(q.after_seq.as_deref())?;
    let ws_text = ws_id.to_string();
    let lookup = ws_text.clone();
    let leases = app.leases.clone();
    let (root, lease_gen) = app
        .access(move |registry| {
            let scope = registry.scope(ws_id)?;
            let root = scope.root().to_path_buf();
            let lease_gen = leases
                .current(&lookup)
                .map_err(|msg| ApiError::new(StatusCode::CONFLICT, msg))?;
            Ok((root, lease_gen))
        })
        .await?;
    let kernel = app.kernel.clone();
    let epoch = q.epoch;
    Ok(ws.on_upgrade(move |socket| {
        // 严守先订阅后读库：升级后第一件事订阅唤醒通道，避免重现读库与订阅之间的漏唤醒。
        let wakeup = kernel.subscribe_workspace_wakeups();
        session::run(session::Launch {
            socket,
            app,
            kernel,
            workspace_id: ws_text,
            repo_root: root,
            lease_gen,
            epoch,
            after_seq,
            wakeup,
        })
    }))
}

fn parse_after_seq(raw: Option<&str>) -> Result<Option<i64>, ApiError> {
    let Some(text) = raw.map(str::trim) else {
        return Ok(None);
    };
    if text.is_empty() {
        return Ok(None);
    }
    if !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "query.after_seq must be a non-negative decimal integer",
        ));
    }
    text.parse::<i64>()
        .map(Some)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "query.after_seq is out of range"))
}
