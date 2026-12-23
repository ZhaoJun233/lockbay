use crate::{
    api::App,
    security::{self, ApiError},
};
use axum::{
    extract::{
        Query, State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use lockbay_runtime::Snapshot;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::sync::broadcast;

#[derive(Deserialize)]
pub(super) struct Owner {
    pub(super) parent_pid: Option<String>,
    pub(super) ticket: Option<String>,
}

/// 统一校验 WebSocket 握手：先校验受信任 Origin 与 parent_pid，再校验并单次消费短时票据。
pub(super) fn verify_ws(headers: &HeaderMap, owner: &Owner, app: &App) -> Result<(), ApiError> {
    let origin_ok = headers
        .get(header::ORIGIN)
        .and_then(|h| h.to_str().ok())
        .is_some_and(|s| security::allowed_origins(app.allow_dev_origin).contains(&s));
    let pid_ok = security::pid_matches(owner.parent_pid.as_deref(), app.parent_pid) == Ok(true);
    if !origin_ok || !pid_ok || *app.stopping.borrow() {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "WebSocket policy violation",
        ));
    }
    if !app.auth.consume_ws_ticket(owner.ticket.as_deref()) {
        return Err(ApiError::new(
            StatusCode::UNAUTHORIZED,
            "Missing or invalid WebSocket ticket",
        ));
    }
    Ok(())
}

pub(super) async fn upgrade(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<Owner>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    verify_ws(&headers, &q, &app)?;
    let rx = app.events.subscribe();
    let done = app.stopping.subscribe();
    Ok(ws.on_upgrade(move |socket| stream(socket, rx, done)))
}

/// 旧 `/ws/events` 仅保留旧轨/目录事件；Agent OS 控制面事件改走 `/ws/events/{ws_id}`。
#[derive(Clone, Serialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Event {
    ApprovalRequired {
        workspace_id: String,
        payload: lockbay_runtime::manual::Approval,
    },
    ApprovalResolved {
        workspace_id: String,
        payload: lockbay_runtime::manual::Approval,
    },
    TaskUpdated {
        workspace_id: String,
        #[schemars(with = "lockbay_runtime::tasks::TaskSpec")]
        payload: serde_json::Value,
    },
    TaskDeleted {
        workspace_id: String,
        payload: TaskDeletedPayload,
    },
    WorkspaceChanged {
        workspace_id: String,
        payload: lockbay_runtime::WorkspaceInfo,
    },
    WorkspacesChanged {
        payload: Snapshot,
    },
    AgentStatus {
        workspace_id: String,
        payload: lockbay_runtime::AgentSlot,
    },
}

#[derive(Clone, Serialize, JsonSchema)]
pub(super) struct TaskDeletedPayload {
    pub(super) task_id: String,
}

async fn stream(
    mut socket: WebSocket,
    mut events: broadcast::Receiver<Event>,
    mut done: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = async { let _ = done.wait_for(|v| *v).await; } => break,
            update = events.recv() => {
                let payload = match update {
                    Ok(payload) => payload,
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // 旧轨不再静默丢帧：显式 4001 断线触发前端 refreshAll 全量刷新。
                        let close = CloseFrame { code: 4001, reason: "lagged".into() };
                        if let Ok(Err(err)) = tokio::time::timeout(
                            Duration::from_secs(5),
                            socket.send(Message::Close(Some(close))),
                        ).await {
                            tracing::warn!(%err, "legacy ws close after lag failed");
                        }
                        break;
                    }
                    Err(_) => break,
                };
                let Ok(text) = serde_json::to_string(&payload) else { break };
                if !matches!(tokio::time::timeout(Duration::from_secs(5), socket.send(Message::Text(text.into()))).await, Ok(Ok(()))) { break; }
            }
            message = socket.recv() => match message {
                Some(Ok(Message::Binary(_))) => { let _ = socket.send(Message::Close(Some(CloseFrame { code: 1003, reason: "Text frames only".into() }))).await; break; }
                None | Some(Err(_) | Ok(Message::Close(_))) => break,
                _ => (),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use lockbay_core::{ResyncReason, WorkspaceEventKind};

    #[test]
    fn control_event_enum_strings_match_frontend_contract() {
        let kinds: Vec<&str> = [
            WorkspaceEventKind::GoalUpdated,
            WorkspaceEventKind::ProcessUpdated,
            WorkspaceEventKind::ProcessReaped,
            WorkspaceEventKind::ProcessAskRequired,
            WorkspaceEventKind::ReviewCompleted,
        ]
        .into_iter()
        .map(WorkspaceEventKind::as_str)
        .collect();
        assert_eq!(
            kinds,
            [
                "goal_updated",
                "process_updated",
                "process_reaped",
                "process_ask_required",
                "review_completed"
            ]
        );
        let reasons: Vec<&str> = [
            ResyncReason::MissingCursor,
            ResyncReason::EpochMismatch,
            ResyncReason::Pruned,
            ResyncReason::AheadOfHead,
            ResyncReason::GapDetected,
            ResyncReason::Lagged,
        ]
        .into_iter()
        .map(ResyncReason::as_str)
        .collect();
        assert_eq!(
            reasons,
            [
                "missing_cursor",
                "epoch_mismatch",
                "pruned",
                "ahead_of_head",
                "gap_detected",
                "lagged"
            ]
        );
    }

    #[tokio::test]
    async fn legacy_ws_events_lagged_closes_with_4001() -> Result<(), Box<dyn std::error::Error>> {
        use axum::{Router, extract::WebSocketUpgrade, routing::get};
        use futures_util::StreamExt;
        use tokio_tungstenite::{connect_async, tungstenite::Message};
        let app = Router::new().route(
            "/ws/events",
            get(|ws: WebSocketUpgrade| async {
                ws.on_upgrade(|socket| async move {
                    let (tx, rx) = tokio::sync::broadcast::channel(1);
                    let (_stop, done) = tokio::sync::watch::channel(false);
                    // Overflow before polling, independent of the OS socket buffer size.
                    for id in ["a", "b"] {
                        let event = super::Event::TaskDeleted {
                            workspace_id: "ws".into(),
                            payload: super::TaskDeletedPayload { task_id: id.into() },
                        };
                        assert!(tx.send(event).is_ok());
                    }
                    super::stream(socket, rx, done).await;
                })
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let (mut ws, _) = connect_async(format!("ws://{addr}/ws/events")).await?;
        let first = tokio::time::timeout(super::Duration::from_secs(5), ws.next()).await?;
        server.abort();
        let Message::Close(Some(frame)) = first.ok_or("expected close frame")?? else {
            return Err("expected lagged close".into());
        };
        assert_eq!(u16::from(frame.code), 4001);
        Ok(())
    }
}
