use crate::api::App;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use lockbay_core::ResyncReason;
use lockbay_runtime::kernel::{
    AgentOsKernel, ResyncRequiredFrameView, WorkspaceControlPage, WorkspaceControlWsFrame,
    WorkspaceEventsQuery,
};
use std::{path::PathBuf, sync::Arc, time::Duration};

const SEND_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Ctl {
    pub(super) app: App,
    pub(super) kernel: Arc<AgentOsKernel>,
    pub(super) ws_id: String,
    pub(super) root: PathBuf,
    pub(super) lease_gen: u64,
}

pub(super) struct Cursor {
    pub(super) epoch: Option<String>,
    pub(super) seq: Option<i64>,
}

pub(super) enum Flow {
    Continue,
    Ended,
}

pub(super) enum Sent {
    Ok,
    Slow,
    Failed,
}

pub(super) async fn replay(
    socket: &mut WebSocket,
    ctl: &Ctl,
    cursor: &mut Cursor,
    watchdog: bool,
) -> Flow {
    let mut recorded = false;
    loop {
        let page = match fetch_page(ctl, cursor).await {
            Ok(page) => page,
            Err(err) => {
                tracing::error!(workspace_id = %ctl.ws_id, error = %err, "control event page read failed");
                let _ = close(socket, 1011, "event replay failed").await;
                return Flow::Ended;
            }
        };
        if !lease_active(ctl) {
            close(socket, 1000, "workspace closed").await;
            return Flow::Ended;
        }
        match page {
            WorkspaceControlPage::ResyncRequired(frame) => {
                let wire = WorkspaceControlWsFrame::ResyncRequired(frame);
                if matches!(send_frame(socket, &wire).await, Sent::Ok) {
                    let _ = close(socket, 1000, "resync required").await;
                }
                return Flow::Ended;
            }
            WorkspaceControlPage::Events { frames, has_more } => {
                if watchdog && !recorded && !frames.is_empty() {
                    ctl.kernel.record_wakeup_fallback();
                    recorded = true;
                }
                for frame in frames {
                    if !lease_active(ctl) {
                        close(socket, 1000, "workspace closed").await;
                        return Flow::Ended;
                    }
                    let Ok(seq) = frame.seq.parse::<i64>() else {
                        tracing::error!(workspace_id = %ctl.ws_id, seq = %frame.seq, "control frame seq is not decimal");
                        let _ = close(socket, 1011, "invalid event seq").await;
                        return Flow::Ended;
                    };
                    let wire = WorkspaceControlWsFrame::Event(frame);
                    match send_frame(socket, &wire).await {
                        Sent::Ok => cursor.seq = Some(seq),
                        Sent::Slow => return send_lagged(socket, ctl).await,
                        Sent::Failed => return Flow::Ended,
                    }
                }
                if !has_more {
                    return Flow::Continue;
                }
            }
        }
    }
}

async fn fetch_page(ctl: &Ctl, cursor: &Cursor) -> Result<WorkspaceControlPage, String> {
    let kernel = ctl.kernel.clone();
    let root = ctl.root.clone();
    let ws_id = ctl.ws_id.clone();
    let epoch = cursor.epoch.clone();
    let after_seq = cursor.seq;
    tokio::task::spawn_blocking(move || {
        kernel.read_workspace_events_page(
            &root,
            &ws_id,
            WorkspaceEventsQuery {
                client_epoch: epoch.as_deref(),
                after_seq,
                limit: 200,
            },
        )
    })
    .await
    .map_err(|err| format!("page task join failed: {err}"))?
    .map_err(|err| err.to_string())
}

async fn send_lagged(socket: &mut WebSocket, ctl: &Ctl) -> Flow {
    let kernel = ctl.kernel.clone();
    let root = ctl.root.clone();
    let ws_id = ctl.ws_id.clone();
    let snapshot =
        tokio::task::spawn_blocking(move || kernel.read_workspace_agent_os_snapshot(&root, &ws_id))
            .await;
    match snapshot {
        Ok(Ok(view)) => {
            let frame = WorkspaceControlWsFrame::ResyncRequired(ResyncRequiredFrameView {
                workspace_id: view.workspace_id,
                epoch: view.epoch,
                pruned_through: view.pruned_through,
                high_seq: view.watermark,
                reason: ResyncReason::Lagged,
            });
            let _ = send_frame_with(socket, &frame, Duration::from_secs(1)).await;
        }
        Ok(Err(err)) => tracing::error!(error = %err, "lagged resync snapshot failed"),
        Err(err) => tracing::error!(error = %err, "lagged resync task failed"),
    }
    let _ = close(socket, 4001, "lagged").await;
    Flow::Ended
}

async fn send_frame(socket: &mut WebSocket, frame: &WorkspaceControlWsFrame) -> Sent {
    send_frame_with(socket, frame, SEND_TIMEOUT).await
}

async fn send_frame_with(
    socket: &mut WebSocket,
    frame: &WorkspaceControlWsFrame,
    limit: Duration,
) -> Sent {
    let text = match serde_json::to_string(frame) {
        Ok(text) => text,
        Err(err) => {
            tracing::error!(error = %err, "control frame encode failed");
            return Sent::Failed;
        }
    };
    send_message_with(socket, Message::Text(text.into()), limit).await
}

pub(super) async fn send_message(socket: &mut WebSocket, message: Message) -> Sent {
    send_message_with(socket, message, SEND_TIMEOUT).await
}

async fn send_message_with(socket: &mut WebSocket, message: Message, limit: Duration) -> Sent {
    match tokio::time::timeout(limit, socket.send(message)).await {
        Ok(Ok(())) => Sent::Ok,
        Ok(Err(err)) => {
            tracing::warn!(error = %err, "control ws send failed");
            Sent::Failed
        }
        Err(_) => {
            tracing::warn!("control ws send timed out");
            Sent::Slow
        }
    }
}

pub(super) async fn close(socket: &mut WebSocket, code: u16, reason: &'static str) -> Sent {
    let frame = CloseFrame {
        code,
        reason: reason.into(),
    };
    send_message(socket, Message::Close(Some(frame))).await
}

fn lease_active(ctl: &Ctl) -> bool {
    !*ctl.app.stopping.borrow() && ctl.app.leases.current(&ctl.ws_id) == Ok(ctl.lease_gen)
}

pub(super) async fn workspace_open(ctl: &Ctl) -> bool {
    if !lease_active(ctl) {
        return false;
    }
    let lookup = ctl.ws_id.clone();
    ctl.app
        .access(move |registry| {
            Ok(registry
                .snapshot()
                .workspaces
                .iter()
                .any(|item| item.meta.workspace_id == lookup))
        })
        .await
        .unwrap_or_else(|_| {
            tracing::warn!(workspace_id = %ctl.ws_id, "control workspace lookup failed");
            false
        })
}

#[cfg(test)]
mod tests {
    use super::{Duration, Message, Sent, send_message_with};
    use axum::{Router, extract::WebSocketUpgrade, routing::get};

    #[tokio::test]
    async fn stalled_consumer_hits_send_deadline() -> Result<(), Box<dyn std::error::Error>> {
        let (result, mut rx) = tokio::sync::mpsc::channel(1);
        let app = Router::new().route(
            "/",
            get(move |ws: WebSocketUpgrade| async move {
                ws.on_upgrade(move |mut socket| async move {
                    let frame = Message::Text("x".repeat(256 * 1024).into());
                    for _ in 0..256 {
                        let sent = send_message_with(
                            &mut socket,
                            frame.clone(),
                            Duration::from_millis(50),
                        )
                        .await;
                        if !matches!(sent, Sent::Ok) {
                            assert!(result.send(sent).await.is_ok());
                            break;
                        }
                    }
                })
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let (_idle, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/")).await?;
        let sent = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await?;
        server.abort();
        assert!(matches!(sent, Some(Sent::Slow)));
        Ok(())
    }
}
