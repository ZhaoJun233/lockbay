use self::io::{Ctl, Cursor, Flow, Sent, close, replay, send_message, workspace_open};
use crate::api::App;
use axum::extract::ws::{Message, WebSocket};
use lockbay_runtime::kernel::{AgentOsKernel, WorkspaceEventWakeup};
use std::{env, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::broadcast;

mod io;

const DEFAULT_WATCHDOG_MS: u64 = 2_000;

pub(super) struct Launch {
    pub(super) socket: WebSocket,
    pub(super) app: App,
    pub(super) kernel: Arc<AgentOsKernel>,
    pub(super) workspace_id: String,
    pub(super) repo_root: PathBuf,
    pub(super) lease_gen: u64,
    pub(super) epoch: Option<String>,
    pub(super) after_seq: Option<i64>,
    pub(super) wakeup: broadcast::Receiver<WorkspaceEventWakeup>,
}

pub(super) async fn run(launch: Launch) {
    let Launch {
        socket,
        app,
        kernel,
        workspace_id,
        repo_root,
        lease_gen,
        epoch,
        after_seq,
        wakeup,
    } = launch;
    let ctl = Ctl {
        app,
        kernel,
        ws_id: workspace_id,
        root: repo_root,
        lease_gen,
    };
    let mut stopping = ctl.app.stopping.subscribe();
    let mut socket = socket;
    let mut wakeup = wakeup;
    let mut cursor = Cursor {
        epoch,
        seq: after_seq,
    };
    if !matches!(
        replay(&mut socket, &ctl, &mut cursor, false).await,
        Flow::Continue
    ) {
        return;
    }
    let period = Duration::from_millis(watchdog_ms());
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    loop {
        tokio::select! {
            _ = async { let _ = stopping.wait_for(|v| *v).await; } => {
                let _ = close(&mut socket, 1001, "daemon stopping").await;
                break;
            }
            update = wakeup.recv() => match update {
                Ok(item) if item.workspace_id == ctl.ws_id => {
                    let epoch_changed = cursor.epoch.as_deref() != Some(item.epoch.as_str());
                    if (epoch_changed || item.high_seq > cursor.seq.unwrap_or(0))
                        && !matches!(
                            replay(&mut socket, &ctl, &mut cursor, false).await,
                            Flow::Continue
                        )
                    {
                        break;
                    }
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    tracing::warn!(workspace_id = %ctl.ws_id, skipped, "control wakeup lagged; replaying from store");
                    if !matches!(
                        replay(&mut socket, &ctl, &mut cursor, false).await,
                        Flow::Continue
                    ) {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
            _ = ticker.tick() => {
                if !workspace_open(&ctl).await {
                    let _ = close(&mut socket, 1000, "workspace closed").await;
                    break;
                }
                if !matches!(replay(&mut socket, &ctl, &mut cursor, true).await, Flow::Continue) {
                    break;
                }
            },
            frame = socket.recv() => match frame {
                Some(Ok(Message::Ping(payload))) => {
                    if !matches!(send_message(&mut socket, Message::Pong(payload)).await, Sent::Ok) {
                        break;
                    }
                }
                Some(Ok(Message::Text(_) | Message::Pong(_))) => {}
                Some(Ok(Message::Binary(_))) => {
                    let _ = close(&mut socket, 1003, "Text frames only").await;
                    break;
                }
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
            },
        }
    }
}

fn watchdog_ms() -> u64 {
    match env::var("LOCKBAY_EVENT_WATCHDOG_MS") {
        Ok(raw) => match raw.trim().parse::<u64>() {
            Ok(ms) => ms.clamp(20, 600_000),
            Err(err) => {
                tracing::warn!(error = %err, "invalid LOCKBAY_EVENT_WATCHDOG_MS; using default");
                DEFAULT_WATCHDOG_MS
            }
        },
        Err(_) => DEFAULT_WATCHDOG_MS,
    }
}
