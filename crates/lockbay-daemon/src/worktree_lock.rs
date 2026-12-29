use crate::{api::App, security::ApiError};
use axum::http::StatusCode;
use lockbay_core::SafeId;
use lockbay_runtime::WorkspaceAccess;
use std::time::{Duration, Instant};

struct TimedGuard {
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    acquired: Instant,
    wait_ms: u64,
}
impl Drop for TimedGuard {
    fn drop(&mut self) {
        drop(self.guard.take());
        tracing::debug!(
            stage = "worktree_lock",
            wait_ms = self.wait_ms,
            hold_ms = self.acquired.elapsed().as_millis() as u64,
            timed_out = false
        );
    }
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
        self.on_worktrees_with_timeout(ws, Duration::from_secs(5), prepare)
            .await
    }
    pub(super) async fn on_worktrees_with_timeout<T, P, F>(
        &self,
        ws: SafeId,
        wait: Duration,
        prepare: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&std::path::Path, &lockbay_runtime::manual::Terminals) -> Result<P, ApiError>
            + Send
            + 'static,
        P: FnOnce(&mut WorkspaceAccess<'_>) -> Result<T, ApiError>,
    {
        let id = ws.clone();
        let hub = self.access(move |r| Ok(r.scope(id)?.terminals())).await?;
        let start = Instant::now();
        let result = tokio::time::timeout(wait, hub.lock_worktrees()).await;
        let acquired = Instant::now();
        let wait_ms = (acquired - start).as_millis() as u64;
        let guard = TimedGuard {
            guard: Some(result.map_err(|_| {
                tracing::debug!(
                    stage = "worktree_lock",
                    wait_ms,
                    hold_ms = 0,
                    timed_out = true
                );
                ApiError::new(StatusCode::CONFLICT, "Workspace worktrees busy")
            })?),
            acquired,
            wait_ms,
        };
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    #[test]
    fn permission_denied_is_forbidden() {
        let err = lockbay_runtime::ArtifactError::Io(std::io::ErrorKind::PermissionDenied.into());
        assert_eq!(
            ApiError::from(err).into_response().status(),
            StatusCode::FORBIDDEN
        );
    }
}
