use crate::api::App;
use lockbay_core::SafeId;
use lockbay_runtime::{
    kernel::{DEFAULT_WORKTREE_TTL_SECS, EventPrunePolicy},
    manual::Terminals,
};
use std::{
    env,
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinHandle;

fn env_duration_ms(var: &str, default_ms: u64, min_ms: u64, max_ms: u64) -> Duration {
    let ms = env::var(var)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(default_ms)
        .clamp(min_ms, max_ms);
    Duration::from_millis(ms)
}

pub(super) fn effective_ttl() -> Duration {
    env_duration_ms(
        "LOCKBAY_WORKTREE_TTL_MS",
        DEFAULT_WORKTREE_TTL_SECS * 1_000,
        0,
        7 * 24 * 3_600 * 1_000,
    )
}

async fn open_workspace_roots(app: &App) -> Option<Vec<(String, PathBuf, Terminals)>> {
    app.access(|registry| {
        let ids: Vec<(String, PathBuf)> = registry
            .snapshot()
            .workspaces
            .into_iter()
            .map(|w| (w.meta.workspace_id, PathBuf::from(w.meta.repo_root)))
            .collect();
        let mut out = Vec::with_capacity(ids.len());
        for (ws_id, root) in ids {
            if let Ok(safe) = ws_id.parse::<SafeId>()
                && let Ok(scope) = registry.scope(safe)
            {
                out.push((ws_id, root, scope.terminals()));
            }
        }
        Ok(out)
    })
    .await
    .ok()
}

/// 守护进程启动期孤儿扫盘：清理崩溃残留的活跃 DB 进程与无主隔离 Worktree。
pub(super) async fn sweep_open_workspaces(app: &App) {
    let Some(workspaces) = open_workspace_roots(app).await else {
        return;
    };
    let kernel = app.kernel.clone();
    let leases = app.leases.clone();
    let _ = tokio::task::spawn_blocking(move || {
        for (ws_id, root, _) in workspaces {
            let lease = match leases.activate(&ws_id) {
                Ok(lease) => lease,
                Err(err) => {
                    tracing::warn!(workspace_id = %ws_id, error = %err, "startup lease allocation failed");
                    continue;
                }
            };
            if let Err(err) = kernel.reconcile_workspace_once(&ws_id, lease, &root) {
                tracing::warn!(workspace_id = %ws_id, error = %err, "startup workspace reconcile failed");
            }
        }
    })
    .await;
}

/// 启动后台预算树监控节拍与定期两阶段 GC / MCP 空闲回收 / 审计清理协程。
pub(super) fn spawn_monitors(app: App) -> (JoinHandle<()>, JoinHandle<()>) {
    let budget_tick = env_duration_ms("LOCKBAY_BUDGET_TICK_MS", 1_000, 50, 60_000);
    let gc_tick = env_duration_ms("LOCKBAY_GC_TICK_MS", 60_000, 100, 3_600_000);
    let worktree_ttl = effective_ttl();

    let budget_app = app.clone();
    let budget_handle = tokio::spawn(async move {
        loop {
            tokio::time::sleep(budget_tick).await;
            let Some(workspaces) = open_workspace_roots(&budget_app).await else {
                break;
            };
            let kernel = budget_app.kernel.clone();
            let _ = tokio::task::spawn_blocking(move || {
                for (_, root, _) in workspaces {
                    let _ = kernel.enforce_budgets(&root);
                }
            })
            .await;
        }
    });

    let gc_app = app;
    let gc_handle = tokio::spawn(async move {
        loop {
            tokio::time::sleep(gc_tick).await;
            let hub = gc_app.kernel.mcp_hub();
            let _ = tokio::task::spawn_blocking(move || hub.reap_idle()).await;
            let Some(workspaces) = open_workspace_roots(&gc_app).await else {
                break;
            };
            for (ws_id, root, terminals) in workspaces {
                let Ok(wt_guard) =
                    tokio::time::timeout(Duration::from_millis(500), terminals.lock_worktrees())
                        .await
                else {
                    continue;
                };
                let kernel = gc_app.kernel.clone();
                if let Err(err) = tokio::task::spawn_blocking(move || {
                    if let Err(err) = kernel.gc_worktrees(&root, worktree_ttl) {
                        tracing::error!(workspace_id = %ws_id, error = %err, "worktree GC failed");
                    }
                    drop(wt_guard);
                    prune_events(&kernel, &root, &ws_id);
                })
                .await
                {
                    tracing::error!(error = %err, "workspace maintenance task failed");
                }
            }
            if gc_app
                .access(|registry| {
                    registry.prune_audit();
                    Ok(())
                })
                .await
                .is_err()
            {
                break;
            }
        }
    });

    (budget_handle, gc_handle)
}

/// 周期按默认保留策略批剪枝工作区事件流；剪枝量与错误均显式记录。
fn prune_events(
    kernel: &lockbay_runtime::kernel::AgentOsKernel,
    repo_root: &std::path::Path,
    ws_id: &str,
) {
    let now_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(elapsed) => i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX),
        Err(err) => {
            tracing::error!(workspace_id = %ws_id, error = %err, "event prune clock failed");
            return;
        }
    };
    match kernel.prune_workspace_events(repo_root, ws_id, &EventPrunePolicy::default(), now_ms) {
        Ok(report) if report.pruned_rows > 0 => tracing::info!(
            workspace_id = %ws_id,
            pruned_rows = report.pruned_rows,
            pruned_bytes = report.pruned_bytes,
            rows = report.remaining_rows,
            bytes = report.remaining_bytes,
            oldest_ms = ?report.oldest_created_at_ms,
            pruned_through = report.pruned_through,
            high_seq = report.high_seq,
            "workspace events pruned"
        ),
        Ok(report) => tracing::debug!(
            workspace_id = %ws_id,
            rows = report.remaining_rows,
            bytes = report.remaining_bytes,
            oldest_ms = ?report.oldest_created_at_ms,
            "workspace event retention"
        ),
        Err(err) => tracing::error!(
            workspace_id = %ws_id,
            error = %err,
            "workspace event prune failed"
        ),
    }
}
