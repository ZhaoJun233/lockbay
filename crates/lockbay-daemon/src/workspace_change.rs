use crate::{api::App, events::Event, security::ApiError, workspace_leases::OpenTarget};
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use lockbay_core::SafeId;
use lockbay_runtime::{Change, Mutation, RegistryError, Snapshot};
use std::path::PathBuf;

impl App {
    /// 统一注册表变更入口：打开/聚焦先锁外对账再提交并广播，关闭清理租约与对账槽位。
    pub(super) async fn change(&self, op: Change) -> Result<Response, ApiError> {
        match op {
            Change::Close(id) => self.close_flow(id).await,
            Change::Focus(id) => self.focus_flow(id).await,
            Change::Open(path) => {
                let open_path = path.clone();
                let target = tokio::task::spawn_blocking(move || {
                    crate::workspace_leases::resolve_open_target(&path)
                })
                .await
                .map_err(|_| ApiError::internal())??;
                self.reconcile_async(&target).await?;
                self.commit_open(Change::Open(open_path)).await
            }
            Change::Prepared(_) => self.commit_open(op).await,
        }
    }

    /// 锁外执行对账，绝不持全局 registry 锁等待 I/O 或进程退出。
    async fn reconcile_async(&self, target: &OpenTarget) -> Result<u64, ApiError> {
        let (ws_id, root) = (target.id.clone(), target.root.clone());
        let app = self.clone();
        tokio::task::spawn_blocking(move || app.reconcile_target(&ws_id, &root))
            .await
            .map_err(|_| ApiError::internal())?
    }

    /// 提交新打开的工作区：提交后锁外校验对账，失败时回滚挂载且不广播任何事件。
    async fn commit_open(&self, op: Change) -> Result<Response, ApiError> {
        let (snapshot, was_new) = self
            .access(move |registry| {
                let before: Vec<String> = registry
                    .snapshot()
                    .workspaces
                    .iter()
                    .map(|w| w.meta.workspace_id.clone())
                    .collect();
                let Mutation::Updated(snapshot) = registry.change(op)? else {
                    return Err(ApiError::internal());
                };
                let was_new = snapshot
                    .active_workspace_id
                    .as_ref()
                    .is_some_and(|id| !before.contains(id));
                Ok((snapshot, was_new))
            })
            .await?;
        let target = open_target(&snapshot)?;
        let generation = match self.reconcile_async(&target).await {
            Ok(generation) => generation,
            Err(err) => {
                if was_new && self.rollback_open(&target.id).await.is_err() {
                    tracing::error!(workspace_id = %target.id, "lazy-open rollback failed");
                }
                return Err(err);
            }
        };
        let fresh = self.access(|r| Ok(r.snapshot())).await?;
        if !fresh
            .workspaces
            .iter()
            .any(|w| w.meta.workspace_id == target.id)
        {
            self.release_reconcile(&target.id, generation);
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                format!("workspace {} closed during open", target.id),
            ));
        }
        let _ = self.events.send(Event::WorkspacesChanged {
            payload: fresh.clone(),
        });
        Ok(Json(fresh).into_response())
    }

    /// 回滚未成功对账的新挂载，不广播事件；已被并发关闭视为已回滚。
    async fn rollback_open(&self, id: &str) -> Result<(), ApiError> {
        let parsed: SafeId = id.parse().map_err(|_| ApiError::internal())?;
        let close_id = id.to_owned();
        let preview = self.preview.clone();
        let kernel = self.kernel.clone();
        let gone = self
            .access(
                move |registry| match registry.change(Change::Close(parsed)) {
                    Ok(Mutation::Closed(_, _, _)) => Ok(Some(preview.retire(Some(&close_id)))),
                    Ok(Mutation::Updated(_)) => Err(ApiError::internal()),
                    Err(RegistryError::MissingWorkspace(_)) => Ok(None),
                    Err(err) => Err(err.into()),
                },
            )
            .await?;
        if let Some(gone) = gone {
            let close_for_kernel = id.to_owned();
            let _ = tokio::task::spawn_blocking(move || kernel.close_workspace(&close_for_kernel))
                .await;
            gone.drain().await;
        }
        Ok(())
    }

    /// 聚焦已挂载工作区：已对账则跳过扫盘，未对账/失败则锁外重试并显式报错。
    async fn focus_flow(&self, id: SafeId) -> Result<Response, ApiError> {
        let ws_id = id.to_string();
        let lookup = ws_id.clone();
        let target = self
            .access(move |registry| {
                registry
                    .snapshot()
                    .workspaces
                    .iter()
                    .find(|w| w.meta.workspace_id == lookup)
                    .map(|w| OpenTarget {
                        id: lookup.clone(),
                        root: PathBuf::from(&w.meta.repo_root),
                    })
                    .ok_or_else(|| ApiError::from(RegistryError::MissingWorkspace(lookup)))
            })
            .await?;
        let generation = self.reconcile_async(&target).await?;
        let commit_id = id.clone();
        let committed = self
            .access(move |registry| {
                let Mutation::Updated(snapshot) = registry.change(Change::Focus(commit_id))? else {
                    return Err(ApiError::internal());
                };
                Ok(snapshot)
            })
            .await;
        let snapshot = match committed {
            Ok(snapshot) => snapshot,
            Err(err) => {
                self.release_reconcile(&target.id, generation);
                return Err(err);
            }
        };
        let _ = self.events.send(Event::WorkspacesChanged {
            payload: snapshot.clone(),
        });
        Ok(Json(snapshot).into_response())
    }

    async fn close_flow(&self, id: SafeId) -> Result<Response, ApiError> {
        let (events, preview) = (self.events.clone(), self.preview.clone());
        let lease_kernel = self.kernel.clone();
        let leases = self.leases.clone();
        let kernel = self.kernel.clone();
        let (response, retired_ws) = self
            .access(move |registry| {
                let (closed, snapshot, slots) = match registry.change(Change::Close(id))? {
                    Mutation::Closed(c, s, slots) => (c, s, slots),
                    Mutation::Updated(_) => return Err(ApiError::internal()),
                };
                let ws_id = closed.workspace_id.clone();
                let gone = preview.retire(Some(&ws_id));
                leases.release(&ws_id);
                lease_kernel.invalidate_workspace_reconcile(&ws_id);
                let _ = events.send(Event::WorkspacesChanged { payload: snapshot });
                for payload in slots {
                    let _ = events.send(Event::AgentStatus {
                        workspace_id: ws_id.clone(),
                        payload,
                    });
                }
                Ok((Json(closed).into_response(), (ws_id, gone)))
            })
            .await?;
        let (id, gone) = retired_ws;
        let _ = tokio::task::spawn_blocking(move || kernel.close_workspace(&id)).await;
        gone.drain().await;
        Ok(response)
    }
}

fn open_target(snapshot: &Snapshot) -> Result<OpenTarget, ApiError> {
    let id = snapshot
        .active_workspace_id
        .clone()
        .or_else(|| {
            snapshot
                .workspaces
                .first()
                .map(|w| w.meta.workspace_id.clone())
        })
        .ok_or_else(ApiError::internal)?;
    let summary = snapshot
        .workspaces
        .iter()
        .find(|w| w.meta.workspace_id == id)
        .ok_or_else(ApiError::internal)?;
    Ok(OpenTarget {
        id,
        root: PathBuf::from(&summary.meta.repo_root),
    })
}
