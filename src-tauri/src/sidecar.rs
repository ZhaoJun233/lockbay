use crate::{
    daemon_bootstrap::{
        current_pid, kill, request_managed_shutdown, spawn_managed, DaemonDir, Poll,
        DEFAULT_DAEMON_PORT,
    },
    shell_state::{Credentials, ShellState},
};
use std::{
    sync::{Arc, Condvar, Mutex},
    thread,
    time::{Duration, Instant},
};
use tauri::{async_runtime::Receiver, AppHandle};
use tauri_plugin_shell::process::CommandEvent;

const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

pub(super) fn wait_for_probe<T>(
    previous: Option<&str>,
    timeout: Duration,
    mut probe: impl FnMut() -> Poll<T>,
    terminated: impl Fn() -> bool,
    complete: impl FnOnce(Result<(String, Option<T>), String>),
) {
    let deadline = Instant::now() + timeout;
    while !terminated() {
        let step = probe();
        if terminated() {
            return;
        }
        match step {
            Poll::Ready(token, value) if Some(token.as_str()) != previous => {
                return complete(Ok((token, Some(value))))
            }
            Poll::Rejected(reason) => return complete(Err(reason)),
            Poll::Pending | Poll::Ready(_, _) => {}
        }
        if Instant::now() >= deadline {
            return complete(Err("等待本地后端监听并完成归属握手超时".into()));
        }
        thread::sleep(
            Duration::from_millis(50).min(deadline.saturating_duration_since(Instant::now())),
        );
    }
}

pub(super) fn wait_managed(
    dir: &DaemonDir,
    parent: u32,
    child: u32,
    previous: Option<&str>,
    terminated: impl Fn() -> bool,
) -> Option<Result<Credentials, String>> {
    let mut result = None;
    wait_for_probe(
        previous,
        BOOT_TIMEOUT,
        || dir.probe(parent, child, previous),
        terminated,
        |outcome| result = Some(outcome),
    );
    result
}

pub(super) fn start(
    app: &AppHandle,
    dir: &DaemonDir,
    on_issue: fn(&AppHandle, String, bool),
) -> Result<Option<(u32, Credentials)>, String> {
    let parent = current_pid();
    let (child, rx, previous) = spawn_managed(app, parent)?;
    let child_pid = child.pid();
    let exited = Arc::new((Mutex::new(false), Condvar::new()));
    {
        let mut state = ShellState::lock();
        state.child = Some(child);
        state.managed = true;
        state.parent_pid = Some(parent);
        state.exited = Arc::clone(&exited);
    }
    attach_sidecar_logs(app.clone(), rx, exited, on_issue);
    let result = wait_managed(dir, parent, child_pid, previous.as_deref(), || {
        ShellState::lock().terminated
    });
    if ShellState::lock().terminated {
        let mut state = ShellState::lock();
        state.child = None;
        state.managed = false;
        state.parent_pid = None;
        state.bootstrapping = false;
        return Ok(None);
    }
    match result.unwrap_or_else(|| Err("等待本地后端引导结束失败".into())) {
        Ok(credentials) => Ok(Some((parent, credentials))),
        Err(reason) => {
            let child = ShellState::lock().child.take();
            if let Some(child) = child {
                kill(child);
            }
            let mut state = ShellState::lock();
            state.managed = false;
            state.parent_pid = None;
            Err(reason)
        }
    }
}

fn attach_sidecar_logs(
    app_handle: AppHandle,
    mut rx: Receiver<CommandEvent>,
    exited: Arc<(Mutex<bool>, Condvar)>,
    on_issue: fn(&AppHandle, String, bool),
) {
    tauri::async_runtime::spawn(async move {
        while let Some(event) = rx.recv().await {
            match event {
                CommandEvent::Stderr(line) => {
                    eprintln!("[sidecar stderr] {}", String::from_utf8_lossy(&line))
                }
                CommandEvent::Error(err) => {
                    eprintln!("[sidecar error] {err}");
                    on_issue(&app_handle, format!("本地后端输出通道异常：{err}"), false);
                }
                CommandEvent::Terminated(payload) => {
                    eprintln!("[sidecar terminated] {:?}", payload);
                    {
                        let (lock, cv) = &*exited;
                        *lock.lock().unwrap_or_else(|p| p.into_inner()) = true;
                        cv.notify_all();
                    }
                    on_issue(&app_handle, format!("本地后端引擎意外退出（code={:?}），可能已有另一个 Lockbay 实例占用 18420 端口", payload.code), true);
                    break;
                }
                _ => {}
            }
        }
    });
}

/// 仅对本壳受管 child 发送归属匹配的停机请求，并按所持 child 的退出事件确认（上限 5s）。
pub(super) fn shutdown_on_exit() {
    let (managed, child, proof, parent, exited) = {
        let mut state = ShellState::lock();
        let parent = state.parent_pid.unwrap_or_else(current_pid);
        let exited = Arc::clone(&state.exited);
        let (child, proof) = (state.child.take(), state.proof.take());
        state.token = None;
        (state.managed, child, proof, parent, exited)
    };
    if !managed {
        return;
    }
    let Some(child) = child else {
        return;
    };
    let child_pid = child.pid();
    let accepted = proof.is_some_and(|proof| {
        request_managed_shutdown(
            DEFAULT_DAEMON_PORT,
            &proof,
            parent,
            child_pid,
            Duration::from_millis(400),
        )
    });
    let done = if accepted {
        let (lock, cv) = &*exited;
        let guard = lock.lock().unwrap_or_else(|p| p.into_inner());
        *cv.wait_timeout_while(guard, SHUTDOWN_GRACE, |done| !*done)
            .unwrap_or_else(|p| p.into_inner())
            .0
    } else {
        false
    };
    if !done {
        kill(child);
    }
}
