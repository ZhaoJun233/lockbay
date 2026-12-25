mod daemon_bootstrap;
mod http_codec;
mod ownership;
mod shell_state;
mod shutdown_receipt;
mod sidecar;
mod tray;

use daemon_bootstrap::{current_pid, dev_token, DaemonDir, DEFAULT_DAEMON_PORT};
use shell_state::{
    build_auth_init_script, clear_credentials_script, is_allowed_page_url, issue_script,
    Credentials, ShellState,
};
use tauri::{AppHandle, Emitter, Listener, Manager, RunEvent};
use tray::{setup_tray, show_main_window};

fn emit_issue(app_handle: &AppHandle, reason: String, is_terminated: bool) {
    let event = if is_terminated {
        "lockbay://daemon-failed"
    } else {
        "lockbay://daemon-error"
    };
    let _ = app_handle.emit(event, reason);
}

fn trusted(window: &tauri::WebviewWindow) -> bool {
    window
        .url()
        .is_ok_and(|url| is_allowed_page_url(url.as_str(), tauri::is_dev()))
}

fn record_issue(app: &AppHandle, reason: String, terminated: bool) {
    let managed = ShellState::lock().record_issue(&reason, terminated);
    if terminated {
        if let Some(window) = app.get_webview_window("main").filter(trusted) {
            let _ = window.eval(issue_script(&reason, true, managed));
        }
    }
    emit_issue(app, reason, terminated);
}

fn publish_token(
    app: &AppHandle,
    credentials: Credentials,
    managed: bool,
    parent: Option<u32>,
    generation: Option<u64>,
) {
    let Some(window) = app.get_webview_window("main") else {
        return;
    };
    if !trusted(&window) {
        record_issue(
            app,
            "主窗口页面来源不受信任，已拒绝注入控制面令牌".into(),
            true,
        );
        return;
    }
    let Some(token) = ShellState::lock().publish(credentials, managed, parent, generation) else {
        return;
    };
    if window
        .eval(build_auth_init_script(Some(&token), parent, managed))
        .is_err()
    {
        record_issue(app, "无法向主窗口同步 lockbayd 控制面令牌".into(), true);
    }
}

fn run_bootstrap(app: AppHandle) {
    {
        let mut state = ShellState::lock();
        state.token = None;
        state.proof = None;
        state.bootstrapping = true;
    }
    if tauri::is_dev() {
        if let Some(token) = dev_token() {
            publish_token(&app, (token, None), false, None, None);
        } else {
            ShellState::lock().bootstrapping = false;
        }
        return;
    }
    let dir = match DaemonDir::resolve() {
        Ok(dir) => dir,
        Err(reason) => return record_issue(&app, reason, true),
    };
    if let Some(result) = dir.external_token() {
        match result {
            Ok(token) => publish_token(&app, (token, None), false, None, None),
            Err(reason) => record_issue(
                &app,
                format!("无法复用本地端口 {DEFAULT_DAEMON_PORT}：{reason}"),
                true,
            ),
        }
        return;
    }
    match sidecar::start(&app, &dir, record_issue) {
        Ok(Some((parent, credentials))) => {
            publish_token(&app, credentials, true, Some(parent), None)
        }
        Ok(None) => {}
        Err(reason) => record_issue(&app, reason, true),
    }
}

/// 页面重载后按最新一代重新完成归属校验，再发布新令牌。
fn revalidate_ownership(app: AppHandle, generation: u64) {
    let dir = match DaemonDir::resolve() {
        Ok(dir) => dir,
        Err(reason) => {
            if ShellState::lock().latest(generation) {
                record_issue(&app, reason, true);
            }
            return;
        }
    };
    let (managed, parent, child_pid) = {
        let state = ShellState::lock();
        (
            state.managed,
            state.parent_pid,
            state.child.as_ref().map(|child| child.pid()),
        )
    };
    let outcome = if let (true, Some(child)) = (managed, child_pid) {
        sidecar::wait_managed(
            &dir,
            parent.unwrap_or_else(current_pid),
            child,
            None,
            || !ShellState::lock().latest(generation),
        )
    } else {
        let token = dir
            .external_token()
            .unwrap_or_else(|| Err("本地后端端口未监听，无法重新验证归属".into()));
        Some(token.map(|token| (token, None)))
    };
    if !ShellState::lock().latest(generation) {
        return;
    }
    match outcome {
        Some(Ok(credentials)) => {
            publish_token(&app, credentials, managed, parent, Some(generation))
        }
        Some(Err(reason)) => record_issue(&app, reason, true),
        None => {}
    }
}

/// 前端断线后请求重验：校验主窗口来源，同步清空旧凭据并递增代次，再按最新一代后台复验归属。
fn request_reverify(app: &AppHandle) {
    let Some(window) = app.get_webview_window("main").filter(trusted) else {
        return;
    };
    let page = ShellState::lock().invalidate();
    let _ = window.eval(clear_credentials_script(page.managed));
    if page.terminated || page.bootstrapping {
        return;
    }
    let app = app.clone();
    tauri::async_runtime::spawn_blocking(move || revalidate_ownership(app, page.generation));
}

pub fn run() {
    let initial_script = build_auth_init_script(None, None, !tauri::is_dev());
    tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, _args, _cwd| {
            show_main_window(app)
        }))
        .plugin(tauri_plugin_shell::init())
        .plugin(
            tauri::plugin::Builder::<tauri::Wry, ()>::new("lockbay-init")
                .js_init_script(initial_script)
                .build(),
        )
        .setup(|app| {
            let _ = setup_tray(app);
            let handle = app.handle().clone();
            let reverify_handle = handle.clone();
            let _ = app.listen("lockbay://request-reverify", move |_| {
                request_reverify(&reverify_handle)
            });
            tauri::async_runtime::spawn_blocking(move || run_bootstrap(handle));
            Ok(())
        })
        .on_page_load(|webview, payload| {
            if payload.event() != tauri::webview::PageLoadEvent::Finished
                || webview.label() != "main"
            {
                return;
            }
            let dev = tauri::is_dev();
            let page = ShellState::lock().invalidate();
            if !is_allowed_page_url(payload.url().as_str(), dev) {
                return;
            }
            let app = webview.app_handle().clone();
            let _ = webview.eval(clear_credentials_script(!dev));
            if page.terminated {
                if let Some(reason) = page.failure {
                    let _ = webview.eval(issue_script(&reason, true, page.managed));
                    emit_issue(&app, reason, true);
                }
                return;
            }
            if dev {
                if let Some(token) = dev_token() {
                    publish_token(&app, (token, None), false, None, None);
                }
                return;
            }
            if page.bootstrapping {
                return;
            }
            tauri::async_runtime::spawn_blocking(move || {
                revalidate_ownership(app, page.generation)
            });
        })
        .build(tauri::generate_context!())
        .expect("error while running tauri application")
        .run(|_app_handle, event| {
            if let RunEvent::Exit = event {
                sidecar::shutdown_on_exit();
            }
        });
}
