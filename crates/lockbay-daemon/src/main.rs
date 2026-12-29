mod api;
mod artifacts;
mod asks;
mod auth;
mod control_ws;
mod discovery;
mod edit_request;
mod events;
mod goals;
mod hook;
mod hook_headers;
mod hook_kernel;
mod hook_request;
mod kernel_maint;
mod kernel_rpc;
mod kernel_rpc_p2;
mod kernel_rpc_p2b;
mod manual;
mod metering;
mod observability;
mod personal;
mod policy_approvals;
mod preview;
mod processes;
mod schedule_request;
mod scheduler;
mod schemas;
mod secondary;
mod security;
mod shutdown;
mod skills;
mod task_request;
mod tasks;
mod terminal;
mod transcript;
mod transcript_replay;
mod watchdog;
mod workspace_change;
mod workspace_leases;
mod worktree_lock;

use clap::Parser;
use lockbay_runtime::{Directory, Registry};
use std::{
    env,
    error::Error,
    io::{self, Write},
    net::Ipv4Addr,
    num::NonZeroU32,
    path::PathBuf,
};

#[derive(Parser)]
#[command(version, about = "Lockbay local daemon runtime")]
struct Options {
    #[arg(long, value_parser = ["127.0.0.1", "localhost"])]
    host: Option<String>,
    #[arg(long)]
    port: Option<u16>,
    #[arg(long)]
    workspace: Option<PathBuf>,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    ephemeral_parent_pid: Option<NonZeroU32>,
    #[arg(long)]
    allow_dev_origin: bool,
    #[arg(long)]
    print_schema: bool,
    #[arg(long)]
    meter_key_stdin: bool,
    /// Require trusted gateway activation before accepting heartbeats or new calls.
    #[arg(long, requires = "meter_key_stdin")]
    managed_gateway: bool,
}

/// 环境变量优先读取 LOCKBAY_*，未设置时回退到过渡期旧变量 HARNESS_*。
fn env_prefer(primary: &str, legacy: &str) -> Option<String> {
    env::var(primary)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| env::var(legacy).ok().filter(|v| !v.trim().is_empty()))
}

fn resolve_host(explicit: Option<String>) -> Result<String, Box<dyn Error>> {
    let host = explicit
        .or_else(|| env_prefer("LOCKBAY_HOST", "HARNESS_HOST"))
        .unwrap_or_else(|| "127.0.0.1".into());
    if matches!(host.as_str(), "127.0.0.1" | "localhost") {
        Ok(host)
    } else {
        Err(format!("invalid loopback host: {host}").into())
    }
}

fn resolve_port(explicit: Option<u16>) -> Result<u16, Box<dyn Error>> {
    if let Some(port) = explicit {
        return Ok(port);
    }
    if let Some(raw) = env_prefer("LOCKBAY_PORT", "HARNESS_PORT") {
        return Ok(raw.parse::<u16>()?);
    }
    Ok(18420)
}

fn directories(explicit: Option<PathBuf>) -> io::Result<(PathBuf, Option<PathBuf>)> {
    if let Some(data) =
        explicit.or_else(|| env_prefer("LOCKBAY_DATA_DIR", "HARNESS_DATA_DIR").map(PathBuf::from))
    {
        return Ok((data, None));
    }
    let home = env::home_dir()
        .ok_or_else(|| io::Error::other("home directory unavailable; supply --data-dir"))?;
    let legacy = if cfg!(windows) {
        env::var_os("LOCALAPPDATA")
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .map(|p| p.join("AgentHarness"))
    } else {
        None
    };
    Ok((
        home.join(".lockbay"),
        Some(legacy.unwrap_or_else(|| home.join(".agent-harness"))),
    ))
}

fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(unix)]
    if env::args_os()
        .nth(1)
        .is_some_and(|v| v == "--internal-pty-owner")
    {
        std::process::exit(lockbay_runtime::manual::run_pty_owner()?);
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(serve())
}

async fn serve() -> Result<(), Box<dyn Error>> {
    let opts = Options::parse();
    if opts.print_schema {
        return schemas::print();
    }
    let _host = resolve_host(opts.host)?;
    let port = resolve_port(opts.port)?;
    let explicit_workspace = opts
        .workspace
        .or_else(|| env_prefer("LOCKBAY_WORKSPACE", "HARNESS_WORKSPACE").map(PathBuf::from));
    let parent = opts.ephemeral_parent_pid.map(NonZeroU32::get);
    let watch = watchdog::Parent::open(parent)?;
    let (data, legacy) = directories(opts.data_dir)?;
    let _observability = observability::init_daemon(&data)?;
    // 先由 lockbay-store 抢占 <data_dir>/daemon.lock 单实例锁，再轮换落盘 daemon.token，
    // 最后绑定监听端口，确保端口就绪时磁盘令牌必然已是本实例最新令牌。
    let directory = Directory {
        data: &data,
        legacy: legacy.as_deref(),
    };
    let registry = match explicit_workspace.as_deref() {
        Some(workspace) => Registry::start(workspace, directory),
        None => Registry::start_default(directory),
    }
    .map_err(|err| io::Error::other(err.to_string()))?;
    let personal = lockbay_runtime::personal::Personal::open(&data)?;
    let auth =
        auth::AuthState::init(&data)?.meter_key(opts.meter_key_stdin, opts.managed_gateway)?;
    let ownership = shutdown::Ownership::init(&data, parent)?;
    let (managed_tx, mut managed_rx) = tokio::sync::watch::channel(false);
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let address = listener.local_addr()?;
    writeln!(
        io::stderr().lock(),
        "lockbayd listening on http://{address}"
    )?;
    let (router, app) = api::router(
        registry,
        api::ServeConfig {
            data_dir: data.clone(),
            personal,
            parent_pid: parent,
            api_port: address.port(),
            auth,
            allow_dev_origin: opts.allow_dev_origin,
        },
    );
    let router = router.merge(shutdown::routes(app.clone(), ownership.clone(), managed_tx));
    kernel_maint::sweep_open_workspaces(&app).await;
    let (budget_watch, cleanup) = kernel_maint::spawn_monitors(app.clone());
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! {
                () = watch.shutdown() => {}
                _ = managed_rx.wait_for(|done| *done) => {}
            }
            budget_watch.abort();
            cleanup.abort();
            app.shutdown().await;
        })
        .await?;
    ownership.cleanup();
    Ok(())
}
