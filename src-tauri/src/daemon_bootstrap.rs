use crate::{
    http_codec::{bad, challenge_request, parse_reply, shutdown_request, FetchError},
    ownership::{
        parse_challenge, parse_daemon_token, parse_ownership, verify_challenge, OwnershipChallenge,
        OwnershipProof,
    },
    shutdown_receipt::parse_shutdown_receipt,
};
use std::{
    env,
    io::{Read, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tauri::{async_runtime::Receiver, AppHandle};
use tauri_plugin_shell::{
    process::{CommandChild, CommandEvent},
    ShellExt,
};

pub(super) const DEFAULT_DAEMON_PORT: u16 = 18420;
const PROBE_TIMEOUT: Duration = Duration::from_millis(400);
const MAX_TOTAL: usize = 2048;

pub(super) enum Poll<T> {
    Pending,
    Ready(String, T),
    Rejected(String),
}

fn probe_daemon_listening(port: u16) -> bool {
    std::net::TcpStream::connect_timeout(&([127, 0, 0, 1], port).into(), Duration::from_millis(100))
        .is_ok()
}

fn resolve_data_dir() -> Option<PathBuf> {
    for key in ["LOCKBAY_DATA_DIR", "HARNESS_DATA_DIR"] {
        if let Some(dir) = env::var_os(key).filter(|v| !v.is_empty()) {
            return Some(PathBuf::from(dir));
        }
    }
    let home = env::var_os("USERPROFILE")
        .or_else(|| env::var_os("HOME"))
        .filter(|v| !v.is_empty())?;
    Some(PathBuf::from(home).join(".lockbay"))
}

fn token_at(dir: &Path) -> Option<String> {
    parse_daemon_token(&std::fs::read_to_string(dir.join("daemon.token")).ok()?)
}

fn read_daemon_token() -> Option<String> {
    token_at(&resolve_data_dir()?)
}

pub(super) fn dev_token() -> Option<String> {
    read_daemon_token().filter(|_| probe_daemon_listening(DEFAULT_DAEMON_PORT))
}

fn read_ownership(path: &Path) -> Result<OwnershipProof, String> {
    parse_ownership(&std::fs::read_to_string(path).map_err(|_| "无法读取私有归属记录".to_string())?)
}

pub(super) struct DaemonDir(PathBuf);

impl DaemonDir {
    pub(super) fn resolve() -> Result<Self, String> {
        resolve_data_dir()
            .map(Self)
            .ok_or_else(|| "无法定位 Lockbay 私有数据目录".into())
    }

    pub(super) fn external_token(&self) -> Option<Result<String, String>> {
        probe_daemon_listening(DEFAULT_DAEMON_PORT)
            .then(|| external_ready(&self.0, DEFAULT_DAEMON_PORT).map(|(token, _)| token))
    }

    pub(super) fn probe(
        &self,
        parent: u32,
        child: u32,
        previous: Option<&str>,
    ) -> Poll<OwnershipProof> {
        managed_probe(&self.0, DEFAULT_DAEMON_PORT, parent, child, previous)
    }
}

/// connect、write、read 全程共享同一总截止时间。
fn exchange(port: u16, request: &str, timeout: Duration) -> Result<(u16, String), FetchError> {
    let deadline = Instant::now() + timeout;
    let remaining = || deadline.saturating_duration_since(Instant::now());
    let addr = ([127, 0, 0, 1], port).into();
    let left = remaining();
    if left.is_zero() {
        return Err(bad("私有握手总时限已耗尽"));
    }
    let mut stream =
        std::net::TcpStream::connect_timeout(&addr, left).map_err(|_| FetchError::Unreachable)?;
    let left = remaining();
    if left.is_zero() {
        return Err(bad("私有握手总时限已耗尽"));
    }
    stream
        .set_write_timeout(Some(left))
        .map_err(|_| bad("设置写超时失败"))?;
    stream
        .write_all(request.as_bytes())
        .map_err(|_| bad("发送握手请求失败"))?;
    let (mut buf, mut chunk) = (Vec::new(), [0u8; 256]);
    loop {
        if let Some(done) = parse_reply(&buf)? {
            return Ok(done);
        }
        let left = remaining();
        if left.is_zero() {
            return Err(bad("私有握手响应超时"));
        }
        stream
            .set_read_timeout(Some(left))
            .map_err(|_| bad("设置读超时失败"))?;
        match stream.read(&mut chunk) {
            Ok(0) => return Err(bad("私有握手响应不完整")),
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if buf.len() > MAX_TOTAL {
                    return Err(bad("私有握手响应超限"));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return Err(bad("读取私有握手响应超时或失败")),
        }
    }
}

fn fetch_challenge(port: u16, timeout: Duration) -> Result<OwnershipChallenge, FetchError> {
    let request = challenge_request(port);
    let (status, body) = exchange(port, &request, timeout)?;
    if status != 200 {
        return Err(bad("归属挑战返回非 200 状态"));
    }
    parse_challenge(&body).map_err(FetchError::Invalid)
}

fn managed_probe(
    dir: &Path,
    port: u16,
    parent_pid: u32,
    child_pid: u32,
    previous: Option<&str>,
) -> Poll<OwnershipProof> {
    let response = match fetch_challenge(port, PROBE_TIMEOUT) {
        Ok(value) => value,
        Err(FetchError::Unreachable) => return Poll::Pending,
        Err(FetchError::Invalid(reason)) => return Poll::Rejected(reason),
    };
    let record = match read_ownership(&dir.join("daemon.ownership")) {
        Ok(value) => value,
        Err(reason) => return Poll::Rejected(reason),
    };
    if let Err(reason) = verify_challenge(&response, &record, Some(parent_pid), Some(child_pid)) {
        return Poll::Rejected(reason);
    }
    match token_at(dir) {
        Some(token) if Some(token.as_str()) != previous => Poll::Ready(token, record),
        Some(_) => Poll::Rejected("后端控制面令牌未完成轮换".into()),
        None => Poll::Rejected("已验证后端缺少控制面令牌".into()),
    }
}

fn external_ready(dir: &Path, port: u16) -> Result<(String, OwnershipChallenge), String> {
    let response = fetch_challenge(port, PROBE_TIMEOUT).map_err(|err| match err {
        FetchError::Unreachable => "无法连接本地后端端口".to_string(),
        FetchError::Invalid(reason) => reason,
    })?;
    let record = read_ownership(&dir.join("daemon.ownership"))?;
    verify_challenge(&response, &record, None, None)?;
    Ok((token_at(dir).ok_or("外部后端缺少控制面令牌")?, response))
}

/// 向受管后端发送 v2 私有关闭信号；仅在父 PID、实例与私有 shutdown_secret 匹配且回执对齐时返回 true。
pub(super) fn request_managed_shutdown(
    port: u16,
    proof: &OwnershipProof,
    parent_pid: u32,
    child_pid: u32,
    timeout: Duration,
) -> bool {
    let request = shutdown_request(port, proof, parent_pid);
    matches!(exchange(port, &request, timeout), Ok((200, reply)) if parse_shutdown_receipt(&reply, child_pid, &proof.instance_id))
}

pub(super) fn current_pid() -> u32 {
    std::process::id()
}

pub(super) fn spawn_managed(
    app: &AppHandle,
    parent_pid: u32,
) -> Result<(CommandChild, Receiver<CommandEvent>, Option<String>), String> {
    let previous = read_daemon_token();
    let (port, parent) = (DEFAULT_DAEMON_PORT.to_string(), parent_pid.to_string());
    let (rx, child) = app
        .shell()
        .sidecar("lockbayd")
        .map_err(|err| format!("内置 lockbayd 守护进程无法定位：{err}"))?
        .args([
            "--host",
            "127.0.0.1",
            "--port",
            port.as_str(),
            "--ephemeral-parent-pid",
            parent.as_str(),
        ])
        .spawn()
        .map_err(|err| format!("内置 lockbayd 守护进程无法启动：{err}"))?;
    Ok((child, rx, previous))
}

pub(super) fn kill(child: CommandChild) {
    if let Err(err) = child.kill() {
        eprintln!("[sidecar error] 无法终止内置 lockbayd 守护进程：{err}");
    }
}

#[cfg(test)]
use crate::{
    http_codec::MAX_BODY,
    shell_state::{build_auth_init_script, escape_js_string},
    sidecar::wait_for_probe,
};
#[cfg(test)]
#[path = "../tests/bootstrap.rs"]
mod tests;
