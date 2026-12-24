use std::{
    env,
    error::Error,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use ureq::{Agent, http::Uri};

/// 桌面控制面身份头；仅用于 daemon.token 鉴权的桌面端点。
pub(crate) const DESKTOP_CLIENT_HEADER: &str = "desktop-ui";
/// 内核 RPC 身份头；仅用于 LOCKBAY_PROC_TOKEN 鉴权的内核端点。
pub(crate) const KERNEL_CLIENT_HEADER: &str = "agent-kernel";

pub(crate) fn origin(raw: &str) -> Result<String, Box<dyn Error>> {
    let uri = raw.parse::<Uri>()?;
    let authority = uri
        .authority()
        .ok_or("a loopback HTTP origin is required")?;
    if uri.scheme_str() != Some("http")
        || authority.as_str().contains('@')
        || !matches!(authority.host(), "localhost" | "127.0.0.1")
        || uri.query().is_some()
        || !matches!(uri.path(), "" | "/")
    {
        return Err("expected http://127.0.0.1[:port] or http://localhost[:port]".into());
    }
    let port = authority.port_u16().unwrap_or(80);
    if port == 0 || (authority.as_str().contains(':') && authority.port_u16().is_none()) {
        return Err("invalid port".into());
    }
    Ok(format!("http://127.0.0.1:{port}"))
}

pub(crate) fn resolve_data_dir(explicit: Option<&Path>) -> Option<PathBuf> {
    explicit
        .map(Path::to_path_buf)
        .or_else(|| {
            env::var("LOCKBAY_DATA_DIR")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| {
            env::var("HARNESS_DATA_DIR")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| env::home_dir().map(|h| h.join(".lockbay")))
}

fn in_process_context() -> bool {
    const PREFIXES: &[&str] = &[
        "LOCKBAY_PROC_",
        "LOCKBAY_PARENT_",
        "LOCKBAY_GOAL_",
        "LOCKBAY_SKILLS_",
        "LOCKBAY_TARGET_",
        "LOCKBAY_SNAPSHOT_",
        "HARNESS_PROC_",
        "HARNESS_PARENT_",
        "HARNESS_GOAL_",
        "HARNESS_SKILLS_",
    ];
    const MARKERS: &[&str] = &[
        "LOCKBAY_PROC_TOKEN",
        "LOCKBAY_PROCESS_ID",
        "LOCKBAY_PROCESS_KIND",
        "LOCKBAY_WORKSPACE_ID",
        "HARNESS_WORKSPACE_ID",
        "LOCKBAY_CONTEXT_MODE",
        "LOCKBAY_MODEL_NAME",
        "LOCKBAY_REASONING_EFFORT",
    ];
    let env_marker = env::vars_os().any(|(key, _)| {
        let Some(key) = key.to_str() else {
            return false;
        };
        let upper = key.to_ascii_uppercase();
        MARKERS.contains(&upper.as_str()) || PREFIXES.iter().any(|p| upper.starts_with(p))
    });
    env_marker
        || ["LOCKBAY_CLIENT_HEADER", "HARNESS_CLIENT_HEADER"]
            .iter()
            .any(|key| {
                env::var(key)
                    .is_ok_and(|value| value.trim().eq_ignore_ascii_case(KERNEL_CLIENT_HEADER))
            })
}

pub(crate) fn resolve_token(explicit_data_dir: Option<&Path>) -> Option<String> {
    if let Ok(token) = env::var("LOCKBAY_TOKEN") {
        let trimmed = token.trim().to_owned();
        if !trimmed.is_empty() {
            return Some(trimmed);
        }
    }
    // Process-context invocations never auto-fallback to the desktop daemon.token file.
    if in_process_context() {
        return None;
    }
    let dir = resolve_data_dir(explicit_data_dir)?;
    let raw = fs::read_to_string(dir.join("daemon.token")).ok()?;
    let trimmed = raw.trim().to_owned();
    (!trimmed.is_empty()).then_some(trimmed)
}

pub(crate) fn http_agent() -> Agent {
    http_agent_timeout(Duration::from_secs(15))
}

pub(crate) fn http_agent_timeout(timeout: Duration) -> Agent {
    Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .timeout_global(Some(timeout))
        .build()
        .into()
}

pub(crate) fn read_json_body(
    mut response: ureq::http::Response<ureq::Body>,
) -> Result<serde_json::Value, Box<dyn Error>> {
    if !response.status().is_success() {
        return Err(format!("daemon returned {}", response.status()).into());
    }
    let bytes = response
        .body_mut()
        .with_config()
        .limit(1024 * 1024)
        .read_to_vec()?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub(crate) fn write_json(payload: &serde_json::Value) -> Result<(), Box<dyn Error>> {
    let mut out = io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, payload)?;
    writeln!(out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_headers_stay_disjoint() {
        assert_eq!(DESKTOP_CLIENT_HEADER, "desktop-ui");
        assert_eq!(KERNEL_CLIENT_HEADER, "agent-kernel");
        assert_ne!(DESKTOP_CLIENT_HEADER, KERNEL_CLIENT_HEADER);
    }

    #[test]
    fn only_accepts_direct_loopback_origins() -> Result<(), Box<dyn Error>> {
        assert_eq!(origin("http://localhost:1234/")?, "http://127.0.0.1:1234");
        for bad in [
            "https://localhost",
            "http://example.com",
            "http://example.com@localhost",
            "http://localhost:0",
            "http://localhost/api",
            "http://localhost/?token=x",
        ] {
            assert!(origin(bad).is_err(), "{bad}");
        }
        Ok(())
    }
}
