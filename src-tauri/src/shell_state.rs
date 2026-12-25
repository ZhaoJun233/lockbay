use crate::ownership::OwnershipProof;
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard};
use tauri_plugin_shell::process::CommandChild;

pub(super) type Credentials = (String, Option<OwnershipProof>);

#[derive(Default)]
pub(super) struct ShellState {
    pub(super) child: Option<CommandChild>,
    pub(super) token: Option<String>,
    pub(super) proof: Option<OwnershipProof>,
    pub(super) parent_pid: Option<u32>,
    pub(super) managed: bool,
    pub(super) terminated: bool,
    pub(super) bootstrapping: bool,
    pub(super) exited: Arc<(Mutex<bool>, Condvar)>,
    failure: Option<String>,
    generation: u64,
}

pub(super) struct PageState {
    pub(super) generation: u64,
    pub(super) terminated: bool,
    pub(super) failure: Option<String>,
    pub(super) managed: bool,
    pub(super) bootstrapping: bool,
}

/// 生产态初始即视为受管壳托管，未拿到已验证令牌前绝不覆盖 managedByShell。
static SHELL: LazyLock<Mutex<ShellState>> = LazyLock::new(|| {
    Mutex::new(ShellState {
        managed: !tauri::is_dev(),
        bootstrapping: !tauri::is_dev(),
        ..Default::default()
    })
});

impl ShellState {
    pub(super) fn lock() -> MutexGuard<'static, Self> {
        SHELL
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn invalidate(&mut self) -> PageState {
        self.token = None;
        self.proof = None;
        self.generation = self.generation.wrapping_add(1);
        PageState {
            generation: self.generation,
            terminated: self.terminated,
            failure: self.failure.clone(),
            managed: self.managed,
            bootstrapping: self.bootstrapping,
        }
    }

    pub(super) fn latest(&self, generation: u64) -> bool {
        self.generation == generation && !self.terminated
    }

    pub(super) fn record_issue(&mut self, reason: &str, terminated: bool) -> bool {
        if terminated {
            self.token = None;
            self.proof = None;
            self.terminated = true;
            self.bootstrapping = false;
            self.failure = Some(reason.to_owned());
        } else if self.failure.is_none() {
            self.failure = Some(reason.to_owned());
        }
        self.managed
    }

    pub(super) fn publish(
        &mut self,
        (token, proof): Credentials,
        managed: bool,
        parent: Option<u32>,
        generation: Option<u64>,
    ) -> Option<String> {
        if self.terminated || generation.is_some_and(|gen| self.generation != gen) {
            return None;
        }
        self.token = Some(token.clone());
        self.proof = proof;
        self.managed = managed;
        self.parent_pid = parent;
        self.bootstrapping = false;
        Some(token)
    }
}

/// 仅允许本壳主窗口合法来源；拒绝外部跳转页。
pub(super) fn is_allowed_page_url(url: &str, dev: bool) -> bool {
    let Some((scheme, rest)) = url.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return false;
    }
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) => (h, Some(p)),
        Some(_) => return false,
        None => (authority, None),
    };
    let (scheme, host) = (scheme.to_ascii_lowercase(), host.to_ascii_lowercase());
    if dev {
        matches!(scheme.as_str(), "http" | "https")
            && matches!(host.as_str(), "localhost" | "127.0.0.1")
    } else {
        port.is_none()
            && matches!(
                (scheme.as_str(), host.as_str()),
                ("tauri", "localhost") | ("http", "tauri.localhost") | ("https", "tauri.localhost")
            )
    }
}

pub(super) fn escape_js_string(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if c < '\x20' || c == '\u{2028}' || c == '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", c as u32))
            }
            _ => out.push(ch),
        }
    }
    out
}

/// 构造仅驻留内存的 WebView 初始化脚本，严禁写入 localStorage 或 sessionStorage。
pub(super) fn build_auth_init_script(
    token: Option<&str>,
    expected_parent_pid: Option<u32>,
    managed_by_shell: bool,
) -> String {
    let pid = expected_parent_pid
        .map(|pid| format!("window.__LOCKBAY_EXPECTED_PARENT_PID__ = {pid};"))
        .unwrap_or_default();
    match token {
        Some(secret) => format!("{pid}window.__LOCKBAY_AUTH__ = Object.freeze({{ token: \"{}\", managedByShell: {managed_by_shell} }});window.dispatchEvent(new Event('lockbay-auth-ready'));", escape_js_string(secret)),
        None => format!("{pid}window.__LOCKBAY_AUTH__ = Object.freeze({{ managedByShell: {managed_by_shell} }});"),
    }
}

/// 清空页面内存中的旧令牌与父 PID 期望值。
pub(super) fn clear_credentials_script(managed: bool) -> String {
    format!("delete window.__LOCKBAY_EXPECTED_PARENT_PID__; window.__LOCKBAY_AUTH__ = Object.freeze({{ managedByShell: {managed} }});")
}

pub(super) fn issue_script(reason: &str, terminated: bool, managed: bool) -> String {
    let cleared = if terminated {
        clear_credentials_script(managed)
    } else {
        String::new()
    };
    format!("{cleared}window.__LOCKBAY_DAEMON_TERMINATED__ = {terminated}; window.__LOCKBAY_DAEMON_ERROR__ = \"{}\";", escape_js_string(reason))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reload_rejects_stale_credentials_and_clears_previous_proof() {
        let mut state = ShellState::default();
        let first = state.invalidate();
        let credentials = ("initial".into(), Some(OwnershipProof::default()));
        assert_eq!(
            state
                .publish(credentials, true, Some(42), Some(first.generation))
                .as_deref(),
            Some("initial")
        );
        let next = state.invalidate();
        assert!(state.token.is_none() && state.proof.is_none());
        assert!(state.latest(next.generation));
        assert!(state
            .publish(("stale".into(), None), false, None, Some(first.generation))
            .is_none());
        assert!(state.token.is_none() && state.managed);
        assert_eq!(state.parent_pid, Some(42));
    }

    #[test]
    fn termination_blocks_late_bootstrap_and_retains_failure_on_reload() {
        let mut state = ShellState {
            managed: true,
            bootstrapping: true,
            ..ShellState::default()
        };
        state.record_issue("warning", false);
        assert!(!state.terminated && state.bootstrapping);
        state.record_issue("stopped", true);
        assert!(state
            .publish(("late".into(), None), true, Some(42), None)
            .is_none());
        let page = state.invalidate();
        assert!(page.terminated && page.managed && !page.bootstrapping);
        assert_eq!(page.failure.as_deref(), Some("stopped"));
        assert!(!state.latest(page.generation));
    }
}
