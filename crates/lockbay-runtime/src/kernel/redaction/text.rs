use super::delta_rules::ValueKind;
use regex::Regex;
use std::sync::LazyLock;

fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '-'
}

fn is_bearer_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '~' | '+' | '/' | '=' | '-')
}

pub(super) fn is_unquoted_terminator(kind: ValueKind, c: char) -> bool {
    match kind {
        ValueKind::Bearer => !is_bearer_char(c),
        ValueKind::Token => !is_token_char(c),
        ValueKind::Keyword => {
            c.is_whitespace()
                || matches!(
                    c,
                    ',' | ';'
                        | '"'
                        | '\''
                        | '<'
                        | '>'
                        | '('
                        | ')'
                        | '['
                        | ']'
                        | '{'
                        | '}'
                        | '&'
                        | '#'
                )
        }
        ValueKind::Quoted { .. } | ValueKind::AuthScheme => false,
    }
}

static JSON_SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)("(?:access_token|refresh_token|api_key|api-key|apikey|password|passwd|ticket|ws_ticket|secret|token|authorization|client_secret)"\s*:\s*")[^"]*(")"#)
        .unwrap_or_else(|_| unreachable!())
});
static CONFIG_SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b((?:api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|password|passwd|secret|token|ticket|ws_ticket|authorization|credential)\b\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\s,;"'<>]+)"#)
        .unwrap_or_else(|_| unreachable!())
});
static BEARER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]+").unwrap_or_else(|_| unreachable!())
});
static PARAM_SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)\b((?:__(?:lockbay|harness)_preview_(?:token|auth(?:_\d+)?)|access_token|api_key|password|ticket|secret|token|lockbay_token|lockbay_proc_token|anthropic_auth_token|openai_api_key|gemini_api_key|aws_secret_access_key)=)[^&\s#;"'<>]+"#,
    )
    .unwrap_or_else(|_| unreachable!())
});
static LBP_TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\blbp_[A-Za-z0-9_-]+").unwrap_or_else(|_| unreachable!()));
static API_TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:sk|ghp|gho|ghu|ghs|ghr|github_pat)[-_][A-Za-z0-9._-]+")
        .unwrap_or_else(|_| unreachable!())
});
static WIN_PATH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"[A-Za-z]:[\\/][^\s"'<>,;)]*"#).unwrap_or_else(|_| unreachable!())
});
static UNC_PATH: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"\\\\[^\s"'<>,;)]+"#).unwrap_or_else(|_| unreachable!()));
static HOME_PATH: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"~[/\\][^\s"'<>,;)]*"#).unwrap_or_else(|_| unreachable!()));
static POSIX_PATH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(^|[\s("'=:,])(/(?:Users|home|root|etc|var|tmp|opt|private|mnt|srv|usr|proc)/[^\s"'<>,;)]*)"#)
        .unwrap_or_else(|_| unreachable!())
});

/// Strip ANSI/OSC/C0/C1 control sequences (including unterminated OSC) and apply CR overwrite.
fn sanitize_controls(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\x1b' => match chars.peek().copied() {
                Some(']') => {
                    chars.next();
                    for n in chars.by_ref() {
                        if n == '\x07' || n == '\u{009c}' {
                            break;
                        }
                        if n == '\x1b' {
                            if chars.peek() == Some(&'\\') {
                                chars.next();
                            }
                            break;
                        }
                    }
                }
                Some('[') => {
                    chars.next();
                    for n in chars.by_ref() {
                        let cp = n as u32;
                        if (0x40..=0x7e).contains(&cp) || n == '\x1b' {
                            break;
                        }
                    }
                }
                Some('P' | 'X' | '^' | '_') => {
                    chars.next();
                    while let Some(n) = chars.next() {
                        if n == '\u{009c}' {
                            break;
                        }
                        if n == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            },
            '\u{0080}'..='\u{009f}' | '\x00' | '\x07' => {}
            c if (c as u32) < 0x20 && !matches!(c, '\n' | '\r' | '\t') => {}
            c => out.push(c),
        }
    }
    let text = out.replace("\r\n", "\n");
    let mut cleaned = String::with_capacity(text.len());
    for (idx, line) in text.split('\n').enumerate() {
        if idx > 0 {
            cleaned.push('\n');
        }
        cleaned.push_str(line.rsplit('\r').next().unwrap_or(""));
    }
    cleaned
}

/// Strip control sequences and redact cross-channel secrets, host paths and config values.
pub(crate) fn redact_text(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let clean = sanitize_controls(raw);
    let json = JSON_SECRET.replace_all(&clean, "${1}[REDACTED]${2}");
    let bearer = BEARER.replace_all(&json, "${1}[REDACTED]");
    let cfg = CONFIG_SECRET.replace_all(&bearer, "${1}[REDACTED]");
    let params = PARAM_SECRET.replace_all(&cfg, "${1}[REDACTED]");
    let lbp = LBP_TOKEN.replace_all(&params, "[REDACTED]");
    let api = API_TOKEN.replace_all(&lbp, "[REDACTED]");
    let win = WIN_PATH.replace_all(&api, "[PATH]");
    let unc = UNC_PATH.replace_all(&win, "[PATH]");
    let home = HOME_PATH.replace_all(&unc, "[PATH]");
    POSIX_PATH.replace_all(&home, "${1}[PATH]").into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_secrets_control_sequences_and_paths() {
        let raw = "\x1b]0;title\x07\x1b[31mBearer topsecret\x1b[0m lbp_proc123 __lockbay_preview_token=abc access_token=xyz ticket=t-1 password = \"a b\" C:/Users/Fixture/.ssh/KEY_A\x1b]0;unterminated OSC_A";
        let out = redact_text(raw);
        for marker in [
            "topsecret",
            "lbp_proc123",
            "abc",
            "xyz",
            "t-1",
            "\x1b",
            "title",
            "a b",
            "KEY_A",
            "OSC_A",
            "C:/Users",
        ] {
            assert!(!out.contains(marker), "leaked {marker}: {out}");
        }
        assert!(out.contains("Bearer [REDACTED]"));
        assert!(out.contains("__lockbay_preview_token=[REDACTED]"));
        assert!(out.contains("access_token=[REDACTED]"));
        assert!(out.contains("ticket=[REDACTED]"));
        assert!(out.contains("[REDACTED]"));
        assert_eq!(
            redact_text(r#"{"token":"secret-v","text":"Bearer s2"}"#),
            r#"{"token":"[REDACTED]","text":"Bearer [REDACTED]"}"#
        );
    }

    #[test]
    fn strips_c1_and_non_ascii_whitespace_without_panicking() {
        let raw = "\u{0080}ctrl\u{009b}31m\u{3000}ok";
        let out = redact_text(raw);
        assert!(!out.contains('\u{0080}'));
        assert!(!out.contains('\u{009b}'));
        assert!(out.contains("ok"));
    }
}
