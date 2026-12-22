#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ValueKind {
    AuthScheme,
    Bearer,
    Keyword,
    Token,
    Quoted { quote: char, preserve: bool },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum ScanState {
    #[default]
    Normal,
    Waiting(ValueKind),
    InValue(ValueKind),
}

pub(super) enum Match {
    None,
    Hold,
    Emit {
        len: usize,
        next: ScanState,
        literal: Option<&'static str>,
    },
}

const BEARER: &str = "bearer";
const KEYWORDS: &[&str] = &[
    "__harness_preview_auth",
    "__harness_preview_token",
    "__lockbay_preview_token",
    "access_token",
    "anthropic_auth_token",
    "api_key",
    "api-key",
    "apikey",
    "authorization",
    "aws_secret_access_key",
    "client_secret",
    "credential",
    "gemini_api_key",
    "openai_api_key",
    "passwd",
    "password",
    "refresh_token",
    "secret",
    "ticket",
    "token",
    "ws_ticket",
];
const TOKEN_PREFIXES: &[&str] = &[
    "github_pat_",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "lbp_",
    "sk-",
];
const JSON_KEYS: &[&str] = &[
    "access_token",
    "api_key",
    "api-key",
    "apikey",
    "authorization",
    "client_secret",
    "passwd",
    "password",
    "refresh_token",
    "secret",
    "ticket",
    "token",
    "ws_ticket",
];

pub(super) fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn starts_ignore_case(hay: &str, needle: &str) -> bool {
    hay.len() >= needle.len()
        && hay.as_bytes()[..needle.len()].eq_ignore_ascii_case(needle.as_bytes())
}

fn is_partial_of(hay: &str, needle: &str) -> bool {
    hay.len() < needle.len() && needle.as_bytes()[..hay.len()].eq_ignore_ascii_case(hay.as_bytes())
}

fn match_bearer(rest: &str) -> Option<Match> {
    if starts_ignore_case(rest, BEARER) {
        let after = &rest[BEARER.len()..];
        if after.is_empty() {
            return Some(Match::Hold);
        }
        let ws = after.len() - after.trim_start_matches(char::is_whitespace).len();
        if ws == 0 {
            return Some(Match::None);
        }
        return Some(Match::Emit {
            len: BEARER.len() + ws,
            next: ScanState::Waiting(ValueKind::Bearer),
            literal: None,
        });
    }
    is_partial_of(rest, BEARER).then_some(Match::Hold)
}

fn match_keyword(rest: &str) -> Option<Match> {
    let mut partial = false;
    for kw in KEYWORDS {
        if rest.len() < kw.len() {
            partial |= is_partial_of(rest, kw);
            continue;
        }
        if !starts_ignore_case(rest, kw) {
            continue;
        }
        let after = &rest[kw.len()..];
        let Some(first) = after.chars().next() else {
            partial = true;
            continue;
        };
        if is_word_char(first) || first == '-' {
            continue;
        }
        let spaces = after.len() - after.trim_start_matches(char::is_whitespace).len();
        let after_sp = &after[spaces..];
        let Some(sep) = after_sp.chars().next() else {
            partial = true;
            continue;
        };
        if sep != ':' && sep != '=' {
            continue;
        }
        let after_sep = &after_sp[sep.len_utf8()..];
        let sep_spaces = after_sep.len() - after_sep.trim_start_matches(char::is_whitespace).len();
        let next = if *kw == "authorization" {
            ScanState::Waiting(ValueKind::AuthScheme)
        } else {
            ScanState::Waiting(ValueKind::Keyword)
        };
        return Some(Match::Emit {
            len: kw.len() + spaces + sep.len_utf8() + sep_spaces,
            next,
            literal: None,
        });
    }
    partial.then_some(Match::Hold)
}

fn match_token_prefix(rest: &str) -> Option<Match> {
    let mut partial = false;
    for tok in TOKEN_PREFIXES {
        if rest.len() < tok.len() {
            partial |= is_partial_of(rest, tok);
            continue;
        }
        if starts_ignore_case(rest, tok) {
            return Some(Match::Emit {
                len: tok.len(),
                next: ScanState::InValue(ValueKind::Token),
                literal: Some("[REDACTED]"),
            });
        }
    }
    partial.then_some(Match::Hold)
}

fn match_json(rest: &str) -> Option<Match> {
    let body = rest.strip_prefix('"')?;
    let Some(close) = body.find('"') else {
        let hold = JSON_KEYS
            .iter()
            .any(|key| is_partial_of(body, key) || body.eq_ignore_ascii_case(key));
        return hold.then_some(Match::Hold);
    };
    let key = &body[..close];
    if !JSON_KEYS
        .iter()
        .any(|known| key.eq_ignore_ascii_case(known))
    {
        return None;
    }
    let mut idx = 1 + close + 1;
    let after = &rest[idx..];
    idx += after.len() - after.trim_start_matches(char::is_whitespace).len();
    if idx >= rest.len() {
        return Some(Match::Hold);
    }
    if rest.as_bytes()[idx] != b':' {
        return None;
    }
    let after_colon = &rest[idx + 1..];
    idx += 1 + after_colon.len() - after_colon.trim_start_matches(char::is_whitespace).len();
    if idx >= rest.len() {
        return Some(Match::Hold);
    }
    if rest.as_bytes()[idx] != b'"' {
        return None;
    }
    Some(Match::Emit {
        len: idx + 1,
        next: ScanState::Waiting(ValueKind::Quoted {
            quote: '"',
            preserve: true,
        }),
        literal: None,
    })
}

pub(super) fn match_introducer(rest: &str) -> Match {
    match_bearer(rest)
        .or_else(|| match_json(rest))
        .or_else(|| match_keyword(rest))
        .or_else(|| match_token_prefix(rest))
        .unwrap_or(Match::None)
}
