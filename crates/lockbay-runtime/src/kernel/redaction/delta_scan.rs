use super::delta_rules::{Match, ScanState, ValueKind, is_word_char, match_introducer};
use super::text::{is_unquoted_terminator, redact_text};
use std::mem;

const AUTH_SCHEMES: &[&str] = &[
    "apikey",
    "aws4-hmac-sha256",
    "basic",
    "bearer",
    "digest",
    "key",
    "negotiate",
    "ntlm",
    "oauth",
    "token",
];

fn is_auth_scheme(token: &str) -> bool {
    AUTH_SCHEMES
        .iter()
        .any(|scheme| token.eq_ignore_ascii_case(scheme))
}

fn is_scheme_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')
}

/// Streaming credential redactor with minimal introducer tail buffering.
#[derive(Default)]
pub(super) struct Scanner {
    pending: String,
    scheme: String,
    state: ScanState,
    prev_word: bool,
    escaped: bool,
}

impl Scanner {
    pub(super) fn push(&mut self, chunk: &str) -> String {
        if chunk.is_empty() {
            return String::new();
        }
        let had_pending = !self.pending.is_empty();
        let combined = if had_pending {
            let mut joined = mem::take(&mut self.pending);
            joined.push_str(chunk);
            joined
        } else {
            chunk.to_owned()
        };
        let mut out = String::new();
        let mut i = 0usize;
        let mut at_boundary = had_pending || !self.prev_word;
        while i < combined.len() {
            match self.state {
                ScanState::Waiting(kind) => {
                    let rest = &combined[i..];
                    let ch = rest.chars().next().unwrap_or('\0');
                    let clen = ch.len_utf8();
                    match kind {
                        ValueKind::Quoted { quote, preserve } => {
                            if ch == quote {
                                out.push_str("[REDACTED]");
                                if preserve {
                                    out.push(quote);
                                }
                                self.state = ScanState::Normal;
                                self.prev_word = false;
                                at_boundary = true;
                                self.escaped = false;
                            } else {
                                out.push_str("[REDACTED]");
                                self.state = ScanState::InValue(kind);
                                self.escaped = ch == '\\';
                            }
                            i += clen;
                        }
                        ValueKind::AuthScheme => {
                            if self.scheme.is_empty() && !is_scheme_char(ch) {
                                if ch.is_whitespace() {
                                    out.push(ch);
                                    self.prev_word = false;
                                    at_boundary = true;
                                    i += clen;
                                } else {
                                    self.state = ScanState::Waiting(ValueKind::Keyword);
                                    at_boundary = true;
                                    continue;
                                }
                            } else if is_scheme_char(ch) {
                                self.scheme.push(ch);
                                i += clen;
                            } else {
                                let scheme = mem::take(&mut self.scheme);
                                let known = is_auth_scheme(&scheme);
                                out.push_str(if known { &scheme } else { "[REDACTED]" });
                                self.prev_word = false;
                                at_boundary = true;
                                self.state = if known && ch.is_whitespace() {
                                    ScanState::Waiting(ValueKind::Keyword)
                                } else {
                                    ScanState::Normal
                                };
                                out.push(ch);
                                i += clen;
                            }
                        }
                        ValueKind::Token | ValueKind::Bearer | ValueKind::Keyword => {
                            if ch.is_whitespace() {
                                out.push(ch);
                                i += clen;
                                self.prev_word = false;
                                at_boundary = true;
                            } else if ch == '"' || ch == '\'' {
                                out.push_str("[REDACTED]");
                                self.escaped = false;
                                self.state = ScanState::InValue(ValueKind::Quoted {
                                    quote: ch,
                                    preserve: false,
                                });
                                i += clen;
                            } else if rest.starts_with("[REDACTED]") || rest.starts_with("[PATH]") {
                                let marker = if rest.starts_with("[REDACTED]") {
                                    "[REDACTED]"
                                } else {
                                    "[PATH]"
                                };
                                out.push_str(marker);
                                i += marker.len();
                                self.state = ScanState::InValue(kind);
                            } else if is_unquoted_terminator(kind, ch) {
                                out.push(ch);
                                self.state = ScanState::Normal;
                                self.prev_word = is_word_char(ch);
                                at_boundary = !self.prev_word;
                                i += clen;
                            } else {
                                out.push_str("[REDACTED]");
                                self.state = ScanState::InValue(kind);
                                i += clen;
                            }
                        }
                    }
                }
                ScanState::InValue(kind) => {
                    let ch = combined[i..].chars().next().unwrap_or('\0');
                    let clen = ch.len_utf8();
                    if let ValueKind::Quoted { quote, .. } = kind {
                        if self.escaped {
                            self.escaped = false;
                            i += clen;
                            continue;
                        }
                        if ch == '\\' {
                            self.escaped = true;
                            i += clen;
                            continue;
                        }
                        if ch != quote {
                            i += clen;
                            continue;
                        }
                    } else if !is_unquoted_terminator(kind, ch) {
                        i += clen;
                        continue;
                    }
                    let preserve = match kind {
                        ValueKind::Bearer
                        | ValueKind::Keyword
                        | ValueKind::Token
                        | ValueKind::AuthScheme => true,
                        ValueKind::Quoted { preserve, .. } => preserve,
                    };
                    if preserve {
                        out.push(ch);
                    }
                    self.state = ScanState::Normal;
                    self.escaped = false;
                    self.prev_word = is_word_char(ch);
                    at_boundary = !self.prev_word;
                    i += clen;
                }
                ScanState::Normal => {
                    let rest = &combined[i..];
                    if at_boundary {
                        match match_introducer(rest) {
                            Match::Hold => {
                                self.pending = rest.to_owned();
                                return redact_text(&out);
                            }
                            Match::Emit { len, next, literal } => {
                                if let Some(text) = literal {
                                    out.push_str(text);
                                } else {
                                    out.push_str(&rest[..len]);
                                }
                                self.state = next;
                                self.prev_word = false;
                                at_boundary = true;
                                i += len;
                                continue;
                            }
                            Match::None => {}
                        }
                    }
                    let ch = rest.chars().next().unwrap_or('\0');
                    out.push(ch);
                    self.prev_word = is_word_char(ch);
                    at_boundary = !self.prev_word;
                    i += ch.len_utf8();
                }
            }
        }
        redact_text(&out)
    }

    pub(super) fn flush_pending(&mut self) -> String {
        if self.pending.is_empty() {
            return String::new();
        }
        let pending = mem::take(&mut self.pending);
        self.prev_word = pending.chars().last().is_some_and(is_word_char);
        redact_text(&pending)
    }

    pub(super) fn finish(&mut self) -> String {
        let mut out = self.flush_pending();
        if !self.scheme.is_empty() {
            self.scheme.clear();
            out.push_str("[REDACTED]");
        }
        self.state = ScanState::Normal;
        self.prev_word = false;
        self.escaped = false;
        out
    }

    pub(super) fn reset(&mut self) {
        self.pending.clear();
        self.scheme.clear();
        self.state = ScanState::Normal;
        self.prev_word = false;
        self.escaped = false;
    }
}
