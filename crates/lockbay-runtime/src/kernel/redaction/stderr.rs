use super::stream::{MAX_STDERR_CAPTURE, MAX_STDERR_SUMMARY, StreamRedactor, floor_char_boundary};

pub(crate) struct StderrSummary {
    pub category: &'static str,
    pub truncated: bool,
    pub summary: String,
}

pub(crate) struct StderrCapture {
    redactor: StreamRedactor,
    text: String,
    truncated: bool,
}

impl StderrCapture {
    pub(crate) fn new() -> Self {
        Self {
            redactor: StreamRedactor::new(),
            text: String::new(),
            truncated: false,
        }
    }

    pub(crate) fn push(&mut self, chunk: &str) {
        let safe = self.redactor.push(chunk);
        self.append_safe(&safe);
    }

    fn append_safe(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        if self.redactor.take_truncated() {
            self.truncated = true;
        }
        if self.text.len() >= MAX_STDERR_CAPTURE {
            self.truncated = true;
            return;
        }
        let remaining = MAX_STDERR_CAPTURE - self.text.len();
        if text.len() > remaining {
            self.truncated = true;
            let end = floor_char_boundary(text, remaining);
            self.text.push_str(&text[..end]);
        } else {
            self.text.push_str(text);
        }
    }

    /// Default-safe stderr summary: fixed category digest only; never echoes raw diagnostics or paths.
    pub(crate) fn summary(&mut self) -> Option<StderrSummary> {
        let tail = self.redactor.finish();
        self.append_safe(&tail);
        if self.redactor.take_truncated() {
            self.truncated = true;
        }
        let lower = self.text.to_ascii_lowercase();
        if self.text.trim().is_empty() {
            return None;
        }
        let category = classify_stderr(&lower);
        let (summary, clipped) = clip_chars(safe_template(category), MAX_STDERR_SUMMARY);
        Some(StderrSummary {
            category,
            truncated: self.truncated || clipped,
            summary,
        })
    }
}

fn safe_template(category: &str) -> &'static str {
    match category {
        "rate_limit" => "rate limit detected; stderr details suppressed [REDACTED]",
        "auth" => "authentication or unauthorized failure; stderr details suppressed [REDACTED]",
        "permission" => "permission denied; stderr details suppressed [REDACTED]",
        "not_found" => "resource not found; stderr details suppressed [REDACTED]",
        "crash" => "process crash or exception; stderr details suppressed [REDACTED]",
        "protocol" => "protocol or parse error; stderr details suppressed [REDACTED]",
        _ => "stderr output suppressed; details redacted [REDACTED]",
    }
}

fn clip_chars(raw: &str, max_chars: usize) -> (String, bool) {
    let mut out = String::new();
    for (idx, ch) in raw.chars().enumerate() {
        if idx >= max_chars {
            return (out, true);
        }
        out.push(ch);
    }
    (out, false)
}

fn classify_stderr(lower: &str) -> &'static str {
    if lower.contains("rate limit") || lower.contains("429") || lower.contains("quota") {
        "rate_limit"
    } else if lower.contains("unauthorized")
        || lower.contains("401")
        || lower.contains("api key")
        || lower.contains("authentication")
    {
        "auth"
    } else if lower.contains("permission denied")
        || lower.contains("forbidden")
        || lower.contains("403")
        || lower.contains("access denied")
    {
        "permission"
    } else if lower.contains("not found") || lower.contains("404") || lower.contains("no such file")
    {
        "not_found"
    } else if lower.contains("panic")
        || lower.contains("traceback")
        || lower.contains("exception")
        || lower.contains("segmentation")
    {
        "crash"
    } else if lower.contains("invalid json")
        || lower.contains("parse error")
        || lower.contains("protocol")
    {
        "protocol"
    } else {
        "unknown"
    }
}
