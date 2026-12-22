use super::{ProcessLogLimits, TRUNCATED_MARKER, is_reparse, log_io};
use crate::artifacts::{ArtifactError as E, Result};
use crate::kernel::redaction::redact_text;
use std::{fs, io, path::Path};

fn is_secret_key(key: &str) -> bool {
    const KEYS: &[&str] = &[
        "access_token",
        "refresh_token",
        "api_key",
        "api-key",
        "apikey",
        "password",
        "passwd",
        "ticket",
        "ws_ticket",
        "secret",
        "token",
        "authorization",
        "client_secret",
        "credential",
        "anthropic_auth_token",
        "openai_api_key",
        "gemini_api_key",
        "aws_secret_access_key",
        "__lockbay_preview_token",
        "__harness_preview_token",
        "__harness_preview_auth",
    ];
    KEYS.iter().any(|known| key.eq_ignore_ascii_case(known))
}

fn redact_json_strings(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(text) => *text = redact_text(text),
        serde_json::Value::Array(items) => items.iter_mut().for_each(redact_json_strings),
        serde_json::Value::Object(map) => {
            for (key, item) in map.iter_mut() {
                if is_secret_key(key)
                    && let serde_json::Value::String(text) = item
                {
                    *text = "[REDACTED]".to_owned();
                } else {
                    redact_json_strings(item);
                }
            }
        }
        _ => {}
    }
}

fn redact_log_line(line: &str) -> String {
    let (body, ending) = match line.strip_suffix('\n') {
        Some(rest) => (rest.strip_suffix('\r').unwrap_or(rest), "\n"),
        None => (line, ""),
    };
    if let Ok(mut value) = serde_json::from_str::<serde_json::Value>(body)
        && matches!(
            value,
            serde_json::Value::Object(_)
                | serde_json::Value::Array(_)
                | serde_json::Value::String(_)
        )
    {
        redact_json_strings(&mut value);
        return format!("{}{}", value, ending);
    }
    redact_text(line)
}

pub(super) fn redact_log_text(text: &str) -> String {
    text.split_inclusive('\n').map(redact_log_line).collect()
}

fn open_log_read(path: &Path) -> io::Result<fs::File> {
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.share_mode(0x1 | 0x2 | 0x4);
    }
    opts.open(path)
}

/// 读取日志并对每行做结构保真脱敏，避免扁平正则跨 JSON 语法边界破坏键值对。
pub(super) fn read_log_content(
    path: &Path,
    limits: &ProcessLogLimits,
) -> Result<Option<(String, bool)>> {
    use std::io::{Read, Seek, SeekFrom};
    let meta = match log_io::retry(|| fs::symlink_metadata(path)) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(E::Io(err)),
        Ok(meta) => meta,
    };
    if meta.is_symlink() || is_reparse(&meta) || !meta.is_file() {
        return Err(E::Forbidden("unsafe process log path".into()));
    }
    if meta
        .modified()
        .ok()
        .and_then(|at| at.elapsed().ok())
        .is_some_and(|age| age > limits.ttl)
    {
        let _ = log_io::retry(|| fs::remove_file(path));
        return Ok(None);
    }
    let file_len = usize::try_from(meta.len()).unwrap_or(usize::MAX);
    let read_len = file_len.min(limits.read_limit_bytes);
    let offset = (file_len - read_len) as u64;
    let buf = log_io::retry(|| -> io::Result<Vec<u8>> {
        let mut file = open_log_read(path)?;
        if offset > 0 {
            file.seek(SeekFrom::Start(offset))?;
        }
        let mut out = Vec::with_capacity(read_len);
        file.take(read_len as u64).read_to_end(&mut out)?;
        Ok(out)
    })
    .map_err(E::Io)?;
    let skip = buf
        .iter()
        .position(|byte| byte & 0xC0 != 0x80)
        .unwrap_or(buf.len());
    let mut truncated = file_len > read_len;
    let mut content = String::from_utf8_lossy(&buf[skip..]).into_owned();
    if file_len <= read_len
        && let Some(rest) = content.strip_prefix(TRUNCATED_MARKER)
    {
        truncated = true;
        content = rest.to_owned();
    }
    Ok(Some((redact_log_text(&content), truncated)))
}
