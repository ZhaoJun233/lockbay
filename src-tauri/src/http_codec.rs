use crate::ownership::OwnershipProof;

const MAX_HEAD: usize = 1024;
pub(super) const MAX_BODY: usize = 512;

#[derive(Debug)]
pub(super) enum FetchError {
    Unreachable,
    Invalid(String),
}

pub(super) fn bad(msg: &str) -> FetchError {
    FetchError::Invalid(msg.into())
}

/// 仅以无凭据 GET 获取实例归属挑战，绝不附带 Bearer 或 Authorization 头。
pub(super) fn challenge_request(port: u16) -> String {
    format!("GET /api/internal/ownership-challenge HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n")
}

pub(super) fn shutdown_request(port: u16, proof: &OwnershipProof, parent_pid: u32) -> String {
    let body = format!(
        "lockbay-shutdown-v2 {} {} {}",
        parent_pid, proof.instance_id, proof.shutdown_secret
    );
    format!("POST /api/internal/managed-shutdown HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
}

pub(super) fn parse_reply(buf: &[u8]) -> Result<Option<(u16, String)>, FetchError> {
    let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        return if buf.len() > MAX_HEAD {
            Err(bad("响应头超限"))
        } else {
            Ok(None)
        };
    };
    if pos > MAX_HEAD {
        return Err(bad("响应头超限"));
    }
    let head = std::str::from_utf8(&buf[..pos]).map_err(|_| bad("响应头非 UTF-8"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or_else(|| bad("HTTP 状态行非法"))?;
    let rest = status_line
        .strip_prefix("HTTP/1.1 ")
        .ok_or_else(|| bad("HTTP 状态行非法"))?;
    if rest.len() < 3 || rest.as_bytes().get(3).is_some_and(|b| *b != b' ') {
        return Err(bad("HTTP 状态行非法"));
    }
    let code = rest[..3]
        .parse::<u16>()
        .ok()
        .filter(|c| (100..=599).contains(c))
        .ok_or_else(|| bad("HTTP 状态行非法"))?;
    let mut length: Option<usize> = None;
    for line in lines {
        let (name, value) = line.split_once(':').ok_or_else(|| bad("HTTP 响应头非法"))?;
        let name = name.trim().to_ascii_lowercase();
        if name == "transfer-encoding" {
            return Err(bad("不支持分块传输响应"));
        }
        if name == "content-length" {
            let n: usize = value
                .trim()
                .parse()
                .map_err(|_| bad("Content-Length 非法"))?;
            if n > MAX_BODY || length.replace(n).is_some() {
                return Err(bad("Content-Length 非法或超限"));
            }
        }
    }
    let end = pos + 4 + length.ok_or_else(|| bad("缺少 Content-Length"))?;
    if buf.len() < end {
        return Ok(None);
    }
    if buf.len() > end {
        return Err(bad("HTTP 响应存在尾随数据"));
    }
    let body = std::str::from_utf8(&buf[pos + 4..end]).map_err(|_| bad("响应体非 UTF-8"))?;
    Ok(Some((code, body.to_owned())))
}
