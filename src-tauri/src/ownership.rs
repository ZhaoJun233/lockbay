/// 私有归属记录 `<data_dir>/daemon.ownership`（含仅落盘的 shutdown_secret）。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct OwnershipProof {
    pub(super) instance_id: String,
    pub(super) challenge: String,
    pub(super) shutdown_secret: String,
    pub(super) pid: u32,
    pub(super) parent_pid: Option<u32>,
}

/// 无凭据挑战响应（绝不含 shutdown_secret）。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct OwnershipChallenge {
    pub(super) instance_id: String,
    pub(super) challenge: String,
    pub(super) pid: u32,
    pub(super) parent_pid: Option<u32>,
}

pub(super) fn parse_daemon_token(raw: &str) -> Option<String> {
    let token = raw.trim();
    (!token.is_empty() && token.chars().all(|ch| ch.is_ascii_hexdigit())).then(|| token.to_owned())
}

fn parse_hex(raw: &str) -> bool {
    (16..=128).contains(&raw.len()) && raw.bytes().all(|b| b.is_ascii_hexdigit())
}

fn parse_pid(raw: &str, label: &str) -> Result<u32, String> {
    raw.parse::<u32>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| format!("归属记录{label}非法"))
}

fn parse_parent(raw: &str) -> Result<Option<u32>, String> {
    if raw == "none" {
        Ok(None)
    } else {
        parse_pid(raw, "父 PID").map(Some)
    }
}

pub(super) fn parse_ownership(raw: &str) -> Result<OwnershipProof, String> {
    let p: Vec<&str> = raw.split_whitespace().collect();
    if p.len() != 6
        || p[0] != "lockbay-ownership-v2"
        || !parse_hex(p[1])
        || !parse_hex(p[2])
        || !parse_hex(p[3])
    {
        return Err("归属记录协议版本或标识非法".into());
    }
    Ok(OwnershipProof {
        instance_id: p[1].into(),
        challenge: p[2].into(),
        shutdown_secret: p[3].into(),
        pid: parse_pid(p[4], " PID")?,
        parent_pid: parse_parent(p[5])?,
    })
}

pub(super) fn parse_challenge(raw: &str) -> Result<OwnershipChallenge, String> {
    let p: Vec<&str> = raw.split_whitespace().collect();
    if p.len() != 5 || p[0] != "lockbay-challenge-v2" || !parse_hex(p[1]) || !parse_hex(p[2]) {
        return Err("归属挑战协议版本或标识非法".into());
    }
    Ok(OwnershipChallenge {
        instance_id: p[1].into(),
        challenge: p[2].into(),
        pid: parse_pid(p[3], " PID")?,
        parent_pid: parse_parent(p[4])?,
    })
}

/// 比对挑战与私有记录的四项公开归属字段；绝不涉及也不回传 shutdown_secret。
pub(super) fn verify_challenge(
    response: &OwnershipChallenge,
    record: &OwnershipProof,
    parent_pid: Option<u32>,
    child_pid: Option<u32>,
) -> Result<(), String> {
    if response.instance_id != record.instance_id
        || response.challenge != record.challenge
        || response.pid != record.pid
        || response.parent_pid != record.parent_pid
    {
        return Err("后端归属挑战与私有记录不一致".into());
    }
    match (parent_pid, child_pid) {
        (Some(parent), Some(child))
            if (response.parent_pid, response.pid) == (Some(parent), child) =>
        {
            Ok(())
        }
        (None, None) if response.parent_pid.is_none() => Ok(()),
        (Some(_), _) => Err("自启后端 PID 或父 PID 与预期不符".into()),
        _ => Err("后端端口已被其他桌面实例占用".into()),
    }
}
