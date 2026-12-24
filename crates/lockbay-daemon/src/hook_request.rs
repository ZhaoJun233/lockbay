use crate::security::ApiError;
use axum::http::StatusCode;
use lockbay_core::{ProcessId, SafeId};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::fmt;

const MAX_ID_LEN: usize = 128;
const MAX_COMMAND_LEN: usize = 64 * 1024;
const MAX_CWD_LEN: usize = 4096;
const FIELDS: &[&str] = &["workspace_id", "process_id", "command", "cwd"];

#[derive(Debug)]
pub(super) struct KernelPolicyRequest {
    pub(super) workspace_id: String,
    pub(super) process_id: ProcessId,
    pub(super) command: String,
    pub(super) cwd: String,
}

struct RawKernelPolicy {
    workspace_id: String,
    process_id: String,
    command: String,
    cwd: String,
}

/// 手写 MapAccess：未知字段、重复 JSON 键与缺失字段均显式报错，绝不静默覆盖后值。
impl<'de> Deserialize<'de> for RawKernelPolicy {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RawVisitor;
        impl<'de> Visitor<'de> for RawVisitor {
            type Value = RawKernelPolicy;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object with exactly workspace_id, process_id, command, cwd")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut workspace_id: Option<String> = None;
                let mut process_id: Option<String> = None;
                let mut command: Option<String> = None;
                let mut cwd: Option<String> = None;
                while let Some(key) = map.next_key::<String>()? {
                    let slot = match key.as_str() {
                        "workspace_id" => &mut workspace_id,
                        "process_id" => &mut process_id,
                        "command" => &mut command,
                        "cwd" => &mut cwd,
                        other => return Err(de::Error::unknown_field(other, FIELDS)),
                    };
                    if slot.is_some() {
                        return Err(de::Error::custom(format!("duplicate field `{key}`")));
                    }
                    *slot = Some(map.next_value::<String>()?);
                }
                Ok(RawKernelPolicy {
                    workspace_id: workspace_id
                        .ok_or_else(|| de::Error::missing_field("workspace_id"))?,
                    process_id: process_id.ok_or_else(|| de::Error::missing_field("process_id"))?,
                    command: command.ok_or_else(|| de::Error::missing_field("command"))?,
                    cwd: cwd.ok_or_else(|| de::Error::missing_field("cwd"))?,
                })
            }
        }
        deserializer.deserialize_map(RawVisitor)
    }
}

fn bad(message: impl Into<String>) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, message)
}

fn bounded(field: &str, value: String, max: usize) -> Result<String, ApiError> {
    if value.trim().is_empty() {
        return Err(bad(format!(
            "body.{field}: Value must not be empty or whitespace-only"
        )));
    }
    if value.len() > max {
        return Err(bad(format!(
            "body.{field}: String should have at most {max} bytes"
        )));
    }
    Ok(value)
}

pub(super) fn parse_kernel_policy(bytes: &[u8]) -> Result<KernelPolicyRequest, ApiError> {
    if bytes.is_empty() {
        return Err(bad("body: Invalid request payload"));
    }
    let raw: RawKernelPolicy =
        serde_json::from_slice(bytes).map_err(|err| bad(format!("body: {err}")))?;
    let workspace_id = bounded("workspace_id", raw.workspace_id, MAX_ID_LEN)?;
    let ws: SafeId = workspace_id
        .parse()
        .map_err(|err| bad(format!("body.workspace_id: {err}")))?;
    let process_id = bounded("process_id", raw.process_id, MAX_ID_LEN)?;
    let process_id: ProcessId = process_id
        .parse()
        .map_err(|err| bad(format!("body.process_id: {err}")))?;
    let command = bounded("command", raw.command, MAX_COMMAND_LEN)?;
    let cwd = bounded("cwd", raw.cwd, MAX_CWD_LEN)?;
    Ok(KernelPolicyRequest {
        workspace_id: ws.to_string(),
        process_id,
        command,
        cwd,
    })
}
