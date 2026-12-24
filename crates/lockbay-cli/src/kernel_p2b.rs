use crate::client::{
    KERNEL_CLIENT_HEADER, http_agent, http_agent_timeout, read_json_body, write_json,
};
use clap::Args;
use lockbay_core::ProcessId;
use serde_json::{Value, json};
use std::{error::Error, time::Duration};

#[derive(Args)]
pub(crate) struct ReviewArgs {
    #[arg(long)]
    target: Option<String>,
    #[arg(long)]
    verify_cmd: Option<String>,
    #[arg(long)]
    preset: Option<String>,
    #[arg(long)]
    model: Option<String>,
    #[arg(long)]
    reasoning_effort: Option<String>,
    #[arg(long)]
    custom_cmd: Option<String>,
}

#[derive(Args)]
pub(crate) struct VerdictArgs {
    #[arg(long)]
    status: String,
    #[arg(long)]
    summary: String,
    #[arg(long)]
    target: Option<String>,
    #[arg(long)]
    findings_json: Option<String>,
    #[arg(long)]
    snapshot_commit: Option<String>,
}

#[derive(Args)]
pub(crate) struct MergeArgs {
    #[arg(long)]
    worker: String,
}

pub(crate) fn run_review(
    base: &str,
    proc_id: &ProcessId,
    auth: &str,
    args: ReviewArgs,
) -> Result<(), Box<dyn Error>> {
    let mut body = json!({});
    if let Some(obj) = body.as_object_mut() {
        if let Some(t) = args.target {
            let trimmed = t.trim();
            if !trimmed.eq_ignore_ascii_case("goal") {
                let parsed: ProcessId = trimmed.parse()?;
                obj.insert(
                    "target_process_id".into(),
                    Value::String(parsed.to_string()),
                );
            }
        }
        if let Some(v) = args.verify_cmd {
            obj.insert("verify_cmd".into(), Value::String(v));
        }
        if let Some(v) = args.preset {
            obj.insert("preset_id".into(), Value::String(v));
        }
        if let Some(v) = args.model {
            obj.insert("model_name".into(), Value::String(v));
        }
        if let Some(v) = args.reasoning_effort {
            obj.insert("reasoning_effort".into(), Value::String(v));
        }
        if let Some(v) = args.custom_cmd {
            obj.insert("custom_cmd".into(), Value::String(v));
        }
    }
    let raw = serde_json::to_vec(&body)?;
    let resp = http_agent_timeout(Duration::from_secs(60))
        .post(format!("{base}/api/kernel/processes/{proc_id}/review"))
        .header("X-Lockbay-Client", KERNEL_CLIENT_HEADER)
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .send(raw.as_slice())?;
    write_json(&read_json_body(resp)?)
}

pub(crate) fn run_verdict(
    base: &str,
    proc_id: &ProcessId,
    auth: &str,
    args: VerdictArgs,
) -> Result<(), Box<dyn Error>> {
    let findings: Value = match args.findings_json {
        Some(raw) => serde_json::from_str(&raw)?,
        None => json!([]),
    };
    if !findings.is_array() {
        return Err("--findings-json must be a JSON array".into());
    }
    let mut body = json!({
        "status": args.status,
        "summary": args.summary,
        "findings": findings,
    });
    if let Some(obj) = body.as_object_mut() {
        if let Some(t) = args.target {
            let parsed: ProcessId = t.trim().parse()?;
            obj.insert(
                "target_process_id".into(),
                Value::String(parsed.to_string()),
            );
        }
        if let Some(sha) = args.snapshot_commit {
            obj.insert("snapshot_commit".into(), Value::String(sha));
        }
    }
    let raw = serde_json::to_vec(&body)?;
    let resp = http_agent()
        .post(format!("{base}/api/kernel/processes/{proc_id}/verdict"))
        .header("X-Lockbay-Client", KERNEL_CLIENT_HEADER)
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .send(raw.as_slice())?;
    write_json(&read_json_body(resp)?)
}

pub(crate) fn run_merge(
    base: &str,
    proc_id: &ProcessId,
    auth: &str,
    args: MergeArgs,
) -> Result<(), Box<dyn Error>> {
    let worker_id: ProcessId = args.worker.trim().parse()?;
    let raw = serde_json::to_vec(&json!({ "worker_process_id": worker_id.to_string() }))?;
    let resp = http_agent_timeout(Duration::from_secs(60))
        .post(format!("{base}/api/kernel/processes/{proc_id}/merge"))
        .header("X-Lockbay-Client", KERNEL_CLIENT_HEADER)
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .send(raw.as_slice())?;
    write_json(&read_json_body(resp)?)
}
