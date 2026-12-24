use crate::client::{
    KERNEL_CLIENT_HEADER, http_agent, http_agent_timeout, read_json_body, write_json,
};
use clap::Args;
use lockbay_core::ProcessId;
use serde_json::{Value, json};
use std::{error::Error, time::Duration};

#[derive(Args)]
pub(crate) struct SpawnChildArgs {
    #[arg(long)]
    prompt: String,
    #[arg(long)]
    preset: Option<String>,
    #[arg(long)]
    model: Option<String>,
    #[arg(long)]
    reasoning_effort: Option<String>,
    #[arg(long)]
    custom_cmd: Option<String>,
    #[arg(long)]
    summary_context: Option<String>,
}

#[derive(Args)]
pub(crate) struct AwaitArgs {
    #[arg(long = "process", required = true)]
    processes: Vec<String>,
    #[arg(long)]
    timeout_ms: Option<u64>,
}

#[derive(Args)]
pub(crate) struct AskArgs {
    #[arg(long)]
    question: String,
    #[arg(long)]
    escalate: bool,
}

#[derive(Args)]
pub(crate) struct ReplyArgs {
    #[arg(long)]
    ask_id: String,
    #[arg(long)]
    answer: Option<String>,
    #[arg(long)]
    escalate: bool,
}

fn spawn_body(args: SpawnChildArgs) -> Value {
    let mut body = json!({ "prompt": args.prompt });
    if let Some(obj) = body.as_object_mut() {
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
        if let Some(v) = args.summary_context {
            obj.insert("summary_context".into(), Value::String(v));
        }
    }
    body
}

pub(crate) fn post_spawn(
    base: &str,
    proc_id: &ProcessId,
    auth: &str,
    endpoint: &str,
    args: SpawnChildArgs,
) -> Result<(), Box<dyn Error>> {
    let raw = serde_json::to_vec(&spawn_body(args))?;
    let resp = http_agent()
        .post(format!("{base}/api/kernel/processes/{proc_id}/{endpoint}"))
        .header("X-Lockbay-Client", KERNEL_CLIENT_HEADER)
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .send(raw.as_slice())?;
    write_json(&read_json_body(resp)?)
}

pub(crate) fn run_await(
    base: &str,
    proc_id: &ProcessId,
    auth: &str,
    args: AwaitArgs,
) -> Result<(), Box<dyn Error>> {
    let mut validated = Vec::with_capacity(args.processes.len());
    for raw in args.processes {
        let parsed: ProcessId = raw.trim().parse()?;
        validated.push(parsed.to_string());
    }
    let mut body = json!({ "process_ids": validated });
    if let Some(ms) = args.timeout_ms
        && let Some(obj) = body.as_object_mut()
    {
        obj.insert("timeout_ms".into(), json!(ms));
    }
    let http_wait_secs = args.timeout_ms.unwrap_or(30_000).div_ceil(1000).min(300) + 15;
    let raw = serde_json::to_vec(&body)?;
    let resp = http_agent_timeout(Duration::from_secs(http_wait_secs))
        .post(format!("{base}/api/kernel/processes/{proc_id}/await"))
        .header("X-Lockbay-Client", KERNEL_CLIENT_HEADER)
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .send(raw.as_slice())?;
    write_json(&read_json_body(resp)?)
}

pub(crate) fn run_ask(
    base: &str,
    proc_id: &ProcessId,
    auth: &str,
    args: AskArgs,
) -> Result<(), Box<dyn Error>> {
    let raw = serde_json::to_vec(&json!({
        "question": args.question,
        "escalate_to_user": args.escalate,
    }))?;
    let resp = http_agent()
        .post(format!("{base}/api/kernel/processes/{proc_id}/ask"))
        .header("X-Lockbay-Client", KERNEL_CLIENT_HEADER)
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .send(raw.as_slice())?;
    write_json(&read_json_body(resp)?)
}

pub(crate) fn run_reply(
    base: &str,
    proc_id: &ProcessId,
    auth: &str,
    args: ReplyArgs,
) -> Result<(), Box<dyn Error>> {
    let mut body = json!({
        "ask_id": args.ask_id,
        "escalate_to_user": args.escalate,
    });
    if let Some(ans) = args.answer
        && let Some(obj) = body.as_object_mut()
    {
        obj.insert("answer".into(), Value::String(ans));
    }
    let raw = serde_json::to_vec(&body)?;
    let resp = http_agent()
        .post(format!("{base}/api/kernel/processes/{proc_id}/reply"))
        .header("X-Lockbay-Client", KERNEL_CLIENT_HEADER)
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .send(raw.as_slice())?;
    write_json(&read_json_body(resp)?)
}
