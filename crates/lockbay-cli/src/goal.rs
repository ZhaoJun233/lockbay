use crate::client::{DESKTOP_CLIENT_HEADER, http_agent, read_json_body, write_json};
use clap::{Args, Subcommand};
use lockbay_core::{GoalId, SafeId};
use serde_json::{Value, json};
use std::error::Error;

#[derive(Args)]
pub(crate) struct GoalArgs {
    #[command(subcommand)]
    action: GoalAction,
}

#[derive(Subcommand)]
enum GoalAction {
    Create(CreateGoalArgs),
    List {
        #[arg(long)]
        workspace: String,
    },
    Message {
        #[arg(long)]
        workspace: String,
        #[arg(long)]
        goal: String,
        #[arg(long)]
        content: String,
    },
    Cancel {
        #[arg(long)]
        workspace: String,
        #[arg(long)]
        goal: String,
    },
}

#[derive(Args)]
struct CreateGoalArgs {
    #[arg(long)]
    workspace: String,
    #[arg(long)]
    title: String,
    #[arg(long)]
    prompt: String,
    #[arg(long, default_value = "claude")]
    preset: String,
    #[arg(long)]
    model: Option<String>,
    #[arg(long)]
    reasoning_effort: Option<String>,
    #[arg(long, default_value = "auto")]
    permission: String,
    #[arg(long, default_value = "worktree")]
    isolation: String,
    #[arg(long = "reference-dir")]
    reference_dirs: Vec<String>,
    #[arg(long)]
    custom_cmd: Option<String>,
    #[arg(long)]
    max_turns: Option<u32>,
    #[arg(long)]
    context_threshold_pct: Option<u8>,
}

pub(crate) fn run(base: &str, token: Option<&str>, args: GoalArgs) -> Result<(), Box<dyn Error>> {
    let bearer = token.ok_or("missing desktop daemon token")?;
    let agent = http_agent();
    let auth = format!("Bearer {bearer}");
    let response = match args.action {
        GoalAction::Create(cmd) => {
            let ws: SafeId = cmd.workspace.parse()?;
            let mut body = json!({
                "title": cmd.title,
                "prompt": cmd.prompt,
                "preset_id": cmd.preset,
                "permission_mode": cmd.permission,
                "isolation_mode": cmd.isolation,
                "reference_dirs": cmd.reference_dirs,
            });
            if let Some(obj) = body.as_object_mut() {
                if let Some(v) = cmd.model {
                    obj.insert("model_name".into(), Value::String(v));
                }
                if let Some(v) = cmd.reasoning_effort {
                    obj.insert("reasoning_effort".into(), Value::String(v));
                }
                if let Some(v) = cmd.custom_cmd {
                    obj.insert("custom_cmd".into(), Value::String(v));
                }
                if let Some(v) = cmd.max_turns {
                    obj.insert("max_turns".into(), json!(v));
                }
                if let Some(v) = cmd.context_threshold_pct {
                    obj.insert("context_threshold_pct".into(), json!(v));
                }
            }
            let raw = serde_json::to_vec(&body)?;
            agent
                .post(format!("{base}/api/workspaces/{ws}/goals"))
                .header("X-Lockbay-Client", DESKTOP_CLIENT_HEADER)
                .header("Authorization", &auth)
                .header("Content-Type", "application/json")
                .send(raw.as_slice())?
        }
        GoalAction::List { workspace } => {
            let ws: SafeId = workspace.parse()?;
            agent
                .get(format!("{base}/api/workspaces/{ws}/goals"))
                .header("X-Lockbay-Client", DESKTOP_CLIENT_HEADER)
                .header("Authorization", &auth)
                .call()?
        }
        GoalAction::Message {
            workspace,
            goal,
            content,
        } => {
            let ws: SafeId = workspace.parse()?;
            let gid: GoalId = goal.parse()?;
            let raw = serde_json::to_vec(&json!({ "content": content }))?;
            agent
                .post(format!("{base}/api/workspaces/{ws}/goals/{gid}/message"))
                .header("X-Lockbay-Client", DESKTOP_CLIENT_HEADER)
                .header("Authorization", &auth)
                .header("Content-Type", "application/json")
                .send(raw.as_slice())?
        }
        GoalAction::Cancel { workspace, goal } => {
            let ws: SafeId = workspace.parse()?;
            let gid: GoalId = goal.parse()?;
            agent
                .post(format!("{base}/api/workspaces/{ws}/goals/{gid}/cancel"))
                .header("X-Lockbay-Client", DESKTOP_CLIENT_HEADER)
                .header("Authorization", &auth)
                .send(&[][..])?
        }
    };
    let payload = read_json_body(response)?;
    write_json(&payload)
}
