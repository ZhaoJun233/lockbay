mod client;
mod goal;
mod kernel;
mod kernel_p2;
mod kernel_p2b;
mod panic_hook;

use clap::{Parser, Subcommand};
use client::{
    DESKTOP_CLIENT_HEADER, http_agent, origin, resolve_data_dir, resolve_token, write_json,
};
use std::{
    env,
    error::Error,
    path::{Path, PathBuf},
};

#[derive(Parser)]
#[command(version, about = "Inspect the local Lockbay runtime")]
struct Options {
    /// 覆盖 LOCKBAY_API_URL（回退 HARNESS_API_URL）。
    #[arg(long, global = true)]
    api_url: Option<String>,
    /// 指定读取 daemon.token 的数据目录（优先 LOCKBAY_TOKEN）。
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Health,
    Workspaces,
    Discover,
    Goal(goal::GoalArgs),
    Kernel(kernel::KernelArgs),
}

fn main() -> Result<(), Box<dyn Error>> {
    let opts = match Options::try_parse() {
        Ok(opts) => opts,
        Err(error)
            if matches!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) =>
        {
            error.exit()
        }
        Err(_) => {
            eprintln!("Invalid usage. Run lockbay --help.");
            std::process::exit(2);
        }
    };
    panic_hook::install(resolve_data_dir(opts.data_dir.as_deref()).as_deref());
    let discovery = matches!(opts.command, Command::Discover);
    match run(opts) {
        Err(_) if discovery => Err("personal discovery failed".into()),
        result => result,
    }
}

fn run(opts: Options) -> Result<(), Box<dyn Error>> {
    let raw = opts
        .api_url
        .or_else(|| env::var("LOCKBAY_API_URL").ok())
        .or_else(|| env::var("HARNESS_API_URL").ok())
        .unwrap_or_else(|| "http://127.0.0.1:18420".into());
    let base = origin(&raw)?;
    let data_dir = opts.data_dir;
    let command = opts.command;
    // Kernel subcommands must dispatch before any desktop token resolution (both env and file).
    match command {
        Command::Kernel(args) => kernel::run(&base, args),
        other => run_authed(&base, data_dir.as_deref(), other),
    }
}

fn run_authed(base: &str, data_dir: Option<&Path>, command: Command) -> Result<(), Box<dyn Error>> {
    let token = resolve_token(data_dir);
    let route = match command {
        Command::Goal(args) => return goal::run(base, token.as_deref(), args),
        Command::Kernel(_) => unreachable!(),
        Command::Health => "health",
        Command::Workspaces => "workspaces",
        Command::Discover if token.is_none() => return Err("missing token".into()),
        Command::Discover => "agents/discover",
    };
    let is_discover = route == "agents/discover";
    let mut request = http_agent()
        .get(format!("{base}/api/{route}"))
        .header("X-Lockbay-Client", DESKTOP_CLIENT_HEADER);
    if let Some(bearer) = token {
        request = request.header("Authorization", format!("Bearer {bearer}"));
    }
    let mut response = request.call()?;
    if !response.status().is_success() || is_discover && response.status().as_u16() != 200 {
        return Err(format!("daemon returned {}", response.status()).into());
    }
    let bytes = response
        .body_mut()
        .with_config()
        .limit(1024 * 1024)
        .read_to_vec()?;
    let payload: serde_json::Value = if is_discover {
        discovery(&bytes)?
    } else {
        serde_json::from_slice(&bytes)?
    };
    write_json(&payload)
}

#[derive(serde::Deserialize)]
#[serde(transparent)]
struct Object<T: serde::de::DeserializeOwned>(#[serde(deserialize_with = "object")] T);

fn object<'de, T: serde::de::DeserializeOwned, Decoder: serde::Deserializer<'de>>(
    decoder: Decoder,
) -> Result<T, Decoder::Error> {
    struct MapOnly<T>(std::marker::PhantomData<T>);
    impl<'de, T: serde::de::DeserializeOwned> serde::de::Visitor<'de> for MapOnly<T> {
        type Value = T;
        fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            fmt.write_str("object")
        }
        fn visit_map<Map: serde::de::MapAccess<'de>>(self, map: Map) -> Result<T, Map::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    decoder.deserialize_map(MapOnly(std::marker::PhantomData))
}

fn discovery(bytes: &[u8]) -> Result<serde_json::Value, Box<dyn Error>> {
    #[derive(serde::Deserialize, serde::Serialize)]
    #[serde(deny_unknown_fields)]
    struct Entry {
        id: String,
        preset_id: String,
        source: String,
        available: bool,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct List {
        agents: Vec<Object<Entry>>,
    }
    let Object(list): Object<List> = serde_json::from_slice(bytes)?;
    let agents: Vec<_> = list.agents.into_iter().map(|entry| entry.0).collect();
    if !agents.windows(2).all(|pair| pair[0].id < pair[1].id) {
        return Err("invalid order".into());
    }
    let mut builtins = std::collections::BTreeMap::new();
    let mut ids = std::collections::BTreeSet::new();
    for agent in &agents {
        if !matches!(agent.preset_id.as_str(), "claude" | "codex" | "gemini")
            || !ids.insert(agent.id.to_ascii_lowercase())
            || agent.id.parse::<lockbay_core::SafeId>().is_err()
        {
            return Err("invalid agent".into());
        }
        match agent.source.as_str() {
            "builtin" if agent.id == agent.preset_id => {
                builtins.insert(&agent.id, agent.available);
            }
            "profile" if !matches!(agent.id.to_ascii_lowercase().as_str(), "shell" | "custom") => {}
            _ => return Err("invalid source".into()),
        }
    }
    if builtins.len() != 3
        || agents.len() > 67
        || agents
            .iter()
            .any(|agent| builtins.get(&agent.preset_id) != Some(&agent.available))
    {
        return Err("invalid profiles".into());
    }
    Ok(serde_json::json!({"agents":agents}))
}
