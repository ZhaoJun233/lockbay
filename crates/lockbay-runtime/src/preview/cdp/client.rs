use super::{Capture, Target, discover};
use CdpReason::*;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{collections::HashMap, io};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

macro_rules! labels {
    ($name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(super) enum $name { $($variant),+ }
        impl $name {
            pub(super) fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }
        }
    };
}
labels!(CdpStage {
    Queue => "queue", BrowserStart => "browser_start", DevtoolsPort => "devtools_port",
    JsonList => "json_list", Handshake => "ws_handshake", Setup => "setup",
    PageLoad => "page_load", Screenshot => "screenshot",
});
labels!(CdpReason {
    Unavailable => "unavailable", Closed => "closed", Reserved => "reserved", Io => "io",
    BrowserExited => "browser_exited", DevtoolsPortInvalid => "devtools_port_invalid",
    Timeout => "timeout", Connection => "connection", HttpStatus => "http_status",
    HttpBusy => "http_busy", InvalidBody => "invalid_body", InvalidJson => "invalid_json",
    JsonListNoPageTarget => "json_list_no_page_target", InvalidDebuggerUrl => "invalid_debugger_url",
    Protocol => "protocol", Command => "command", Navigation => "navigation",
    InvalidClip => "invalid_clip", InvalidPng => "invalid_png",
});
#[derive(Debug, Clone, Copy)]
pub(super) struct CdpError {
    pub(super) stage: CdpStage,
    pub(super) reason: CdpReason,
    pub(super) os_error: Option<i32>,
    pub(super) exit_code: Option<i32>,
}
impl CdpStage {
    pub(super) fn error(self, reason: CdpReason) -> CdpError {
        CdpError {
            stage: self,
            reason,
            os_error: None,
            exit_code: None,
        }
    }
    pub(super) fn io(self, e: io::Error) -> CdpError {
        CdpError {
            os_error: e.raw_os_error(),
            ..self.error(Io)
        }
    }
}
pub(super) type R<T> = Result<T, CdpError>;
pub(super) struct Cdp {
    ws: discover::Socket,
    pub(super) stage: CdpStage,
    ids: u64,
    target: Target,
    pub(super) loaded: bool,
    pub(super) capture: Capture,
    urls: HashMap<String, String>,
    children: HashMap<u64, (String, bool)>,
}
impl Cdp {
    pub(super) async fn connect(port: u16, target: Target, total_deadline: Instant) -> R<Self> {
        let ws = discover::connect_page(port, total_deadline).await?;
        Ok(Self {
            ws,
            stage: CdpStage::Setup,
            ids: 0,
            target,
            loaded: false,
            capture: Capture {
                status: "captured",
                ..Default::default()
            },
            urls: Default::default(),
            children: Default::default(),
        })
    }
    async fn send(&mut self, method: &str, params: Value, sid: Option<&str>) -> R<u64> {
        self.ids += 1;
        let mut o = json!({"id":self.ids,"method":method,"params":params});
        if let Some(s) = sid {
            o["sessionId"] = json!(s);
        }
        self.ws
            .send(Message::Text(o.to_string().into()))
            .await
            .map_err(|_| self.stage.error(Connection))?;
        Ok(self.ids)
    }
    pub(super) async fn call(&mut self, m: &str, params: Value) -> R<Value> {
        let id = self.send(m, params, None).await?;
        loop {
            let msg = self.next().await?;
            if msg["id"] == id {
                if msg.get("error").is_some() {
                    return Err(self.stage.error(Command));
                }
                return Ok(msg["result"].clone());
            }
        }
    }
    pub(super) async fn next(&mut self) -> R<Value> {
        let msg = loop {
            match self
                .ws
                .next()
                .await
                .transpose()
                .map_err(|_| self.stage.error(Connection))?
            {
                Some(Message::Text(v)) => {
                    break serde_json::from_str::<Value>(&v)
                        .map_err(|_| self.stage.error(InvalidJson))?;
                }
                None | Some(Message::Close(_)) => return Err(self.stage.error(Closed)),
                _ => (),
            }
        };
        let p = &msg["params"];
        let sid = msg["sessionId"].as_str();
        if let Some((child, resume)) = msg["id"].as_u64().and_then(|id| self.children.remove(&id)) {
            if msg.get("error").is_some() {
                return Err(self.stage.error(Command));
            }
            if resume {
                self.send("Runtime.runIfWaitingForDebugger", json!({}), Some(&child))
                    .await?;
            }
        }
        match msg["method"].as_str().unwrap_or("") {
            "Fetch.requestPaused" => {
                let s = p["request"]["url"].as_str().unwrap_or("");
                let id = &p["requestId"];
                if s == "about:blank"
                    || s.starts_with("data:")
                    || Target::parse(s).is_ok_and(|t| t.origin == self.target.origin)
                {
                    self.send("Fetch.continueRequest", json!({"requestId":id}), sid)
                        .await?;
                } else {
                    self.send(
                        "Fetch.failRequest",
                        json!({"requestId":id,"errorReason":"BlockedByClient"}),
                        sid,
                    )
                    .await?;
                }
            }
            "Target.attachedToTarget" => {
                let s = p["sessionId"]
                    .as_str()
                    .ok_or_else(|| self.stage.error(Protocol))?;
                let id = self
                    .send(
                        "Fetch.enable",
                        json!({"patterns":[{"urlPattern":"*"}]}),
                        Some(s),
                    )
                    .await?;
                self.children.insert(
                    id,
                    (s.into(), p["waitingForDebugger"].as_bool() == Some(true)),
                );
            }
            "Page.loadEventFired" if sid.is_none() => self.loaded = true,
            "Runtime.consoleAPICalled" if self.capture.console.len() < 20 => {
                let level = p["type"].as_str().unwrap_or("");
                if matches!(level, "warning" | "error") {
                    let text = p["args"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|v| v["value"].as_str().or(v["description"].as_str()))
                        .collect::<Vec<_>>()
                        .join(" ");
                    self.capture
                        .console
                        .push(limit(format!("[{level}] {text}")));
                }
            }
            "Runtime.exceptionThrown" if self.capture.console.len() < 20 => {
                let d = &p["exceptionDetails"];
                let text = d["exception"]["description"]
                    .as_str()
                    .or(d["text"].as_str())
                    .unwrap_or("");
                self.capture
                    .console
                    .push(limit(format!("[exception] {text}")));
            }
            "Network.requestWillBeSent" if self.urls.len() < 500 => {
                if let (Some(id), Some(url)) =
                    (p["requestId"].as_str(), p["request"]["url"].as_str())
                {
                    self.urls.insert(id.into(), limit(url.to_string()));
                }
            }
            "Network.loadingFailed" if self.capture.network.len() < 20 => {
                let t = p["type"].as_str().unwrap_or("Other");
                let reason = p["errorText"].as_str().unwrap_or("net::ERR_FAILED");
                let url = self
                    .urls
                    .remove(p["requestId"].as_str().unwrap_or(""))
                    .map(|s| format!("{s}: "))
                    .unwrap_or_default();
                self.capture
                    .network
                    .push(limit(format!("[{t}] {url}{reason}")));
            }
            _ => (),
        }
        Ok(msg)
    }
}
fn limit(s: String) -> String {
    s.chars().take(512).collect()
}
