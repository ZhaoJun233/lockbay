use super::client::{
    CdpError,
    CdpReason::*,
    CdpStage::{self, *},
    R,
};
use axum::{
    body::{Body, to_bytes},
    http::StatusCode,
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use serde_json::Value;
use std::{
    error::Error,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    time::{Instant, sleep_until, timeout_at},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Error as WsError, error::ProtocolError, protocol::WebSocketConfig},
};
use url::Url;

pub(super) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(super) async fn connect_page(port: u16, total_deadline: Instant) -> R<Socket> {
    let discover_deadline = (Instant::now() + Duration::from_secs(4)).min(total_deadline);
    let mut last = JsonList.error(Timeout);
    loop {
        let now = Instant::now();
        let attempt_limit =
            Duration::from_secs(1).min(discover_deadline.saturating_duration_since(now));
        if attempt_limit.is_zero() {
            return Err(last);
        }
        let mut stage = JsonList;
        match timeout_at(now + attempt_limit, attempt(port, &mut stage)).await {
            Ok(Ok(ws)) => return Ok(ws),
            Ok(Err(e)) if matches!(e.reason, Connection | HttpBusy | JsonListNoPageTarget) => {
                last = e
            }
            Ok(Err(e)) => return Err(e),
            Err(_) if attempt_limit < Duration::from_secs(1) && last.reason != Timeout => {
                return Err(last);
            }
            Err(_) => last = stage.error(Timeout),
        }
        sleep_until(discover_deadline.min(Instant::now() + Duration::from_millis(80))).await;
    }
}

fn status_error(stage: CdpStage, status: StatusCode) -> CdpError {
    stage.error(if matches!(status.as_u16(), 429 | 503) {
        HttpBusy
    } else {
        HttpStatus
    })
}
fn transport(stage: CdpStage, mut source: &(dyn Error + 'static)) -> CdpError {
    loop {
        if let Some(e) = source.downcast_ref::<io::Error>() {
            let mut error = stage.error(match e.kind() {
                ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::UnexpectedEof
                | ErrorKind::TimedOut => Connection,
                _ => Io,
            });
            error.os_error = e.raw_os_error();
            return error;
        }
        if source
            .downcast_ref::<hyper::Error>()
            .is_some_and(|e| e.is_incomplete_message() || e.is_closed())
        {
            return stage.error(Connection);
        }
        let Some(next) = source.source() else {
            return stage.error(Protocol);
        };
        source = next;
    }
}
async fn attempt(port: u16, stage: &mut CdpStage) -> R<Socket> {
    let client: Client<HttpConnector, Body> = Client::builder(TokioExecutor::new()).build_http();
    let uri = format!("http://127.0.0.1:{port}/json/list")
        .parse()
        .map_err(|_| JsonList.error(Protocol))?;
    let response = client.get(uri).await.map_err(|e| transport(JsonList, &e))?;
    if !response.status().is_success() {
        return Err(status_error(JsonList, response.status()));
    }
    let data = to_bytes(Body::new(response.into_body()), 256 * 1024)
        .await
        .map_err(|e| {
            let error = transport(JsonList, &e);
            if error.reason == Protocol {
                JsonList.error(InvalidBody)
            } else {
                error
            }
        })?;
    let pages: Vec<Value> =
        serde_json::from_slice(&data).map_err(|_| JsonList.error(InvalidJson))?;
    let raw = debugger_url(&pages, port)?;
    *stage = Handshake;
    let config = WebSocketConfig::default().max_message_size(Some(16 * 1024 * 1024));
    connect_async_with_config(raw, Some(config), false)
        .await
        .map(|(ws, _)| ws)
        .map_err(|e| match e {
            WsError::Http(response) => status_error(Handshake, response.status()),
            WsError::Protocol(ProtocolError::HandshakeIncomplete) | WsError::ConnectionClosed => {
                Handshake.error(Connection)
            }
            _ => transport(Handshake, &e),
        })
}
fn debugger_url(pages: &[Value], port: u16) -> R<&str> {
    let mut selected = None;
    for page in pages.iter().filter(|p| p["type"] == "page") {
        let raw = match &page["webSocketDebuggerUrl"] {
            Value::Null => continue,
            Value::String(s) if s.is_empty() => continue,
            Value::String(s) => s.as_str(),
            _ => return Err(JsonList.error(InvalidDebuggerUrl)),
        };
        if !raw.starts_with(&format!("ws://127.0.0.1:{port}/devtools/page/"))
            || !Url::parse(raw).is_ok_and(|u| {
                u.scheme() == "ws"
                    && u.host_str() == Some("127.0.0.1")
                    && u.port() == Some(port)
                    && u.username().is_empty()
                    && u.password().is_none()
                    && u.path().starts_with("/devtools/page/")
            })
        {
            return Err(JsonList.error(InvalidDebuggerUrl));
        }
        selected.get_or_insert(raw);
    }
    selected.ok_or_else(|| JsonList.error(JsonListNoPageTarget))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::preview::{
        cdp::{client::Cdp, degraded},
        target::Target,
    };
    use serde_json::json;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    type TestResult = Result<(), Box<dyn Error>>;
    async fn listener() -> io::Result<(TcpListener, u16)> {
        let l = TcpListener::bind("127.0.0.1:0").await?;
        let port = l.local_addr()?.port();
        Ok((l, port))
    }
    async fn request(l: &TcpListener, path: &str) -> io::Result<TcpStream> {
        let mut stream = BufReader::new(l.accept().await?.0);
        let mut line = String::new();
        stream.read_line(&mut line).await?;
        assert!(line.starts_with(&format!("GET {path} ")));
        while line != "\r\n" {
            line.clear();
            assert!(stream.read_line(&mut line).await? > 0);
        }
        Ok(stream.into_inner())
    }
    async fn reply(l: &TcpListener, status: u16, body: &str) -> io::Result<()> {
        let mut stream = request(l, "/json/list").await?;
        let response = format!(
            "HTTP/1.1 {status} Mock\r\nContent-Length: {}\r\nConnection: close\r\nLocation: /redirect\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await
    }
    fn page(port: u16) -> Value {
        json!({"type":"page","webSocketDebuggerUrl":format!("ws://127.0.0.1:{port}/devtools/page/id")})
    }
    #[tokio::test]
    async fn retries_busy_missing_and_interrupted_handshake_from_list() -> TestResult {
        let (l, port) = listener().await?;
        let server = async {
            for (status, body) in [
                (429, ""),
                (503, ""),
                (200, "[]"),
                (200, r#"[{"type":"page"}]"#),
                (200, r#"[{"type":"page","webSocketDebuggerUrl":""}]"#),
            ] {
                reply(&l, status, body).await?;
            }
            let pages = json!([page(port)]).to_string();
            reply(&l, 200, &pages).await?;
            drop(request(&l, "/devtools/page/id").await?);
            reply(&l, 200, &pages).await?;
            tokio_tungstenite::accept_async(l.accept().await?.0).await
        };
        let (client, server) = tokio::time::timeout(Duration::from_secs(6), async {
            tokio::join!(
                connect_page(port, Instant::now() + Duration::from_secs(10)),
                server
            )
        })
        .await?;
        let _ws = server?;
        assert!(client.is_ok());
        Ok(())
    }
    #[tokio::test]
    async fn rejects_fatal_responses_once_and_redacts_capture() -> TestResult {
        let (l, port) = listener().await?;
        let (user, user_port) = listener().await?;
        let secret = "fake-token-117";
        let target = Target::parse(&format!(
            "http://127.0.0.1:{user_port}/?access_token={secret}"
        ))?;
        let mixed = json!([page(port),{"type":"page","webSocketDebuggerUrl":format!("ws://user:{secret}@127.0.0.1:{port}/devtools/page/C:/private") }]);
        for (status, body, reason) in [
            (302, String::new(), HttpStatus),
            (404, String::new(), HttpStatus),
            (500, String::new(), HttpStatus),
            (200, "C:/private fake-token-117".into(), InvalidJson),
            (200, " ".repeat(256 * 1024 + 1), InvalidBody),
            (200, mixed.to_string(), InvalidDebuggerUrl),
        ] {
            let start = Instant::now();
            let client = Cdp::connect(port, target.clone(), start + Duration::from_secs(5));
            let server = async {
                reply(&l, status, &body).await?;
                l.accept().await
            };
            let error = tokio::select! {
                r=client=>r.err().ok_or("unexpected successful connection")?,
                r=server=>{ r?; panic!("unexpected retry or redirect"); }
            };
            assert_eq!(error.stage, JsonList);
            assert_eq!(error.reason, reason);
            let capture = degraded(error, start);
            assert_eq!(capture.status, "failed");
            let warning = capture.warning.ok_or("missing warning")?;
            assert!(warning.contains("stage=json_list"));
            assert!(
                !warning.contains(secret)
                    && !warning.contains("private")
                    && !warning.contains("127.0.0.1")
            );
        }
        drop(user);
        Ok(())
    }
    #[tokio::test]
    async fn one_second_attempt_includes_ws_and_rediscovery() -> TestResult {
        let (l, port) = listener().await?;
        let start = Instant::now();
        let server = async {
            reply(&l, 200, &json!([page(port)]).to_string()).await?;
            let _stalled = request(&l, "/devtools/page/id").await?;
            reply(&l, 404, "").await
        };
        let (result, served) = tokio::time::timeout(Duration::from_secs(6), async {
            tokio::join!(connect_page(port, start + Duration::from_secs(10)), server)
        })
        .await?;
        served?;
        assert_eq!(result.err().map(|e| e.reason), Some(HttpStatus));
        assert!(start.elapsed() >= Duration::from_secs(1));
        Ok(())
    }
    #[tokio::test]
    async fn four_second_discovery_budget_and_shorter_total_preserve_reason() -> TestResult {
        for (budget, expected) in [(10000, 4000), (350, 350)] {
            let (l, port) = listener().await?;
            let start = Instant::now();
            let server = async {
                loop {
                    if let Err(e) = reply(&l, 200, "[]").await {
                        break e;
                    }
                }
            };
            let error = tokio::select! {
                result=connect_page(port,start+Duration::from_millis(budget))=>result.err().ok_or("unexpected page")?,
                e=server=>return Err(e.into()),
                _=tokio::time::sleep(Duration::from_millis(expected+1500))=>panic!("deadline missed"),
            };
            assert!(start.elapsed() >= Duration::from_millis(expected));
            assert_eq!(error.reason, JsonListNoPageTarget);
        }
        Ok(())
    }
}
