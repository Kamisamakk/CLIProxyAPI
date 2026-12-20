//! Fixed-destination Codex transport. Only setup errors can fall back to HTTP.
use crate::config::{Account, Config};
use bytes::Bytes;
use futures_util::{FutureExt, SinkExt, StreamExt};
use http::{HeaderMap, HeaderValue};
use serde_json::Value;
use std::{pin::Pin, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{
        self,
        client::IntoClientRequest,
        protocol::{Message, WebSocketConfig},
    },
};

pub type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
pub const LIMIT: usize = 64 * 1024 * 1024;
#[cfg(not(feature = "mock"))]
const DEST: &str = "chatgpt.com:443";
#[cfg(not(feature = "mock"))]
const WSS: &str = "wss://chatgpt.com/backend-api/codex/responses";
const HTTPS: &str = "https://chatgpt.com/backend-api/codex/responses";

#[derive(Debug)]
pub enum Setup {
    Auth,
    Http,
    Unavailable,
}
pub fn http_client(config: &Config) -> Result<reqwest::Client, &'static str> {
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(20))
        .pool_idle_timeout(Duration::from_secs(45));
    if let Some(proxy) = &config.proxy {
        builder = builder
            .proxy(reqwest::Proxy::https(format!("http://{proxy}")).map_err(|_| "invalid proxy")?);
    }
    builder.build().map_err(|_| "client initialization failed")
}

fn headers(account: &Account, cache: &str) -> Result<HeaderMap, Setup> {
    let mut h = HeaderMap::new();
    for (name, value) in [
        ("chatgpt-account-id", account.account.as_str()),
        ("session_id", cache),
        ("conversation_id", cache),
        ("originator", "workbuddy_rs"),
        (
            "user-agent",
            concat!("WorkBuddy-RS/", env!("CARGO_PKG_VERSION")),
        ),
    ] {
        h.insert(
            name,
            HeaderValue::from_str(value).map_err(|_| Setup::Unavailable)?,
        );
    }
    let mut bearer =
        HeaderValue::from_str(&format!("Bearer {}", account.token)).map_err(|_| Setup::Auth)?;
    bearer.set_sensitive(true);
    h.insert("authorization", bearer);
    Ok(h)
}

async fn dial(config: &Config, account: &Account, cache: &str) -> Result<Socket, Setup> {
    #[cfg(feature = "mock")]
    let (url, target) = (
        config.mock.as_str(),
        config
            .mock
            .parse::<http::Uri>()
            .ok()
            .and_then(|x| x.authority().map(ToString::to_string))
            .ok_or(Setup::Unavailable)?,
    );
    #[cfg(not(feature = "mock"))]
    let (url, target) = (WSS, DEST.to_owned());
    let addr = config.proxy.as_deref().unwrap_or(&target);
    let mut stream = TcpStream::connect(addr).await.map_err(|_| Setup::Http)?;
    let _ = stream.set_nodelay(true);
    if config.proxy.is_some() {
        stream
            .write_all(format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n").as_bytes())
            .await
            .map_err(|_| Setup::Http)?;
        let mut response = Vec::with_capacity(256);
        while !response.ends_with(b"\r\n\r\n") {
            if response.len() > 16384 {
                return Err(Setup::Unavailable);
            }
            response.push(stream.read_u8().await.map_err(|_| Setup::Http)?);
        }
        let status = response.split(|b| *b == b' ').nth(1);
        if status != Some(&b"200"[..]) {
            return Err(Setup::Unavailable);
        }
    }
    let mut req = url.into_client_request().map_err(|_| Setup::Unavailable)?;
    req.headers_mut().extend(headers(account, cache)?);
    req.headers_mut().insert(
        "openai-beta",
        HeaderValue::from_static("responses_websockets=2026-02-06"),
    );
    let cfg = WebSocketConfig::default()
        .max_message_size(Some(LIMIT))
        .max_frame_size(Some(LIMIT))
        .read_buffer_size(32768)
        .write_buffer_size(16384);
    let (ws, _) = tokio_tungstenite::client_async_tls_with_config(req, stream, Some(cfg), None)
        .await
        .map_err(|e| match e {
            tungstenite::Error::Http(r) => match r.status().as_u16() {
                401 => Setup::Auth,
                400 | 404 | 405 | 426 | 501 | 502 | 503 | 504 => Setup::Http,
                _ => Setup::Unavailable,
            },
            tungstenite::Error::Io(_) => Setup::Http,
            _ => Setup::Unavailable,
        })?;
    Ok(ws)
}
pub async fn connect(config: &Config, a: &Account, key: &str) -> Result<Socket, Setup> {
    tokio::time::timeout(Duration::from_secs(25), dial(config, a, key))
        .await
        .unwrap_or(Err(Setup::Http))
}

// Retire an idle connection with unresolved data. It must never donate a
// previous turn's output to a new request. No background generation or ping.
pub fn reusable(socket: &mut Socket) -> bool {
    for _ in 0..8 {
        match socket.next().now_or_never() {
            None => return true,
            Some(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
            Some(Some(Ok(Message::Text(b))))
                if b.len() < 32768
                    && serde_json::from_str::<Value>(&b)
                        .is_ok_and(|v| v["type"] == "codex.rate_limits") =>
            {
                continue;
            }
            _ => return false,
        }
    }
    false
}
type Body = Pin<Box<dyn futures_util::Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;
pub enum Upstream {
    Ws(Box<Socket>),
    Http {
        body: Body,
        pending: Vec<u8>,
        offset: usize,
    },
}
impl Upstream {
    pub async fn send(mut socket: Socket, wire: &Value) -> Result<(Self, usize), &'static str> {
        let b = serde_json::to_string(wire).map_err(|_| "invalid_request")?;
        if b.len() > LIMIT {
            return Err("request_too_large");
        }
        let size = b.len();
        let deadline = Duration::from_secs(15.max(size.div_ceil(128 << 10) as u64));
        tokio::time::timeout(deadline, socket.send(Message::Text(b.into())))
            .await
            .map_err(|_| "websocket_write_uncertain")?
            .map_err(|_| "websocket_write_uncertain")?;
        Ok((Self::Ws(Box::new(socket)), size))
    }

    pub async fn http(
        client: &reqwest::Client,
        account: &Account,
        key: &str,
        mut wire: Value,
    ) -> Result<Self, &'static str> {
        // Never send test credentials or traffic outside the loopback test origin.
        if cfg!(feature = "mock") {
            return Err("mock_dial_failed");
        }
        let map = wire.as_object_mut().ok_or("invalid_request")?;
        map.remove("type");
        if map.contains_key("previous_response_id") {
            return Err("http_requires_full_history");
        }
        let submission = client
            .post(HTTPS)
            .headers(headers(account, key).map_err(|_| "invalid_headers")?)
            .header("accept", "text/event-stream")
            .json(&wire)
            .send();
        let r = tokio::time::timeout(Duration::from_secs(300), submission)
            .await
            .map_err(|_| "http_write_uncertain")?
            .map_err(|_| "http_write_uncertain")?;
        if !r.status().is_success() {
            return Err("upstream_http_rejected");
        }
        Ok(Self::Http {
            body: Box::pin(r.bytes_stream()),
            pending: Vec::with_capacity(16384),
            offset: 0,
        })
    }

    pub async fn next_frame(&mut self) -> Result<String, &'static str> {
        loop {
            match self {
                Self::Ws(socket) => match socket.next().await {
                    Some(Ok(Message::Text(frame))) => return Ok(frame.to_string()),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    _ => return Err("websocket_closed_or_invalid"),
                },
                Self::Http {
                    body,
                    pending,
                    offset,
                } => {
                    if let Some(n) = pending[*offset..].iter().position(|x| *x == b'\n') {
                        let end = *offset + n;
                        let row = &pending[*offset..end];
                        *offset = end + 1;
                        if !row.starts_with(b"data:") {
                            continue;
                        }
                        let s = std::str::from_utf8(&row[5..])
                            .map_err(|_| "invalid_response")?
                            .trim();
                        if s.is_empty() {
                            continue;
                        }
                        if s == "[DONE]" {
                            return Err("missing_terminal");
                        }
                        return Ok(s.to_owned());
                    }
                    if *offset > 0 {
                        pending.drain(..*offset);
                        *offset = 0;
                    }
                    match body.next().await {
                        Some(Ok(chunk)) if pending.len() + chunk.len() <= LIMIT => {
                            pending.extend_from_slice(&chunk)
                        }
                        _ => return Err("http_truncated_or_oversized"),
                    }
                }
            }
        }
    }
}
