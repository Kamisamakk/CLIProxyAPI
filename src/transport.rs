//! Fixed-destination Codex transport. Only setup errors can fall back to HTTP.
use crate::config::{Account, Config};
use bytes::Bytes;
use futures_util::{FutureExt, SinkExt, StreamExt};
use http::{HeaderMap, HeaderValue};
use serde_json::Value;
use std::{
    pin::Pin,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};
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

// Routing state has exactly the lifetime of one verified tool chain.
// A used socket never returns to Standby, even if no content was received.
pub struct Socket {
    inner: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pub turn_state: Option<String>,
}

pub const TURN_STATE: &str = "x-codex-turn-state";
pub fn checked_state(s: &str) -> Option<String> {
    (!s.is_empty() && s.len() <= 8192 && s.bytes().all(|b| b.is_ascii_graphic() || b == b' '))
        .then(|| s.to_owned())
}
fn route_hint(model: &str) -> Result<HeaderValue, Setup> {
    if !crate::config::MODELS.contains(&model) {
        return Err(Setup::Unavailable);
    }
    HeaderValue::from_str(&format!("model={model};tier=default")).map_err(|_| Setup::Unavailable)
}
pub const LIMIT: usize = 64 * 1024 * 1024;
const SETUP_BUDGET: Duration = Duration::from_secs(25);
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

fn headers(account: &Account, cache: Option<&str>) -> Result<HeaderMap, Setup> {
    let mut h = HeaderMap::new();
    for (name, value) in [
        ("chatgpt-account-id", account.account.as_str()),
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
    if let Some(key) = cache {
        let id = HeaderValue::from_str(key).map_err(|_| Setup::Unavailable)?;
        h.insert("session_id", id.clone());
        h.insert("conversation_id", id);
    }
    let mut bearer =
        HeaderValue::from_str(&format!("Bearer {}", account.token)).map_err(|_| Setup::Auth)?;
    bearer.set_sensitive(true);
    h.insert("authorization", bearer);
    Ok(h)
}

async fn dial(
    config: &Config,
    account: &Account,
    cache: Option<&str>,
    model: &str,
) -> Result<Socket, Setup> {
    let start = Instant::now();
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
    let tunnel_ms = start.elapsed().as_millis();
    let mut req = url.into_client_request().map_err(|_| Setup::Unavailable)?;
    req.headers_mut().extend(headers(account, cache)?);
    req.headers_mut()
        .insert("x-codex-routing-hint", route_hint(model)?);
    req.headers_mut().insert(
        "x-responsesapi-include-timing-metrics",
        HeaderValue::from_static("true"),
    );
    req.headers_mut().insert(
        "openai-beta",
        HeaderValue::from_static("responses_websockets=2026-02-06"),
    );
    let cfg = WebSocketConfig::default()
        .max_message_size(Some(LIMIT))
        .max_frame_size(Some(LIMIT))
        .read_buffer_size(32768)
        .write_buffer_size(16384);
    static TLS: OnceLock<Option<native_tls::TlsConnector>> = OnceLock::new();
    let tls = if url.starts_with("wss:") {
        let connector = TLS
            .get_or_init(|| native_tls::TlsConnector::new().ok())
            .as_ref()
            .ok_or(Setup::Unavailable)?;
        Some(tokio_tungstenite::Connector::NativeTls(connector.clone()))
    } else {
        None
    };
    let (ws, response) =
        tokio_tungstenite::client_async_tls_with_config(req, stream, Some(cfg), tls)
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
    eprintln!(
        "dial standby={} tunnel_ms={} handshake_ms={}",
        cache.is_none(),
        tunnel_ms,
        start.elapsed().as_millis()
    );
    let turn_state = response
        .headers()
        .get(TURN_STATE)
        .and_then(|h| h.to_str().ok())
        .and_then(checked_state);
    Ok(Socket {
        inner: ws,
        turn_state,
    })
}
async fn connect(
    config: &Config,
    a: &Account,
    key: Option<&str>,
    model: &str,
) -> Result<Socket, Setup> {
    tokio::time::timeout(SETUP_BUDGET, dial(config, a, key, model))
        .await
        .unwrap_or(Err(Setup::Http))
}

// Exactly one account-bound, never-used upgrade. A socket exits the slot
// before any create. No session header, prompt, tool, or previous ID is
// available to the dialer. Only the owning Session can reuse a used socket.
struct Pending {
    scope: crate::config::Hash,
    model: String,
    born: Instant,
    task: tokio::task::JoinHandle<Result<Parked, Setup>>,
}
impl Drop for Pending {
    fn drop(&mut self) {
        self.task.abort();
    }
}
const FRESH: Duration = Duration::from_secs(55);
#[derive(Default)]
struct Idle {
    slot: Option<Pending>,
    last: Option<Instant>,
}
pub struct Standby {
    enabled: bool,
    idle: Mutex<Idle>,
}
impl Standby {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            idle: Mutex::default(),
        }
    }
    pub fn reap(&self) {
        if let Ok(mut idle) = self.idle.lock()
            && idle
                .slot
                .as_ref()
                .is_some_and(|s| s.born.elapsed() >= FRESH)
        {
            idle.slot = None;
        }
    }
    pub fn fill(&self, cfg: &std::sync::Arc<Config>, account: &Account, model: &str) {
        if !self.enabled {
            return;
        }
        let Ok(mut idle) = self.idle.lock() else {
            return;
        };
        if idle.slot.as_ref().is_some_and(|s| {
            s.born.elapsed() < FRESH && s.scope == account.scope && s.model == model
        }) || idle
            .last
            .is_some_and(|t| t.elapsed() < Duration::from_millis(500))
        {
            return;
        }
        let cfg = cfg.clone();
        let a = account.clone();
        let model = model.to_owned();
        let born = Instant::now();
        idle.last = Some(born);
        idle.slot = Some(Pending {
            scope: a.scope,
            born,
            model: model.clone(),
            task: tokio::spawn(
                async move { connect(&cfg, &a, None, &model).await.map(Parked::new) },
            ),
        });
    }
    pub async fn checkout(
        &self,
        cfg: &Config,
        account: &Account,
        cache: &str,
        model: &str,
    ) -> Result<(Socket, &'static str), Setup> {
        // Joining a failed standby must not cost two consecutive handshake
        // budgets. This future owns only connections without a submitted turn.
        tokio::time::timeout(SETUP_BUDGET, self.acquire(cfg, account, cache, model))
            .await
            .unwrap_or(Err(Setup::Http))
    }
    async fn acquire(
        &self,
        cfg: &Config,
        account: &Account,
        cache: &str,
        model: &str,
    ) -> Result<(Socket, &'static str), Setup> {
        let pending = self.idle.lock().ok().and_then(|mut idle| {
            if idle.slot.as_ref().is_some_and(|s| {
                s.scope == account.scope && s.model == model && s.born.elapsed() < FRESH
            }) {
                idle.slot.take()
            } else {
                None
            }
        });
        if let Some(mut p) = pending {
            let status = if p.task.is_finished() {
                "ready"
            } else {
                "joining"
            };
            match (&mut p.task).await {
                Ok(Ok(parked)) => {
                    if let Some(ws) = parked.resume().await {
                        return Ok((ws, status));
                    }
                }
                Ok(Err(Setup::Auth)) => return Err(Setup::Auth),
                Ok(Err(Setup::Unavailable)) => return Err(Setup::Unavailable),
                // Only an unused handshake failed. A normal dial still has
                // the per-request session headers the standby intentionally lacks.
                _ => {}
            }
        }
        connect(cfg, account, Some(cache), model)
            .await
            .map(|s| (s, "cold"))
    }
}

// While a user tool runs, keep polling the WS so tungstenite can answer
// server Ping frames. Hand the socket back by ownership transfer, never
// by sharing a reader. Every unexpected data frame retires the link.
pub struct Parked {
    wake: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<Option<Socket>>,
}
impl Drop for Parked {
    fn drop(&mut self) {
        self.task.abort()
    }
}
impl Parked {
    pub fn new(mut socket: Socket) -> Self {
        let (wake, mut claim) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    signal=&mut claim=>{
                        signal.ok()?;
                        return reusable(&mut socket).then_some(socket);
                    },
                    frame=socket.inner.next()=>{
                        if !idle_frame(frame?.ok()?){return None}
                    }
                }
            }
        });
        Self {
            wake: Some(wake),
            task,
        }
    }
    pub async fn resume(mut self) -> Option<Socket> {
        self.wake.take()?.send(()).ok()?;
        (&mut self.task).await.ok().flatten()
    }
}
fn idle_frame(frame: Message) -> bool {
    match frame {
        Message::Ping(_) | Message::Pong(_) => true,
        Message::Text(b) if b.len() < 32768 => {
            crate::events::parse(&b).is_ok_and(|v| v["type"] == "codex.rate_limits")
        }
        _ => false,
    }
}
// Retire an idle connection with unresolved data. It must never donate a
// previous turn's output to a new request. No background generation or ping.
fn reusable(socket: &mut Socket) -> bool {
    for _ in 0..8 {
        match socket.inner.next().now_or_never() {
            None => return true,
            Some(Some(Ok(frame))) => {
                if !idle_frame(frame) {
                    return false;
                }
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
    pub async fn send(
        mut socket: Socket,
        wire: &Value,
        heavy: bool,
    ) -> Result<(Self, usize), &'static str> {
        let b = if heavy {
            tokio::task::block_in_place(|| serde_json::to_string(wire))
        } else {
            serde_json::to_string(wire)
        }
        .map_err(|_| "invalid_request")?;
        if b.len() > LIMIT {
            return Err("request_too_large");
        }
        let size = b.len();
        let deadline = Duration::from_secs(15.max(size.div_ceil(128 << 10) as u64));
        tokio::time::timeout(deadline, socket.inner.send(Message::Text(b.into())))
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
            .headers(headers(account, Some(key)).map_err(|_| "invalid_headers")?)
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
                Self::Ws(socket) => match socket.inner.next().await {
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

#[cfg(test)]
mod handshake_tests {
    use super::*;
    #[test]
    fn routing_accepts_only_supported_default_and_bounded_state() {
        assert_eq!(
            route_hint("gpt-6.3-astra").unwrap(),
            "model=gpt-6.3-astra;tier=default"
        );
        assert!(route_hint("gpt-6.3-astra;tier=priority").is_err());
        assert!(checked_state("ok").is_some());
        for v in ["", "line\nfeed", "\0", &"a".repeat(8193)] {
            assert!(checked_state(v).is_none());
        }
    }
    #[test]
    fn speculative_headers_are_session_free() {
        let a = Account {
            scope: [1; 32],
            token: "test".into(),
            account: "test".into(),
        };
        let warm = headers(&a, None).unwrap();
        let cold = headers(&a, Some("per-connection")).unwrap();
        for key in ["session_id", "conversation_id"] {
            assert!(!warm.contains_key(key));
            assert_eq!(cold.get(key).unwrap(), "per-connection");
        }
        assert!(warm.get("authorization").unwrap().is_sensitive());
    }

    #[tokio::test]
    async fn standby_expiry_cancels_unfinished_dial() {
        let pool = Standby::new(true);
        let task = tokio::spawn(std::future::pending());
        let abort = task.abort_handle();
        pool.idle.lock().unwrap().slot = Some(Pending {
            scope: [1; 32],
            model: crate::config::MODELS[0].into(),
            born: Instant::now() - FRESH,
            task,
        });
        pool.reap();
        tokio::task::yield_now().await;
        assert!(abort.is_finished());
        assert!(pool.idle.lock().unwrap().slot.is_none());
    }
}
