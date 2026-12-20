//! Build authenticated headers only for the fixed upstream, after the CONNECT tunnel.
use super::{LIMIT, SETUP_BUDGET, Setup, Socket, TURN_STATE, checked_state};
use crate::config::{Account, Config};
use http::{HeaderMap, HeaderValue};
use std::{
    sync::OnceLock,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_tungstenite::tungstenite::{self, client::IntoClientRequest, protocol::WebSocketConfig};

#[cfg(not(feature = "mock"))]
const DEST: &str = "chatgpt.com:443";
#[cfg(not(feature = "mock"))]
const WSS: &str = "wss://chatgpt.com/backend-api/codex/responses";

pub(super) fn route_hint(model: &str) -> Result<HeaderValue, Setup> {
    if !crate::config::MODELS.contains(&model) {
        return Err(Setup::Unavailable);
    }
    HeaderValue::from_str(&format!("model={model};tier=default")).map_err(|_| Setup::Unavailable)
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

pub(super) fn headers(account: &Account, cache: Option<&str>) -> Result<HeaderMap, Setup> {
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

// A proxy can coalesce the end of its reply and bytes from the new tunnel.
// Peek in blocks, consuming exactly the header before handing off the raw
// TcpStream. A BufReader dropped at this boundary would lose any read-ahead.
pub(super) const CONNECT_LIMIT: usize = 16 * 1024;
pub(super) async fn read_connect_response(stream: &mut TcpStream) -> Result<(), Setup> {
    let mut response = vec![0; 1024];
    let mut used = 0usize;
    loop {
        if used == CONNECT_LIMIT {
            return Err(Setup::Unavailable);
        }
        if used == response.len() {
            response.resize((2 * used).min(CONNECT_LIMIT), 0);
        }
        let n = stream
            .peek(&mut response[used..])
            .await
            .map_err(|_| Setup::Http)?;
        if n == 0 {
            return Err(Setup::Http);
        }
        // Inspect just the new bytes plus a possible split CRLFCRLF.
        let start = used.saturating_sub(3);
        let end = response[start..used + n]
            .windows(4)
            .position(|part| part == b"\r\n\r\n")
            .map(|index| start + index + 4);
        let consumed = end.unwrap_or(used + n);
        stream
            .read_exact(&mut response[used..consumed])
            .await
            .map_err(|_| Setup::Http)?;
        used = consumed;
        if end.is_some() {
            // A proxy authentication failure is not an upstream OAuth failure.
            let status = response[..used].split(|b| *b == b' ').nth(1);
            return if status == Some(&b"200"[..]) {
                Ok(())
            } else {
                Err(Setup::Unavailable)
            };
        }
    }
}

pub(super) fn upgrade_error(err: tungstenite::Error) -> Setup {
    match err {
        tungstenite::Error::Http(r) => match r.status().as_u16() {
            401 => Setup::Auth,
            400 | 404 | 405 | 426 | 501 | 502 | 503 | 504 => Setup::Http,
            _ => Setup::Unavailable,
        },
        tungstenite::Error::Io(_) => Setup::Http,
        _ => Setup::Unavailable,
    }
}

pub(super) fn websocket_config(deflate: bool) -> WebSocketConfig {
    let mut cfg = WebSocketConfig::default()
        .max_message_size(Some(LIMIT))
        .max_frame_size(Some(LIMIT))
        .read_buffer_size(32768)
        .write_buffer_size(16384);
    if deflate {
        let mut codec = tungstenite::extensions::compression::deflate::DeflateConfig::default();
        codec.compression = flate2::Compression::fast();
        codec.client_no_context_takeover = true;
        codec.server_no_context_takeover = true;
        cfg.extensions.permessage_deflate = Some(codec);
    }
    cfg
}

struct Tunnel {
    stream: tokio_tungstenite::MaybeTlsStream<super::wire::Wire>,
    tcp_us: u128,
    tunnel_us: u128,
    tls_us: u128,
}

async fn open_tunnel(config: &Config, target: &str, secure: bool) -> Result<Tunnel, Setup> {
    let start = Instant::now();
    let addr = config.proxy.as_deref().unwrap_or(target);
    let mut stream = TcpStream::connect(addr).await.map_err(|_| Setup::Http)?;
    let tcp_us = start.elapsed().as_micros();
    let _ = stream.set_nodelay(true);
    if config.proxy.is_some() {
        stream
            .write_all(format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n").as_bytes())
            .await
            .map_err(|_| Setup::Http)?;
        read_connect_response(&mut stream).await?;
    }
    let tunnel_us = start.elapsed().as_micros();
    let stream = super::wire::Wire::new(stream);
    static TLS: OnceLock<Option<native_tls::TlsConnector>> = OnceLock::new();
    let stream = if secure {
        let connector = TLS
            .get_or_init(|| native_tls::TlsConnector::new().ok())
            .as_ref()
            .ok_or(Setup::Unavailable)?;
        let secure = tokio_native_tls::TlsConnector::from(connector.clone())
            .connect("chatgpt.com", stream)
            .await
            .map_err(|_| Setup::Unavailable)?;
        tokio_tungstenite::MaybeTlsStream::NativeTls(secure)
    } else {
        tokio_tungstenite::MaybeTlsStream::Plain(stream)
    };
    Ok(Tunnel {
        stream,
        tcp_us,
        tunnel_us,
        tls_us: start.elapsed().as_micros() - tunnel_us,
    })
}

async fn dial(
    demand: super::slow::Demand,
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
    let start_tunnel = || open_tunnel(config, &target, url.starts_with("wss:"));
    static BACKUP: super::slow::Gate = super::slow::Gate::new();
    let (tunnel, path) = if config.proxy.is_some() && url.starts_with("wss:") {
        super::slow::open(start_tunnel, demand, Duration::from_millis(1500), &BACKUP).await?
    } else {
        (start_tunnel().await?, "single")
    };
    let Tunnel {
        stream,
        tcp_us,
        tunnel_us,
        tls_us,
    } = tunnel;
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
    let cfg = websocket_config(config.deflate);
    let upgraded = Instant::now();
    let (ws, response) = tokio_tungstenite::client_async_with_config(req, stream, Some(cfg))
        .await
        .map_err(upgrade_error)?;
    let upgrade_us = upgraded.elapsed().as_micros();
    let compressed = response.headers().contains_key("sec-websocket-extensions");
    eprintln!(
        "dial standby={} tunnel_ms={} handshake_ms={} tcp_us={} connect_us={} tls_us={} upgrade_us={} deflate={} path={path}",
        cache.is_none(),
        tunnel_us / 1000,
        start.elapsed().as_millis(),
        tcp_us,
        tunnel_us - tcp_us,
        tls_us,
        upgrade_us,
        compressed
    );
    let turn_state = response
        .headers()
        .get(TURN_STATE)
        .and_then(|h| h.to_str().ok())
        .and_then(checked_state);
    Ok(Socket {
        inner: ws,
        transfer: Default::default(),
        compressed,
        turn_state,
    })
}

pub(super) async fn connect(
    config: &Config,
    a: &Account,
    key: Option<&str>,
    model: &str,
    demand: super::slow::Demand,
) -> Result<Socket, Setup> {
    tokio::time::timeout(SETUP_BUDGET, dial(demand, config, a, key, model))
        .await
        .unwrap_or(Err(Setup::Http))
}
