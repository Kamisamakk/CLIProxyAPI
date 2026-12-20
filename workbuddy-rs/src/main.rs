//! WorkBuddy-only local server. No inference requests on startup or health checks.
mod config;
mod events;
mod protocol;
mod state;
mod transport;

use async_stream::stream;
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use config::{Config, MODELS, digest};
use events::Events;
use futures_util::{StreamExt, stream as streams};
use protocol::{History, Plan};
use serde_json::{Value, json};
use state::{DeliveryDb, Identity, Link, Session, Sessions};
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};
use transport::{Setup, Upstream};

struct App {
    config: Config,
    http: reqwest::Client,
    receipts: Arc<DeliveryDb>,
    sessions: Sessions,
    admission: Arc<Semaphore>,
}

type Shared = Arc<App>;
type Failure = &'static str;
fn error_body(code: &str) -> Value {
    json!({"error":{"message":code,"type":"workbuddy_bridge_error","code":code}})
}
fn failure(code: Failure) -> Response {
    let status = match code {
        "unauthorized" => 401,
        "tool_already_released"
        | "websocket_write_uncertain"
        | "http_write_uncertain"
        | "websocket_closed_or_invalid"
        | "wrong_parent"
        | "upstream_idle"
        | "invalid_response_order"
        | "conflicting_response_identity" => 409,
        "invalid_json" | "unknown_model" | "invalid_identifier" | "default_tier_only" => 400,
        "invalid_chat_request" | "invalid_tool_batch" | "invalid_tool_call" => 422,
        "request_too_large" => 413,
        "busy" => 429,
        "receipt_read" | "receipt_write" | "receipt_cleanup" | "no_access" | "session_registry" => {
            503
        }
        _ => 502,
    };
    (
        StatusCode::from_u16(status).unwrap(),
        Json(error_body(code)),
    )
        .into_response()
}

async fn models(State(app): State<Shared>, h: HeaderMap) -> Response {
    if app.config.authorize(&h).is_none() {
        return failure("unauthorized");
    }
    let data = MODELS
        .iter()
        .map(|m| json!({"id":m,"object":"model","owned_by":"openai"}))
        .collect::<Vec<_>>();
    Json(json!({"object":"list","data":data})).into_response()
}

struct Turn {
    app: Shared,
    req: Value,
    id: Identity,
    _capacity: OwnedSemaphorePermit,
    session: OwnedMutexGuard<Session>,
    stream: bool,
    model: String,
    started: Instant,
}

async fn chat(State(app): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    let started = Instant::now();
    let Some(caller) = app.config.authorize(&headers) else {
        return failure("unauthorized");
    };
    let Ok(capacity) = app
        .admission
        .clone()
        .try_acquire_many_owned(body.len().max(256 * 1024) as u32)
    else {
        return failure("busy");
    };
    let id = match Identity::new(&caller, &headers, &body) {
        Ok(v) => v,
        Err(e) => return failure(e),
    };
    let req = match events::parse(std::str::from_utf8(&body).unwrap_or("")) {
        Ok(v) => v,
        Err(_) => return failure("invalid_json"),
    };
    drop(body);
    let Some(model) = req["model"]
        .as_str()
        .filter(|v| MODELS.contains(v))
        .map(str::to_owned)
    else {
        return failure("unknown_model");
    };
    if req.get("service_tier").is_some_and(|v| v != "default") {
        return failure("default_tier_only");
    }
    let streaming = req["stream"].as_bool().unwrap_or(false);
    let session = match app.sessions.enter(id.lane).await {
        Ok(v) => v,
        Err(e) => return failure(e),
    };
    if let Some(key) = &id.receipt {
        match app.receipts.seen(key) {
            Ok(true) => return failure("tool_already_released"),
            Err(e) => return failure(e),
            _ => {}
        }
    }
    let turn = Turn {
        app,
        req,
        id,
        session,
        _capacity: capacity,
        stream: streaming,
        model,
        started,
    };
    let mut output = Box::pin(turn.output());
    match output.next().await {
        Some(Ok(first)) if !streaming => (
            [
                ("content-type", "application/json"),
                ("cache-control", "no-store"),
            ],
            first,
        )
            .into_response(),
        Some(Ok(first)) => {
            let rest = output.map(|r| {
                Ok::<_, Infallible>(
                    r.unwrap_or_else(|e| Bytes::from(format!("data: {}\n\n", error_body(e)))),
                )
            });
            let body = Body::from_stream(
                streams::once(async move { Ok::<_, Infallible>(first) }).chain(rest),
            );
            (
                [
                    ("content-type", "text/event-stream; charset=utf-8"),
                    ("cache-control", "no-cache, no-transform"),
                    ("x-accel-buffering", "no"),
                ],
                body,
            )
                .into_response()
        }
        Some(Err(e)) => failure(e),
        None => failure("empty_upstream"),
    }
}

struct Attempt {
    upstream: Upstream,
    history: History,
    plan: Plan,
    events: Events,
    route: config::Hash,
    bytes: usize,
    reused: bool,
    kind: &'static str,
    previous: Option<String>,
}

impl Turn {
    async fn begin(&mut self, force_full: bool) -> Result<Attempt, Failure> {
        let cfg = &self.app.config;
        let mut accounts = cfg.accounts().map_err(|_| "no_access")?;
        let mut old = if force_full {
            None
        } else {
            self.session.link.take()
        };
        // A canceled future owns (and therefore drops) its in-flight socket.
        // Put it back in the session only after a verified terminal event.
        let route_for = |a: &config::Account| {
            digest(&[
                &a.scope,
                self.model.as_bytes(),
                self.req["prompt_cache_key"]
                    .as_str()
                    .unwrap_or("")
                    .as_bytes(),
            ])
        };
        // A healthy connection selected after a login rejection stays attached
        // only while its exact credential revision is still present.
        if let Some(live) = &old
            && let Some(i) = accounts.iter().position(|a| route_for(a) == live.route)
        {
            accounts[..=i].rotate_right(1);
        }
        for a in accounts {
            let route = route_for(&a);
            let mut link = old.take().filter(|l| l.route == route);
            if link
                .as_mut()
                .is_some_and(|l| !transport::reusable(&mut l.socket))
            {
                link = None;
            }
            let reused = link.is_some();
            let (mut history, last, mut socket) = match link {
                Some(l) => (l.history, Some(l.last_id), Some(l.socket)),
                None => (History::default(), None, None),
            };
            let mut plan = history
                .prepare(&self.req, &self.id.cache)
                .map_err(|_| "invalid_chat_request")?;
            let cache = plan.wire["prompt_cache_key"]
                .as_str()
                .unwrap_or(&self.id.cache)
                .to_owned();
            let previous = plan.wire["previous_response_id"]
                .as_str()
                .map(str::to_owned);
            let events = Events::new(
                &self.model,
                plan.batch,
                plan.allowed.clone(),
                last.as_deref(),
            );
            if socket.is_none() {
                match transport::connect(cfg, &a, &cache).await {
                    Ok(s) => socket = Some(s),
                    Err(Setup::Auth) => continue,
                    Err(Setup::Http) => {}
                    Err(Setup::Unavailable) => return Err("websocket_handshake_failed"),
                }
            }
            let wire = plan.wire.take();
            let (upstream, bytes, kind) = if let Some(socket) = socket {
                let (upstream, len) = Upstream::send(socket, &wire).await?;
                (upstream, len, "ws")
            } else {
                history = History::default();
                (
                    Upstream::http(&self.app.http, &a, &cache, wire).await?,
                    0,
                    "http",
                )
            };
            return Ok(Attempt {
                upstream,
                history,
                plan,
                events,
                route,
                bytes,
                reused,
                kind,
                previous,
            });
        }
        Err("no_access")
    }

    fn output(mut self) -> impl futures_util::Stream<Item = Result<Bytes, Failure>> + Send {
        stream! {
            let mut fresh = false;
            let mut exposed = false;
            'attempts: loop {
                let mut a = match self.begin(fresh).await {
                    Ok(attempt) => attempt,
                    Err(e) => { yield Err(e); return; }
                };
                // Retain the original body only while an explicit parent rejection
                // can still require replay. It never enters the idle session.
                if a.previous.is_none() {
                    self.req = Value::Null;
                }
                let submitted = self.started.elapsed().as_millis();
                let mut first = None;
                let mut pulse = tokio::time::interval(Duration::from_secs(15));
                pulse.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                pulse.tick().await;
                loop {
                    let raw = {
                        // A local SSE heartbeat must not reset the upstream idle
                        // timer or cancel a partly received upstream frame.
                        let read = tokio::time::timeout(Duration::from_secs(300), a.upstream.next_frame());
                        tokio::pin!(read);
                        loop {
                            tokio::select! {
                                result = &mut read => match result {
                                    Ok(Ok(frame)) => break frame,
                                    Ok(Err(e)) => { yield Err(e); return; }
                                    Err(_) => { yield Err("upstream_idle"); return; }
                                },
                                _ = pulse.tick(), if self.stream => {
                                    yield Ok(Bytes::from_static(b": keep-alive\n\n"));
                                }
                            }
                        }
                    };
                    if let Some(parent) = &a.previous && raw.contains("previous_response_id") {
                        let frame = serde_json::from_str::<Value>(&raw).ok();
                        if frame.as_ref().and_then(|v| v["response"]["previous_response_id"].as_str())
                            .is_some_and(|x| !x.is_empty() && x != parent) {
                            yield Err("wrong_parent"); return;
                        }
                    }
                    let step = match a.events.push(&raw) {
                        Ok(s) => s,
                        Err(e) if e == "previous_response_not_found" && a.previous.is_some() && !fresh && !exposed => {
                            fresh = true;
                            continue 'attempts;
                        }
                        Err(e) => { yield Err(e); return; }
                    };
                    if !step.chunks.is_empty() {
                        self.req = Value::Null;
                        exposed = true;
                        first.get_or_insert(self.started.elapsed().as_millis());
                    }
                    let mut bytes = Vec::new();
                    if self.stream {
                        for c in &step.chunks {
                            bytes.extend_from_slice(b"data: ");
                            if serde_json::to_writer(&mut bytes, c).is_err() {
                                yield Err("stream_encode_failed"); return;
                            }
                            bytes.extend_from_slice(b"\n\n");
                        }
                    }
                    if let Some(end) = step.done {
                        if !a.plan.validate_delivery(&end.assistant,end.outer_id.as_deref()){
                            yield Err("invalid_tool_call");return;
                        }
                        let tools = end.assistant["tool_calls"].as_array().map_or(0, Vec::len);
                        if tools > 0 && let Some(key) = self.id.receipt
                            && let Err(e) = self.app.receipts.mark(key).await {
                            yield Err(e); return;
                        }
                        if self.stream {
                            bytes.extend_from_slice(b"data: [DONE]\n\n");
                        } else {
                            let Some(last) = step.chunks.last() else {
                                yield Err("missing_terminal"); return;
                            };
                            let reply = json!({
                                "id":last["id"],"created":last["created"],"object":"chat.completion",
                                "model":self.model,"service_tier":last["service_tier"],
                                "choices":[{"index":0,"message":end.assistant,"finish_reason":last["choices"][0]["finish_reason"]}],
                                "usage":last["usage"]
                            });
                            bytes = reply.to_string().into_bytes();
                        }
                        eprintln!("turn transport={} mode={} reused={} batch={} frame_bytes={} submitted_ms={} output_ms={} total_ms={} calls={}",
                            a.kind, a.plan.mode, a.reused, a.plan.batch, a.bytes, submitted, first.unwrap_or(0),
                            self.started.elapsed().as_millis(), tools);
                        if self.id.persistent && let Upstream::Ws(socket) = a.upstream {
                            a.history.commit(a.plan, &end.response_id, &end.assistant, end.outer_id.as_deref());
                            self.session.link = Some(Link {
                                socket: *socket, history: a.history, last_id: end.response_id, route: a.route
                            });
                        }
                        self.session.idle_from = Some(Instant::now());
                        yield Ok(Bytes::from(bytes));
                        return;
                    }
                    if !bytes.is_empty() {
                        yield Ok(Bytes::from(bytes));
                    }
                }
            }
        }
    }
}

async fn start() -> Result<(), &'static str> {
    let config = Config::load()?;
    let addr = (Ipv4Addr::LOCALHOST, config.port);
    config.accounts()?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|_| "port not available")?;
    let receipts = Arc::new(DeliveryDb::open(&config.state)?);
    let http = transport::http_client(&config)?;
    let app = Arc::new(App {
        config,
        receipts,
        http,
        sessions: Sessions::default(),
        admission: Arc::new(Semaphore::new(128 << 20)),
    });
    let weak = Arc::downgrade(&app);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let Some(app) = weak.upgrade() else { break };
            app.sessions.reap()
        }
    });
    let router = Router::new()
        .route(
            "/healthz",
            get(|| async {
                Json(json!({"ok":true,"version":env!("CARGO_PKG_VERSION"),"tier":"default"}))
            }),
        )
        .route("/v1/models", get(models))
        .route("/v1/chat/completions", post(chat))
        .layer(DefaultBodyLimit::max(32 << 20))
        .with_state(app);
    eprintln!(
        "WorkBuddy Rust {} on loopback port {}",
        env!("CARGO_PKG_VERSION"),
        addr.1
    );
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|_| "server stopped")
}

#[tokio::main(worker_threads = 3)]
async fn main() {
    if let Err(e) = start().await {
        eprintln!("start failure: {e}");
        std::process::exit(1)
    }
}
