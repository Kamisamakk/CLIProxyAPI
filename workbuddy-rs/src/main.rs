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
    extract::{DefaultBodyLimit, FromRequest, Request, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use config::{Config, MODELS, digest};
use events::Events;
use futures_util::{StreamExt, stream as streams};
use protocol::{History, Plan, ToolWire};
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
    config: Arc<Config>,
    standby: transport::Standby,
    tool_wire: ToolWire,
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
        | "request_in_flight"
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
    if let Ok(accounts) = app.accounts().await {
        app.standby.fill(&app.config, &accounts[0], MODELS[0]);
    }
    let data = MODELS
        .iter()
        .map(|m| json!({"id":m,"object":"model","owned_by":"openai"}))
        .collect::<Vec<_>>();
    Json(json!({"object":"list","data":data})).into_response()
}

impl App {
    async fn accounts(&self) -> Result<Vec<config::Account>, Failure> {
        let cfg = self.config.clone();
        tokio::task::spawn_blocking(move || cfg.accounts())
            .await
            .map_err(|_| "no_access")?
            .map_err(|_| "no_access")
    }
}
struct Turn {
    app: Shared,
    req: Value,
    id: Identity,
    lease: Option<state::Reservation>,
    _capacity: OwnedSemaphorePermit,
    session: OwnedMutexGuard<Session>,
    stream: bool,
    model: String,
    started: Instant,
}

async fn chat(State(app): State<Shared>, request: Request) -> Response {
    let started = Instant::now();
    let Some(caller) = app.config.authorize(request.headers()) else {
        return failure("unauthorized");
    };
    let id = match Identity::new(&caller, request.headers()) {
        Ok(v) => v,
        Err(e) => return failure(e),
    };
    // Enqueue at header admission. A small follower must not overtake a
    // large upload while the body extractor or JSON parser is still busy.
    let session = match app.sessions.enter(id.lane).await {
        Ok(v) => v,
        Err(e) => return failure(e),
    };
    let headers = request.headers().clone();
    let body = match Bytes::from_request(request, &app).await {
        Ok(b) => b,
        Err(e) => return e.into_response(),
    };
    let Ok(capacity) = app
        .admission
        .clone()
        .try_acquire_many_owned(body.len().max(256 * 1024) as u32)
    else {
        return failure("busy");
    };
    let req = match events::parse(std::str::from_utf8(&body).unwrap_or("")) {
        Ok(v) => v,
        Err(_) => return failure("invalid_json"),
    };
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
    let lease = match id.receipt(&caller, &headers, &body, &req["messages"]) {
        Ok(Some((key, legacy))) => match app.receipts.reserve(key, legacy) {
            Ok(r) => Some(r),
            Err(e) => return failure(e),
        },
        Ok(None) => None,
        Err(e) => return failure(e),
    };
    drop(body);
    let turn = Turn {
        app,
        lease,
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
    dial: &'static str,
    wait_ms: u128,
    kind: &'static str,
    previous: Option<String>,
}

impl Turn {
    async fn begin(&mut self, retry: Option<config::Hash>) -> Result<Attempt, Failure> {
        let cfg = &self.app.config;
        let mut accounts = self.app.accounts().await?;
        let mut old = if retry.is_some() {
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
        if let Some(original) = retry {
            accounts.retain(|a| route_for(a) == original);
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
                .prepare_for(&self.req, &self.id.cache, self.app.tool_wire)
                .map_err(|_| "invalid_chat_request")?;
            let cache = plan.wire["prompt_cache_key"]
                .as_str()
                .unwrap_or(&self.id.cache)
                .to_owned();
            let previous = plan.wire["previous_response_id"]
                .as_str()
                .map(str::to_owned);
            let mut events = Events::new(
                &self.model,
                plan.batch,
                plan.allowed.clone(),
                last.as_deref(),
            )
            .compact(plan.compact);
            let mut dial = "session";
            let waiting = Instant::now();
            if socket.is_none() {
                match self
                    .app
                    .standby
                    .checkout(cfg, &a, &cache, &self.model)
                    .await
                {
                    Ok((s, mode)) => {
                        socket = Some(s);
                        dial = mode;
                    }
                    Err(Setup::Auth) => continue,
                    Err(Setup::Http) => {
                        dial = "fallback";
                    }
                    Err(Setup::Unavailable) => return Err("websocket_handshake_failed"),
                }
            }
            let wait_ms = waiting.elapsed().as_millis();
            let mut wire = plan.wire.take();
            let (upstream, bytes, kind) = if let Some(mut socket) = socket {
                let state = socket.turn_state.take();
                if (!reused || (plan.mode == "tool_delta" && previous.is_some()))
                    && let Some(value) = state
                {
                    wire["client_metadata"][transport::TURN_STATE] = Value::String(value.clone());
                    events.turn_state = Some(value);
                    events.sent_state = true;
                }
                if let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                {
                    wire["client_metadata"]["x-codex-ws-stream-request-start-ms"] =
                        json!(now.as_millis().to_string());
                }
                let (upstream, len) = Upstream::send(socket, &wire).await?;
                self.app.standby.fill(cfg, &a, &self.model);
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
                dial,
                wait_ms,
                kind,
                previous,
            });
        }
        Err("no_access")
    }

    fn output(mut self) -> impl futures_util::Stream<Item = Result<Bytes, Failure>> + Send {
        stream! {
            let mut retry = None;
            let mut exposed = false;
            'attempts: loop {
                let mut a = match self.begin(retry).await {
                    Ok(attempt) => attempt,
                    Err(e) => { yield Err(e); return; }
                };
                // Retain the original body only while an explicit parent rejection
                // can still require replay. It never enters the idle session.
                if a.previous.is_none() {
                    self.req = Value::Null;
                }
                let submitted = self.started.elapsed().as_millis();
                let sent_at=Instant::now();
                let (mut first_frame,mut created_ms,mut text_ms,mut timing_ms)=(None,None,None,None);
                let mut first = None;
                let period=Duration::from_secs(15);
                let mut pulse = tokio::time::interval_at(tokio::time::Instant::now()+period,period);
                pulse.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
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
                    let arrival=sent_at.elapsed().as_micros() as f64/1000.;
                    first_frame.get_or_insert(arrival);
                    if let Some(parent) = &a.previous && raw.contains("previous_response_id") {
                        let frame = serde_json::from_str::<Value>(&raw).ok();
                        if frame.as_ref().and_then(|v| v["response"]["previous_response_id"].as_str())
                            .is_some_and(|x| !x.is_empty() && x != parent) {
                            yield Err("wrong_parent"); return;
                        }
                    }
                    let step = match a.events.push(&raw) {
                        Ok(s) => s,
                        Err(e) if e == "previous_response_not_found" && a.previous.is_some() && retry.is_none() && !exposed => {
                            retry = Some(a.route);
                            continue 'attempts;
                        }
                        Err(e) => { yield Err(e); return; }
                    };
                    if a.events.created_seen {created_ms.get_or_insert(arrival);}
                    if !a.events.timing.is_null() {timing_ms.get_or_insert(arrival);}
                    if text_ms.is_none() && step.chunks.iter().any(|c| c["choices"][0]["delta"]["content"].as_str().is_some_and(|s|!s.is_empty())){text_ms=Some(arrival);}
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
                        let checked=self.started.elapsed().as_micros();
                        if tools > 0 && let Some(lease) = self.lease.take()
                            && let Err(e) = lease.mark().await {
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
                        eprintln!("turn transport={} mode={} reused={} batch={} frame_bytes={} submitted_ms={} output_ms={} total_ms={} calls={} dial={} wait_ms={} release_us={} compact={} input_tokens={} cached_tokens={} output_tokens={} reasoning_tokens={}",
                            a.kind, a.plan.mode, a.reused, a.plan.batch, a.bytes, submitted, first.unwrap_or(0),
                            self.started.elapsed().as_millis(), tools,a.dial,a.wait_ms,self.started.elapsed().as_micros()-checked,
                            a.plan.compact,
                            step.chunks.last().map_or(&Value::Null,|v| &v["usage"]["prompt_tokens"]),
                            step.chunks.last().map_or(&Value::Null,|v| &v["usage"]["prompt_tokens_details"]["cached_tokens"]),
                            step.chunks.last().map_or(&Value::Null,|v| &v["usage"]["completion_tokens"]),
                            step.chunks.last().map_or(&Value::Null,|v| &v["usage"]["completion_tokens_details"]["reasoning_tokens"]));
                        if a.kind=="ws" {
                            eprintln!("timing {}",json!({"mode":a.plan.mode,"first_frame_ms":first_frame,"created_ms":created_ms,"text_ms":text_ms,"timing_ms":timing_ms,"terminal_ms":arrival,"metrics":a.events.timing,"timing_frames":a.events.timing_frames,"state_seen":a.events.turn_state.is_some(),"state_sent":a.events.sent_state}));
                        }
                        if self.id.persistent && let Upstream::Ws(mut socket) = a.upstream {
                            if tools>0 {socket.turn_state=a.events.turn_state.take();}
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
    let config = Arc::new(Config::load()?);
    let addr = (Ipv4Addr::LOCALHOST, config.port);
    let accounts = config.accounts()?;
    let enabled = match std::env::var("WB_RS_PRECONNECT").as_deref() {
        Ok("0") => false,
        Ok("1") | Err(std::env::VarError::NotPresent) => true,
        _ => return Err("invalid WB_RS_PRECONNECT"),
    };
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|_| "port not available")?;
    let receipts = Arc::new(DeliveryDb::open(&config.state)?);
    let http = transport::http_client(&config)?;
    let app = Arc::new(App {
        config,
        tool_wire: match std::env::var("WB_RS_TOOL_PROTOCOL").as_deref() {
            Ok("compact") => ToolWire::Compact,
            Ok("typed") | Err(std::env::VarError::NotPresent) => ToolWire::Typed,
            Ok("batch") => ToolWire::Batch,
            _ => return Err("invalid WB_RS_TOOL_PROTOCOL"),
        },
        standby: transport::Standby::new(enabled),
        receipts,
        http,
        sessions: Sessions::default(),
        admission: Arc::new(Semaphore::new(128 << 20)),
    });
    app.standby.fill(&app.config, &accounts[0], MODELS[0]);
    let weak = Arc::downgrade(&app);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let Some(app) = weak.upgrade() else { break };
            app.sessions.reap();
            app.standby.reap();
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
