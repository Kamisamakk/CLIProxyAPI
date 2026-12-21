//! Codex-specific lifecycle, route ownership and verified incremental submission.
use crate::{
    Failure,
    config::{self, Config, digest},
    core::{Batch, DecodeError, Terminal},
    engine::Turn,
    events::Events,
    protocol::{History, Plan, ToolWire},
    state::{self, Link, Session},
    transport::{self, Setup, Upstream},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Instant};
pub struct Runtime {
    source: state::AccountSource,
    slots: Arc<tokio::sync::Semaphore>,
    rejected: state::Rejected,
    http: reqwest::Client,
    pub standby: transport::Standby,
    tool_wire: ToolWire,
}
impl Runtime {
    pub fn new(config: &Config, shared: bool) -> Result<Self, Failure> {
        let enabled = match std::env::var("WB_RS_PRECONNECT").as_deref() {
            Ok("0") => false,
            Ok("1") | Err(std::env::VarError::NotPresent) => true,
            _ => return Err("invalid WB_RS_PRECONNECT"),
        };

        Ok(Self {
            source: state::AccountSource::default(),
            slots: Arc::new(tokio::sync::Semaphore::new(if shared { 24 } else { 32 })),
            rejected: state::Rejected::default(),
            http: transport::http_client(config)?,
            standby: transport::Standby::new(enabled),
            tool_wire: match std::env::var("WB_RS_TOOL_PROTOCOL").as_deref() {
                Ok("compact") => ToolWire::Compact,
                Ok("typed") => ToolWire::Typed,
                Ok("batch") | Err(std::env::VarError::NotPresent) => ToolWire::Batch,
                _ => return Err("invalid WB_RS_TOOL_PROTOCOL"),
            },
        })
    }
    pub async fn accounts(&self, cfg: &Arc<Config>) -> Result<Vec<config::Account>, Failure> {
        let mut accounts = self.source.read(cfg).await?;
        self.rejected.rank(&mut accounts);
        Ok(accounts)
    }
}
pub(crate) struct Exchange {
    _permit: tokio::sync::OwnedSemaphorePermit,
    pub upstream: Upstream,
    history: History,
    pub plan: Plan,
    pub events: Events,
    route: config::Hash,
    pub bytes: usize,
    pub reused: bool,
    pub dial: &'static str,
    pub wait_ms: u128,
    pub kind: &'static str,
    pub previous: Option<String>,
    outer_id: Option<String>,
    pub owner: config::Hash,
}
impl Runtime {
    pub(super) async fn begin(
        &self,
        turn: &mut Turn,
        retry: Option<config::Hash>,
    ) -> Result<Exchange, Failure> {
        let permit = self.slots.clone().try_acquire_owned().map_err(|_| "busy")?;
        let cfg = &turn.app.config;
        let mut accounts = self.accounts(cfg).await?;
        let owner = |a: &config::Account| digest(&[b"codex", a.account.as_bytes()]);
        if let Some(bound) = turn.bound_owner {
            accounts.retain(|a| owner(a) == bound);
        }
        let live = turn.session.link.as_ref();
        // A canceled future owns (and therefore drops) its in-flight socket.
        // Put it back in the session only after a verified terminal event.
        let route_for = |a: &config::Account| {
            digest(&[
                &a.scope,
                turn.model.as_bytes(),
                turn.req["prompt_cache_key"]
                    .as_str()
                    .unwrap_or("")
                    .as_bytes(),
            ])
        };
        // A healthy connection selected after a login rejection stays attached
        // only while its exact credential revision is still present.
        if let Some(live) = live
            && let Some(i) = accounts.iter().position(|a| route_for(a) == live.route)
        {
            accounts[..=i].rotate_right(1);
        }
        if let Some(original) = retry {
            accounts.retain(|a| route_for(a) == original);
        }
        for a in accounts {
            let route = route_for(&a);
            // Validate the next submission without consuming the last verified
            // link. A local 422, including partial tool results, cannot erase
            // the parent or its routing state. Never carry a delta to a new WS.
            let eligible = turn
                .session
                .link
                .as_mut()
                .filter(|l| retry.is_none() && l.route == route);
            let empty = History::default();
            let prepare = |h: &History| {
                h.plan(&turn.req, &turn.id.cache, self.tool_wire, &turn.summary)
                    .map_err(|reason| {
                        // Only fixed labels and counts. Never log raw history, tool IDs or arguments.
                        let messages = turn.req["messages"].as_array().map_or(0, Vec::len);
                        let tools = turn.req["tools"].as_array().map_or(0, Vec::len);
                        eprintln!(
                            "request_rejected reason={reason:?} messages={messages} tools={tools}"
                        );
                        "invalid_chat_request"
                    })
            };
            let mut plan = turn
                .app
                .work
                .run(turn.heavy, || {
                    prepare(eligible.as_ref().map_or(&empty, |l| &l.history))
                })
                .await?;
            let can_resume = eligible.is_some();
            let (mut history, last, mut socket) =
                match turn.session.link.take().filter(|_| can_resume) {
                    Some(l) => match l.socket.resume().await {
                        Some(s) => (l.history, Some(l.last_id), Some(s)),
                        None => {
                            // Even a full plan carries a commit guard tied to
                            // the previous socket. Rebuild its anchor too.
                            plan = turn.app.work.run(turn.heavy, || prepare(&empty)).await?;
                            (empty, None, None)
                        }
                    },
                    None => (empty, None, None),
                };
            let reused = socket.is_some();
            let cache = plan.wire["prompt_cache_key"]
                .as_str()
                .unwrap_or(&turn.id.cache)
                .to_owned();
            let previous = plan.wire["previous_response_id"]
                .as_str()
                .map(str::to_owned);
            let mut events = Events::new(
                &turn.model,
                plan.batch,
                plan.allowed.clone(),
                last.as_deref(),
            )
            .compact(plan.compact)
            .expected_parent(previous.as_deref());
            let mut dial = "session";
            let waiting = Instant::now();
            if socket.is_none() {
                match self.standby.checkout(cfg, &a, &cache, &turn.model).await {
                    Ok((s, mode)) => {
                        socket = Some(s);
                        dial = mode;
                    }
                    Err(Setup::Auth) => {
                        self.rejected.mark(a.scope);
                        continue;
                    }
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
                // A verified batch delta inherits its schema. The replay
                // history can be huge even if the only output is a short
                // result string. Keep large ordinary tool frames bounded.
                let small_batch = plan.batch
                    && plan.mode == "tool_delta"
                    && wire["input"][0]["output"]
                        .as_str()
                        .is_some_and(|s| s.len() <= 8192);
                let small_text = plan.mode == "delta"
                    && wire.get("tools").is_none()
                    && wire["input"][0]["content"].as_array().is_some_and(|c| {
                        c.len() == 1 && c[0]["text"].as_str().is_some_and(|v| v.len() <= 8192)
                    });
                let frame = turn
                    .app
                    .work
                    .run(turn.heavy && !small_batch && !small_text, || {
                        Upstream::encode(wire, true)
                    })
                    .await?;
                let (upstream, len) = Upstream::send(socket, frame, &turn.app.work).await?;
                // Only new connections consume standby capacity. A long
                // tool chain must not dial another TLS session every 55s.
                if !reused {
                    self.standby.fill(cfg, &a, &turn.model);
                }
                (upstream, len, "ws")
            } else {
                history = History::default();
                let body = turn
                    .app
                    .work
                    .run(turn.heavy, || Upstream::encode(wire, false))
                    .await?;
                let length = body.len();
                (
                    Upstream::http(&self.http, &a, &cache, body).await?,
                    length,
                    "http",
                )
            };
            return Ok(Exchange {
                _permit: permit,
                outer_id: None,
                owner: owner(&a),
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
}

impl Exchange {
    pub(super) fn decode(&mut self, raw: &str) -> Result<Batch, DecodeError> {
        let step = match self.events.push(raw) {
            Ok(s) => s,
            Err("previous_response_not_found") if self.previous.is_some() => {
                return Err(DecodeError::MissingParent(self.route));
            }
            Err(e) => return Err(DecodeError::Failed(e)),
        };
        let terminal = if let Some(end) = step.done {
            self.outer_id = end.outer_id;
            Some(Terminal {
                id: end.response_id,
                assistant: end.assistant,
                usage: end.usage,
            })
        } else {
            None
        };
        Ok(Batch {
            deltas: step.chunks,
            terminal,
        })
    }
    pub(super) fn validate(&self, end: &Terminal) -> Result<(), Failure> {
        if !self
            .plan
            .validate_delivery(&end.assistant, self.outer_id.as_deref())
        {
            return Err("invalid_tool_call");
        }
        Ok(())
    }
    pub(super) fn commit(mut self, session: &mut Session, end: &Terminal, tools: usize) {
        if let Upstream::Ws(mut socket) = self.upstream {
            if tools > 0 {
                socket.turn_state = self.events.turn_state.take();
            }
            self.history
                .commit(self.plan, &end.id, &end.assistant, self.outer_id.as_deref());
            session.link = Some(Link {
                socket: transport::Parked::new(*socket),
                history: self.history,
                last_id: end.id.clone(),
                route: self.route,
            });
        }
    }
}
