//! Route selection, account ownership, connection checkout and submission.
use super::{Attempt, Turn};
use crate::{
    Failure,
    config::{self, digest},
    events::Events,
    protocol::History,
    transport::{self, Setup, Upstream},
};
use serde_json::{Value, json};
use std::time::Instant;
impl Turn {
    pub(super) async fn begin(&mut self, retry: Option<config::Hash>) -> Result<Attempt, Failure> {
        let cfg = &self.app.config;
        let mut accounts = self.app.accounts().await?;
        let live = self.session.link.as_ref();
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
            let eligible = self
                .session
                .link
                .as_mut()
                .filter(|l| retry.is_none() && l.route == route);
            let empty = History::default();
            let prepare = |h: &History| {
                h.plan(&self.req, &self.id.cache, self.app.tool_wire, &self.summary)
                    .map_err(|_| "invalid_chat_request")
            };
            let mut plan = self
                .app
                .work
                .run(self.heavy, || {
                    prepare(eligible.as_ref().map_or(&empty, |l| &l.history))
                })
                .await?;
            let can_resume = eligible.is_some();
            let (mut history, last, mut socket) =
                match self.session.link.take().filter(|_| can_resume) {
                    Some(l) => match l.socket.resume().await {
                        Some(s) => (l.history, Some(l.last_id), Some(s)),
                        None => {
                            // Even a full plan carries a commit guard tied to
                            // the previous socket. Rebuild its anchor too.
                            plan = self.app.work.run(self.heavy, || prepare(&empty)).await?;
                            (empty, None, None)
                        }
                    },
                    None => (empty, None, None),
                };
            let reused = socket.is_some();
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
            .compact(plan.compact)
            .expected_parent(previous.as_deref());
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
                    Err(Setup::Auth) => {
                        self.app.rejected.mark(a.scope);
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
                let frame = self
                    .app
                    .work
                    .run(self.heavy && plan.mode != "delta", || {
                        Upstream::encode(wire, true)
                    })
                    .await?;
                let (upstream, len) = Upstream::send(socket, frame).await?;
                self.app.standby.fill(cfg, &a, &self.model);
                (upstream, len, "ws")
            } else {
                history = History::default();
                let body = self
                    .app
                    .work
                    .run(self.heavy, || Upstream::encode(wire, false))
                    .await?;
                let length = body.len();
                (
                    Upstream::http(&self.app.http, &a, &cache, body).await?,
                    length,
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
}
