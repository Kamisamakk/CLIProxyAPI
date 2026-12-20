//! Static provider dispatch, with no dynamically loaded code.
mod chat;
pub(crate) mod codex;
use crate::{
    Failure,
    catalog::Route,
    config::Hash,
    core::{Batch, DecodeError, Terminal},
    engine::Turn,
    state::Session,
};
use tokio_tungstenite::tungstenite::Utf8Bytes;
pub(crate) enum Exchange {
    Codex(Box<codex::Exchange>),
    Chat(Box<chat::Exchange>),
}
pub(crate) struct Telemetry<'a> {
    pub kind: &'static str,
    pub mode: &'static str,
    pub bytes: usize,
    pub reused: bool,
    pub batch: bool,
    pub compact: bool,
    pub wait_ms: u128,
    pub dial: &'static str,
    pub metrics: &'a serde_json::Value,
    pub created: bool,
    pub timing_frames: usize,
    pub state_seen: bool,
    pub state_sent: bool,
}
impl Exchange {
    pub async fn start(turn: &mut Turn, retry: Option<Hash>) -> Result<Self, Failure> {
        match turn.route.clone() {
            Route::Codex => {
                let app = turn.app.clone();
                let runtime = app.codex.as_ref().ok_or("no_access")?;
                runtime
                    .begin(turn, retry)
                    .await
                    .map(|s| Self::Codex(Box::new(s)))
            }
            Route::Chat(target) => {
                if retry.is_some() {
                    return Err("invalid_route_retry");
                }
                chat::Exchange::begin(turn, &target)
                    .await
                    .map(|s| Self::Chat(Box::new(s)))
            }
        }
    }
    pub async fn next_frame(&mut self) -> Result<Utf8Bytes, Failure> {
        match self {
            Self::Codex(a) => a.upstream.next_frame().await,
            Self::Chat(a) => a.next_frame().await,
        }
    }
    pub fn decode(&mut self, raw: &str) -> Result<Batch, DecodeError> {
        match self {
            Self::Codex(a) => a.decode(raw),
            Self::Chat(a) => a.decode(raw).map_err(DecodeError::Failed),
        }
    }
    pub fn validate(&self, end: &Terminal) -> Result<(), Failure> {
        match self {
            Self::Codex(a) => a.validate(end),
            Self::Chat(a) => a.policy.validate(&end.assistant),
        }
    }
    pub fn commit(self, s: &mut Session, end: &Terminal, tools: usize) {
        match self {
            Self::Codex(a) => a.commit(s, end, tools),
            Self::Chat(_) => s.link = None,
        }
    }
    pub fn owner(&self, route: Hash) -> Hash {
        match self {
            Self::Codex(a) => a.owner,
            Self::Chat(_) => route,
        }
    }
    pub fn can_rebuild(&self) -> bool {
        matches!(self,Self::Codex(a) if a.previous.is_some() && !a.events.generated)
    }
    pub fn wire_measurement(&self) -> Option<(u64, u128, Option<u128>, bool)> {
        if let Self::Codex(c) = self
            && let crate::transport::Upstream::Ws(s) = &c.upstream
        {
            Some(s.transfer())
        } else {
            None
        }
    }
    pub fn telemetry(&self) -> Telemetry<'_> {
        match self {
            Self::Codex(a) => Telemetry {
                kind: a.kind,
                mode: a.plan.mode,
                bytes: a.bytes,
                reused: a.reused,
                batch: a.plan.batch,
                compact: a.plan.compact,
                wait_ms: a.wait_ms,
                dial: a.dial,
                metrics: &a.events.timing,
                created: a.events.created_seen,
                timing_frames: a.events.timing_frames,
                state_seen: a.events.turn_state.is_some(),
                state_sent: a.events.sent_state,
            },
            Self::Chat(a) => Telemetry {
                kind: if a.sse { "chat_sse" } else { "chat_json" },
                mode: "full",
                bytes: a.bytes,
                reused: false,
                batch: false,
                compact: false,
                wait_ms: 0,
                dial: "http_pool",
                metrics: &serde_json::Value::Null,
                created: false,
                timing_frames: 0,
                state_seen: false,
                state_sent: false,
            },
        }
    }
}
