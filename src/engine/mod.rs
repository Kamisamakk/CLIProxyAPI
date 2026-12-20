//! A turn owns the conversation FIFO guard and capacity until delivery or cancellation.
mod admission;
mod delivery;
mod dispatch;
mod scheduling;
mod stream;
mod timing;
use crate::{
    app::Shared,
    config,
    events::Events,
    protocol::{History, Plan},
    state::{self, Identity, Session},
    transport::Upstream,
};
pub use admission::Admission;
pub use scheduling::WorkBudget;
use serde_json::Value;
use std::time::Instant;
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit};
pub struct Turn {
    summary: crate::history::Summary,
    app: Shared,
    req: Value,
    id: Identity,
    lease: Option<state::Reservation>,
    _capacity: OwnedSemaphorePermit,
    session: OwnedMutexGuard<Session>,
    pub stream: bool,
    model: String,
    started: Instant,
    queued_ms: u128,
    heavy: bool,
    tool_caller: Option<config::Hash>,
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
