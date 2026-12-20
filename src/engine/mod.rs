//! A turn owns the conversation FIFO guard and capacity until delivery or cancellation.
mod activity;
mod admission;
pub use activity::{Activity, Ticket};
mod delivery;

mod scheduling;
mod stream;
mod timing;
use crate::{
    app::Shared,
    config,
    state::{self, Identity, Session},
};
pub use admission::Admission;
pub use scheduling::WorkBudget;
use serde_json::Value;
use std::time::Instant;
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit};
pub struct Turn {
    ticket: Ticket,
    pub(crate) bound_owner: Option<config::Hash>,
    pub(crate) route: crate::catalog::Route,
    pub(crate) output_id: crate::api::render::Presenter,
    pub(crate) summary: crate::history::Summary,
    pub(crate) app: Shared,
    pub(crate) req: Value,
    pub(crate) id: Identity,
    caller: config::Hash,
    lease: Option<state::Reservation>,
    _capacity: OwnedSemaphorePermit,
    pub(crate) session: OwnedMutexGuard<Session>,
    pub stream: bool,
    pub(crate) model: String,
    started: Instant,
    queued_us: u128,
    uploaded_us: u128,
    admitted_us: u128,
    pub(crate) heavy: bool,
    tool_result: bool,
}
