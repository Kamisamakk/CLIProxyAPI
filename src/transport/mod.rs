//! Fixed-destination Codex transport. Only setup errors can fall back to HTTP.
mod dial;
mod idle;
mod slow;
mod upstream;
mod wire;

#[cfg(test)]
mod tests;

use std::time::Duration;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

pub use dial::http_client;
pub use idle::{Parked, Standby};
pub use upstream::Upstream;

// Routing state has exactly the lifetime of one verified tool chain.
// A used socket never returns to Standby, even if no content was received.
pub struct Socket {
    inner: WebSocketStream<MaybeTlsStream<wire::Wire>>,
    transfer: wire::Transfer,
    compressed: bool,
    pub turn_state: Option<String>,
}

pub const TURN_STATE: &str = "x-codex-turn-state";
pub fn checked_state(s: &str) -> Option<String> {
    (!s.is_empty() && s.len() <= 8192 && s.bytes().all(|b| b.is_ascii_graphic() || b == b' '))
        .then(|| s.to_owned())
}

pub const LIMIT: usize = 64 * 1024 * 1024;
const SETUP_BUDGET: Duration = Duration::from_secs(25);

#[derive(Debug)]
pub enum Setup {
    Auth,
    Http,
    Unavailable,
}
