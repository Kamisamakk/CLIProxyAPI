//! The one unused standby and the session-owned sockets have separate lifetimes.
use super::{SETUP_BUDGET, Setup, Socket, dial::connect};
use crate::config::{Account, Config};
use futures_util::{FutureExt, StreamExt};
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio_tungstenite::tungstenite::Message;

// Exactly one account-bound, never-used upgrade. A socket exits the slot
// before any create. No session header, prompt, tool, or previous ID is
// available to the dialer. Only the owning Session can reuse a used socket.
struct Pending {
    demand: Option<tokio::sync::oneshot::Sender<()>>,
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
        let (demand, interest) = tokio::sync::oneshot::channel();
        idle.slot = Some(Pending {
            demand: Some(demand),
            scope: a.scope,
            born,
            model: model.clone(),
            task: tokio::spawn(async move {
                connect(&cfg, &a, None, &model, Some(interest))
                    .await
                    .map(Parked::new)
            }),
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
            if let Some(signal) = p.demand.take() {
                let _ = signal.send(());
            }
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
        connect(cfg, account, Some(cache), model, None)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn standby_expiry_cancels_unfinished_dial() {
        let pool = Standby::new(true);
        let task = tokio::spawn(std::future::pending());
        let abort = task.abort_handle();
        pool.idle.lock().unwrap().slot = Some(Pending {
            demand: None,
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
