//! A local operator can drain new work without breaking a pending tool handoff.
//! Activity is held for the entire downstream response lifetime, including FIFO waits.
use crate::config::Hash;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
#[derive(Default)]
struct Client {
    active: usize,
    pending: HashMap<Hash, (Hash, Instant)>,
}
#[derive(Default)]
pub struct Activity {
    clients: Mutex<HashMap<Hash, Client>>,
    marker: Option<std::path::PathBuf>,
}
pub struct Ticket {
    tracker: Arc<Activity>,
    caller: Hash,
}
impl Activity {
    pub fn load() -> Result<Arc<Self>, &'static str> {
        let marker = std::env::var_os("WB_RS_DRAIN_FILE").map(std::path::PathBuf::from);
        if marker.as_ref().is_some_and(|p| !p.is_absolute()) {
            return Err("invalid drain marker path");
        }
        Ok(Arc::new(Self {
            marker,
            ..Self::default()
        }))
    }
    pub fn enter(self: &Arc<Self>, caller: Hash) -> Ticket {
        self.clients
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(caller)
            .or_default()
            .active += 1;
        Ticket {
            tracker: self.clone(),
            caller,
        }
    }
    pub async fn draining(&self) -> bool {
        match &self.marker {
            Some(p) => tokio::fs::try_exists(p).await.unwrap_or(true),
            None => false,
        }
    }
    pub fn status(&self, caller: &Hash, draining: bool) -> Value {
        let mut clients = self.clients.lock().unwrap_or_else(|e| e.into_inner());
        let state = clients.entry(*caller).or_default();
        state
            .pending
            .retain(|_, (_, v)| v.elapsed() < Duration::from_secs(900));
        json!({"active_requests":state.active,"pending_tool_batches":state.pending.len(),
            "draining":draining,"drain_configured":self.marker.is_some()})
    }
}
impl Ticket {
    pub fn waiting_for(&self, lane: &Hash, group: Hash) -> bool {
        let state = self
            .tracker
            .clients
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state
            .get(&self.caller)
            .and_then(|s| s.pending.get(lane))
            .is_some_and(|(active, since)| {
                *active == group && since.elapsed() < Duration::from_secs(900)
            })
    }
    pub fn record(&self, lane: Hash, group: Option<Hash>) {
        let mut map = self
            .tracker
            .clients
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let state = map.entry(self.caller).or_default();
        if let Some(group) = group {
            if state.pending.len() >= 128 {
                state
                    .pending
                    .retain(|_, (_, v)| v.elapsed() < Duration::from_secs(900));
            }
            state.pending.insert(lane, (group, Instant::now()));
        } else {
            state.pending.remove(&lane);
        }
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        let mut map = self
            .tracker
            .clients
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let state = map.entry(self.caller).or_default();
        state.active = state.active.saturating_sub(1);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn caller_isolation_and_drop() {
        let a = Arc::new(Activity::default());
        let t = a.enter([1; 32]);
        t.record([8; 32], Some([7; 32]));
        assert!(t.waiting_for(&[8; 32], [7; 32]));
        assert!(!t.waiting_for(&[8; 32], [6; 32]));
        assert_eq!(a.status(&[1; 32], false)["active_requests"], 1);
        assert_eq!(a.status(&[2; 32], false)["pending_tool_batches"], 0);
        drop(t);
        assert_eq!(a.status(&[1; 32], true)["pending_tool_batches"], 1);
        assert_eq!(a.status(&[1; 32], true)["active_requests"], 0);
        a.enter([1; 32]).record([8; 32], None);
        assert_eq!(a.status(&[1; 32], true)["pending_tool_batches"], 0);
    }
}
