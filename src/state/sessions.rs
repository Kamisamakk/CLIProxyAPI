//! FIFO and ownership of the last verified connection per conversation.
use crate::{config::Hash, protocol::History, transport::Parked};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as Fifo, OwnedMutexGuard};
const MAX_SESSIONS: usize = 32;
const WAITERS: usize = 8;
const IDLE: Duration = Duration::from_secs(150);
pub struct Link {
    pub socket: Parked,
    pub history: History,
    pub last_id: String,
    pub route: Hash,
}
#[derive(Default)]
pub struct Session {
    pub pending: Option<super::Binding>,
    pub link: Option<Link>,
    pub idle_from: Option<Instant>,
}
#[derive(Default)]
pub struct Sessions(Mutex<HashMap<Hash, Arc<Fifo<Session>>>>);
impl Sessions {
    pub async fn enter(&self, key: Hash) -> Result<OwnedMutexGuard<Session>, &'static str> {
        let session = {
            let mut pool = self.0.lock().map_err(|_| "session_registry")?;
            if !pool.contains_key(&key) && pool.len() >= MAX_SESSIONS {
                // Evict only idle lanes. A waiter holds an Arc before dropping
                // this lock so two owners can never use the same key.
                let oldest = pool
                    .iter()
                    .filter(|(_, v)| Arc::strong_count(v) == 1)
                    .min_by_key(|(_, v)| v.try_lock().ok().and_then(|s| s.idle_from))
                    .map(|(k, _)| *k);
                if let Some(old) = oldest {
                    pool.remove(&old);
                } else {
                    return Err("busy");
                }
            }
            let slot = pool.entry(key).or_default();
            if Arc::strong_count(slot) >= WAITERS + 2 {
                return Err("busy");
            }
            Arc::clone(slot)
        };
        let mut guard = session.lock_owned().await;
        if guard.idle_from.is_some_and(|t| t.elapsed() >= IDLE) {
            guard.link = None;
            guard.idle_from = None;
        }
        // The guard itself pins this lane. Preserve the last successful
        // timestamp on rejection (notably 409) so the 15s reaper cannot
        // discard a live tool parent between a replay and its result.
        Ok(guard)
    }
    pub fn reap(&self) {
        if let Ok(mut pool) = self.0.lock() {
            pool.retain(|_, v| {
                Arc::strong_count(v) > 1
                    || v.try_lock()
                        .is_ok_and(|s| s.idle_from.is_some_and(|t| t.elapsed() < IDLE))
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn rejected_duplicate_does_not_erase_parent_lifetime() {
        let sessions = Sessions::default();
        let key = [8; 32];
        let original = Instant::now();
        sessions.enter(key).await.unwrap().idle_from = Some(original);
        drop(sessions.enter(key).await.unwrap());
        sessions.reap();
        let mut next = sessions.enter(key).await.unwrap();
        assert_eq!(next.idle_from, Some(original));
        next.idle_from = Some(Instant::now() - IDLE);
        drop(next);
        sessions.reap();
        assert!(sessions.0.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn admission_preserves_order_on_cancel() {
        let pool = Arc::new(Sessions::default());
        let first = pool.enter([1; 32]).await.unwrap();
        let q = pool.clone();
        let blocked = tokio::spawn(async move { q.enter([1; 32]).await });
        tokio::task::yield_now().await;
        assert!(!blocked.is_finished());
        drop(pool.enter([2; 32]).await.unwrap());
        blocked.abort();
        drop(first);
        drop(pool.enter([1; 32]).await.unwrap());
        pool.reap();
        assert!(pool.0.lock().unwrap().is_empty());
    }
}
