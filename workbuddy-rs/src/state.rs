//! Conversation ownership, bounded FIFO admission and local delivery receipts.
use crate::{
    config::{Hash, digest},
    protocol::History,
    transport::Socket,
};
use http::HeaderMap;
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex as Fifo, OwnedMutexGuard};
use uuid::Uuid;

const RECEIPTS: TableDefinition<&[u8], u64> = TableDefinition::new("released_v1");
const RETENTION: u64 = 900;
const MAX_SESSIONS: usize = 32;
const WAITERS: usize = 8;
const IDLE: Duration = Duration::from_secs(150);

pub struct DeliveryDb(Database);
impl DeliveryDb {
    pub fn open(dir: &Path) -> Result<Self, &'static str> {
        std::fs::create_dir_all(dir).map_err(|_| "state_directory_unavailable")?;
        let db = Database::builder()
            .set_cache_size(2 << 20)
            .create(dir.join("delivery.redb"))
            .map_err(|_| "delivery_database_unavailable")?;
        let txn = db.begin_write().map_err(|_| "receipt_init")?;
        txn.open_table(RECEIPTS).map_err(|_| "receipt_init")?;
        txn.commit().map_err(|_| "receipt_init")?;
        Ok(Self(db))
    }
    fn now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }
    pub fn seen(&self, k: &Hash) -> Result<bool, &'static str> {
        let tx = self.0.begin_read().map_err(|_| "receipt_read")?;
        let table = tx.open_table(RECEIPTS).map_err(|_| "receipt_read")?;
        let seen = table
            .get(&k[..])
            .map_err(|_| "receipt_read")?
            .is_some_and(|v| v.value() > Self::now());
        Ok(seen)
    }
    fn record(&self, k: &Hash, now: u64) -> Result<(), &'static str> {
        let tx = self.0.begin_write().map_err(|_| "receipt_write")?;
        {
            let mut table = tx.open_table(RECEIPTS).map_err(|_| "receipt_write")?;
            if table
                .get(&k[..])
                .map_err(|_| "receipt_read")?
                .is_some_and(|v| v.value() > now)
            {
                return Err("tool_already_released");
            }
            if table.len().map_err(|_| "receipt_read")? >= 128 {
                table
                    .retain(|_, until| until > now)
                    .map_err(|_| "receipt_cleanup")?;
            }
            table
                .insert(&k[..], now + RETENTION)
                .map_err(|_| "receipt_write")?;
        }
        tx.commit().map_err(|_| "receipt_write")
    }
    pub async fn mark(self: &Arc<Self>, key: Hash) -> Result<(), &'static str> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || db.record(&key, Self::now()))
            .await
            .map_err(|_| "receipt_write")?
    }
}

fn one<'a>(h: &'a HeaderMap, key: &str) -> Result<Option<&'a str>, &'static str> {
    let mut values = h.get_all(key).iter();
    let Some(v) = values.next() else {
        return Ok(None);
    };
    let s = v.to_str().map_err(|_| "invalid_identifier")?.trim();
    if values.next().is_some() || s.len() > 512 || s.is_empty() {
        return Err("invalid_identifier");
    }
    Ok(Some(s))
}
pub struct Identity {
    pub lane: Hash,
    pub cache: String,
    pub receipt: Option<Hash>,
    pub persistent: bool,
}
impl Identity {
    pub fn new(caller: &Hash, h: &HeaderMap, body: &[u8]) -> Result<Self, &'static str> {
        let convo = one(h, "x-conversation-id")?.or(one(h, "x-session-id")?);
        // Missing conversation IDs must not turn into a shared global session.
        let anonymous = Uuid::new_v4().to_string();
        let agent = one(h, "x-agent-id")?.unwrap_or("");
        let session = one(h, "x-session-id")?.unwrap_or("");
        let lane = digest(&[
            caller,
            convo.unwrap_or(&anonymous).as_bytes(),
            agent.as_bytes(),
            session.as_bytes(),
        ]);
        let cache = Uuid::from_bytes(lane[..16].try_into().expect("digest length")).to_string();
        let mut receipt = None;
        for k in [
            "idempotency-key",
            "x-conversation-message-id",
            "x-request-id",
        ] {
            if let Some(s) = one(h, k)? {
                let scope = if convo.is_some() { &lane } else { caller };
                receipt = Some(digest(&[
                    scope,
                    k.as_bytes(),
                    s.as_bytes(),
                    if k == "idempotency-key" { b"" } else { body },
                ]));
                break;
            }
        }
        Ok(Self {
            lane,
            cache,
            receipt,
            persistent: convo.is_some(),
        })
    }
}

pub struct Link {
    pub socket: Socket,
    pub history: History,
    pub last_id: String,
    pub route: Hash,
}
#[derive(Default)]
pub struct Session {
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
            guard.link = None
        }
        guard.idle_from = None;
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
    #[test]
    fn receipt_survives_restart() {
        let dir = std::env::temp_dir().join(Uuid::new_v4().to_string());
        let key = [7; 32];
        let now = DeliveryDb::now();
        {
            let db = DeliveryDb::open(&dir).unwrap();
            assert!(!db.seen(&key).unwrap());
            db.record(&key, now).unwrap();
        }
        {
            let db = DeliveryDb::open(&dir).unwrap();
            assert!(db.seen(&key).unwrap());
            assert_eq!(db.record(&key, now), Err("tool_already_released"));
            db.record(&key, now + RETENTION).unwrap();
        }
        std::fs::remove_file(dir.join("delivery.redb")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
    #[test]
    fn session_scope() {
        let mut h = HeaderMap::new();
        h.insert("x-conversation-id", "thread".parse().unwrap());
        h.insert("x-conversation-message-id", "msg".parse().unwrap());
        let a = Identity::new(&[1; 32], &h, b"one").unwrap();
        let b = Identity::new(&[1; 32], &h, b"two").unwrap();
        assert_ne!(a.receipt, b.receipt);
        assert_eq!(a.lane, b.lane);
        h.insert("x-agent-id", "child".parse().unwrap());
        assert_ne!(a.lane, Identity::new(&[1; 32], &h, b"one").unwrap().lane);
        assert_ne!(a.lane, Identity::new(&[2; 32], &h, b"one").unwrap().lane);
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
