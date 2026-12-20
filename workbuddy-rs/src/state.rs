//! Conversation ownership, bounded FIFO admission and local delivery receipts.
use crate::{
    config::{Hash, digest},
    protocol::History,
    transport::Socket,
};
use http::HeaderMap;
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex as Fifo, OwnedMutexGuard};
use uuid::Uuid;

const RECEIPTS: TableDefinition<&[u8], u64> = TableDefinition::new("released_v1");
const RETENTION: u64 = 900;
const MAX_SESSIONS: usize = 32;
const WAITERS: usize = 8;
const IDLE: Duration = Duration::from_secs(150);

pub struct DeliveryDb(Database, Mutex<HashSet<Hash>>, AtomicU64);

// This lease covers the gap between lookup and durable commit, including
// anonymous clients and canceled waiters on a still-running disk transaction.
pub struct Reservation {
    db: Arc<DeliveryDb>,
    key: Hash,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.db.1.lock() {
            pending.remove(&self.key);
        }
    }
}
impl Reservation {
    pub async fn mark(self) -> Result<(), &'static str> {
        tokio::task::spawn_blocking(move || self.db.record(&self.key, DeliveryDb::now()))
            .await
            .map_err(|_| "receipt_write")?
    }
}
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
        Ok(Self(db, Mutex::default(), AtomicU64::new(0)))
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
            // redb serializes writers. Avoid a full table walk on every
            // delivery under load. Expired entries never count as a hit.
            if now >= self.2.load(Ordering::Relaxed)
                && table.len().map_err(|_| "receipt_read")? >= 128
            {
                table
                    .retain(|_, until| until > now)
                    .map_err(|_| "receipt_cleanup")?;
                self.2.store(now.saturating_add(60), Ordering::Relaxed);
            }
            table
                .insert(&k[..], now + RETENTION)
                .map_err(|_| "receipt_write")?;
        }
        tx.commit().map_err(|_| "receipt_write")
    }
    pub fn reserve(
        self: &Arc<Self>,
        key: Hash,
        legacy: Option<Hash>,
    ) -> Result<Reservation, &'static str> {
        if !self.1.lock().map_err(|_| "receipt_read")?.insert(key) {
            return Err("request_in_flight");
        }
        let lease = Reservation {
            db: self.clone(),
            key,
        };
        if self.seen(&key)?
            || (if let Some(old) = legacy {
                self.seen(&old)?
            } else {
                false
            })
        {
            return Err("tool_already_released");
        }
        Ok(lease)
    }
}

// The same WorkBuddy message ID spans several tool rounds. Hash the
// structured history, not wire whitespace, stream flags or map insertion
// order. Preserve array order and string bytes exactly.
fn history_key(v: &serde_json::Value) -> Hash {
    use sha2::{Digest, Sha256};
    fn feed(h: &mut Sha256, v: &serde_json::Value) {
        use serde_json::Value;
        match v {
            Value::Object(o) => {
                h.update([1]);
                h.update((o.len() as u64).to_le_bytes());
                let mut entries: Vec<_> = o.iter().collect();
                entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
                for (k, value) in entries {
                    h.update((k.len() as u64).to_le_bytes());
                    h.update(k.as_bytes());
                    feed(h, value);
                }
            }
            Value::Array(a) => {
                h.update([2]);
                h.update((a.len() as u64).to_le_bytes());
                for value in a {
                    feed(h, value)
                }
            }
            Value::String(s) => {
                h.update([3]);
                h.update((s.len() as u64).to_le_bytes());
                h.update(s.as_bytes());
            }
            _ => {
                h.update([4]);
                h.update(v.to_string().as_bytes());
                h.update([0]);
            }
        }
    }
    let mut h = Sha256::new();
    feed(&mut h, v);
    h.finalize().into()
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
    pub persistent: bool,
}
impl Identity {
    pub fn new(caller: &Hash, h: &HeaderMap) -> Result<Self, &'static str> {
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
        Ok(Self {
            lane,
            cache,
            persistent: convo.is_some(),
        })
    }
    pub fn receipt(
        &self,
        caller: &Hash,
        h: &HeaderMap,
        body: &[u8],
        messages: &serde_json::Value,
    ) -> Result<Option<(Hash, Option<Hash>)>, &'static str> {
        let scope = if self.persistent { &self.lane } else { caller };
        for k in [
            "idempotency-key",
            "x-conversation-message-id",
            "x-request-id",
            "x-conversation-request-id",
        ] {
            if let Some(s) = one(h, k)? {
                if k == "idempotency-key" {
                    return Ok(Some((
                        digest(&[scope, k.as_bytes(), s.as_bytes(), b""]),
                        None,
                    )));
                }
                let old = (k != "x-conversation-request-id")
                    .then(|| digest(&[scope, k.as_bytes(), s.as_bytes(), body]));
                let key = digest(&[
                    scope,
                    b"history-v2",
                    k.as_bytes(),
                    s.as_bytes(),
                    &history_key(messages),
                ]);
                return Ok(Some((key, old)));
            }
        }
        Ok(None)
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
    #[tokio::test]
    async fn concurrent_lease_cancels_cleanly_and_honors_legacy_receipts() {
        let dir = std::env::temp_dir().join(Uuid::new_v4().to_string());
        {
            let db = Arc::new(DeliveryDb::open(&dir).unwrap());
            let a = [11; 32];
            let b = [22; 32];
            let active = db.reserve(a, None).unwrap();
            assert!(matches!(db.reserve(a, None), Err("request_in_flight")));
            drop(active);
            db.reserve(a, None).unwrap().mark().await.unwrap();
            assert!(matches!(db.reserve(a, None), Err("tool_already_released")));
            assert!(matches!(
                db.reserve(b, Some(a)),
                Err("tool_already_released")
            ));
            drop(db.reserve(b, None).unwrap());
        }
        std::fs::remove_file(dir.join("delivery.redb")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
    #[test]
    fn request_only_ids_and_anonymous_idempotency() {
        let caller = [1; 32];
        let mut h = HeaderMap::new();
        h.insert("x-conversation-request-id", "req".parse().unwrap());
        let a = Identity::new(&caller, &h).unwrap();
        let b = Identity::new(&caller, &h).unwrap();
        assert_ne!(a.lane, b.lane);
        let req = serde_json::json!([{"role":"user","content":"hi"}]);
        let r = |i: &Identity, h: &HeaderMap, m: &serde_json::Value| {
            i.receipt(&caller, h, &[], m).unwrap().unwrap().0
        };
        assert_eq!(r(&a, &h, &req), r(&b, &h, &req));
        assert_ne!(r(&a, &h, &req), r(&b, &h, &serde_json::json!([])));
        h.insert("idempotency-key", "stable".parse().unwrap());
        assert_eq!(r(&a, &h, &req), r(&b, &h, &serde_json::json!([])));
    }
    #[test]
    fn session_scope() {
        let mut h = HeaderMap::new();
        h.insert("x-conversation-id", "thread".parse().unwrap());
        h.insert("x-conversation-message-id", "msg".parse().unwrap());
        let a = Identity::new(&[1; 32], &h).unwrap();
        let receipt = |s: &str| {
            a.receipt(
                &[1; 32],
                &h,
                s.as_bytes(),
                &serde_json::from_str(s).unwrap(),
            )
            .unwrap()
            .unwrap()
            .0
        };
        assert_ne!(receipt("[1]"), receipt("[2]"));
        assert_eq!(
            receipt(r#"[{"a":1,"b":2}]"#),
            receipt(r#"[{ "b":2, "a":1 }]"#)
        );
        h.insert("x-agent-id", "child".parse().unwrap());
        assert_ne!(a.lane, Identity::new(&[1; 32], &h).unwrap().lane);
        assert_ne!(a.lane, Identity::new(&[2; 32], &h).unwrap().lane);
    }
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
