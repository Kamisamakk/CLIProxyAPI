//! Conversation ownership, bounded FIFO admission and local delivery receipts.
use crate::{
    config::{Hash, digest},
    protocol::History,
    transport::Parked,
};
use http::HeaderMap;
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde_json::Value;
use sha2::{Digest, Sha256};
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

// A handshake 401 is evidence about this credential revision only.
// Keep it as a last resort. Refreshed tokens bypass the cooldown.
#[derive(Default)]
pub struct Rejected(Mutex<HashMap<Hash, Instant>>);
impl Rejected {
    pub fn mark(&self, scope: Hash) {
        if let Ok(mut cache) = self.0.lock() {
            cache.insert(scope, Instant::now());
        }
    }
    pub fn rank(&self, choices: &mut [crate::config::Account]) {
        if let Ok(mut cache) = self.0.lock() {
            cache.retain(|_, t| t.elapsed() < Duration::from_secs(60));
            if !cache.is_empty() {
                choices.sort_by_key(|a| cache.contains_key(&a.scope));
            }
        }
    }
}

pub struct DeliveryDb(Database, Mutex<HashSet<Hash>>, AtomicU64);
pub type ReceiptKeys = (Hash, Vec<Hash>);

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
        legacy: impl IntoIterator<Item = Hash>,
    ) -> Result<Reservation, &'static str> {
        if !self.1.lock().map_err(|_| "receipt_read")?.insert(key) {
            return Err("request_in_flight");
        }
        let lease = Reservation {
            db: self.clone(),
            key,
        };
        for candidate in std::iter::once(key).chain(legacy) {
            if self.seen(&candidate)? {
                return Err("tool_already_released");
            }
        }
        Ok(lease)
    }
}

// Match the 0.2.0 structured encoding. Only assistant *message* fields
// can be omitted; keys inside results, schemas or user content are data.
pub(crate) fn feed(h: &mut Sha256, v: &Value, omit_reasoning: bool) {
    match v {
        Value::Object(o) => {
            h.update([1]);
            let mut entries: Vec<_> = o
                .iter()
                .filter(|(k, _)| {
                    !omit_reasoning || !matches!(k.as_str(), "reasoning" | "reasoning_content")
                })
                .collect();
            h.update((entries.len() as u64).to_le_bytes());
            entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
            for (k, value) in entries {
                h.update((k.len() as u64).to_le_bytes());
                h.update(k.as_bytes());
                feed(h, value, false);
            }
        }
        Value::Array(a) => {
            h.update([2]);
            h.update((a.len() as u64).to_le_bytes());
            for value in a {
                feed(h, value, false)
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

// Return the canonical identity and, only if different, the original
// history digest. Never clone a large transcript or sort an arbitrary array.
fn history_keys(messages: &Value) -> (Hash, Option<Hash>, Option<Hash>) {
    let mut h = Sha256::new();
    let Some(list) = messages.as_array() else {
        feed(&mut h, messages, false);
        return (h.finalize().into(), None, None);
    };
    h.update([2]);
    h.update((list.len() as u64).to_le_bytes());
    let mut prior = h.clone();
    let (changed, _, arguments_changed) = feed_list(&mut h, list, None, true);
    // Only legacy receipts use the pre-canonical argument representation.
    let before = arguments_changed.then(|| {
        feed_list(&mut prior, list, None, false);
        prior.finalize().into()
    });
    let old = changed.then(|| {
        let mut prev = Sha256::new();
        feed(&mut prev, messages, false);
        prev.finalize().into()
    });
    (h.finalize().into(), old, before)
}

// Hash only the history projected to the model. Prefix boundaries inside
// a single contiguous group of results are deliberately not eligible.
pub(crate) fn continuation_keys(list: &[Value], boundary: Option<usize>) -> (Hash, Option<Hash>) {
    let mut sha = Sha256::new();
    let (_, prefix, _) = feed_list(&mut sha, list, boundary, true);
    (sha.finalize().into(), prefix)
}

fn feed_list(
    h: &mut Sha256,
    list: &[Value],
    boundary: Option<usize>,
    normalize: bool,
) -> (bool, Option<Hash>, bool) {
    let mut arguments_changed = false;
    let mut prefix = None;
    let mut changed = false;
    let mut i = 0;
    while i < list.len() {
        if boundary == Some(i) {
            prefix = Some(h.clone().finalize().into());
        }
        let m = &list[i];
        if m["role"] != "tool" {
            let drop_fields = m["role"] == "assistant"
                && (m.get("reasoning").is_some() || m.get("reasoning_content").is_some());
            changed |= drop_fields;
            let canonical = if normalize && m["role"] == "assistant" && m["tool_calls"].is_array() {
                crate::protocol::canonical_calls(m)
            } else {
                None
            };
            arguments_changed |= canonical.is_some();
            feed(h, canonical.as_ref().unwrap_or(m), drop_fields);
            i += 1;
            continue;
        }
        let start = i;
        while i < list.len() && list[i]["role"] == "tool" {
            i += 1;
        }
        let group = &list[start..i];
        // Keep both the call ID and its result intact, reordering only the
        // adjacent tool messages of a single batch for the receipt digest.
        fn id(v: &Value) -> Option<&str> {
            v["tool_call_id"].as_str()
        }
        if group.is_sorted_by(|a, b| id(a) <= id(b)) {
            for result in group {
                feed(h, result, false)
            }
        } else {
            let mut refs: Vec<_> = group.iter().collect();
            refs.sort_by(|a, b| id(a).cmp(&id(b)));
            for result in refs {
                feed(h, result, false)
            }
            changed = true;
        }
    }
    (changed, prefix, arguments_changed)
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
        messages: &Value,
    ) -> Result<Option<ReceiptKeys>, &'static str> {
        let scope = if self.persistent { &self.lane } else { caller };
        const IDEM: &str = "idempotency-key";
        const MESSAGE: &str = "x-conversation-message-id";
        const REQUEST: &str = "x-conversation-request-id";
        const TRACE: &str = "x-request-id";
        if let Some(s) = one(h, IDEM)? {
            return Ok(Some((
                digest(&[scope, IDEM.as_bytes(), s.as_bytes(), b""]),
                Vec::new(),
            )));
        }
        let (current, prior) = if let Some(s) = one(h, MESSAGE)? {
            ((MESSAGE, s), (MESSAGE, s))
        } else {
            // 0.2.0 used the transport request ID first. Keep checking its
            // receipt on upgrades, but prefer the WorkBuddy ID on retries.
            let trace = one(h, TRACE)?.map(|s| (TRACE, s));
            let request = one(h, REQUEST)?.map(|s| (REQUEST, s));
            let Some(now) = request.or(trace) else {
                return Ok(None);
            };
            (now, trace.unwrap_or(now))
        };
        let (history, original, before) = history_keys(messages);
        let keyed = |(name, id): (&str, &str), history: &Hash| {
            digest(&[
                scope,
                b"history-v2",
                name.as_bytes(),
                id.as_bytes(),
                history,
            ])
        };
        let key = keyed(current, &history);
        let mut legacy = Vec::with_capacity(2);
        if let Some(old) = before.as_ref() {
            legacy.push(keyed(current, old));
        }
        if prior != current || original.is_some() {
            legacy.push(keyed(
                prior,
                original.as_ref().or(before.as_ref()).unwrap_or(&history),
            ));
        }
        if prior.0 != REQUEST {
            legacy.push(digest(&[
                scope,
                prior.0.as_bytes(),
                prior.1.as_bytes(),
                body,
            ]));
        }
        Ok(Some((key, legacy)))
    }
}

pub struct Link {
    pub socket: Parked,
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
    use serde_json::json;

    #[test]
    fn semantic_receipt_only_normalizes_transport_artifacts() {
        let mut headers = HeaderMap::new();
        headers.insert("x-conversation-id", "lane".parse().unwrap());
        headers.insert("x-conversation-message-id", "message".parse().unwrap());
        let caller = [4; 32];
        let lane = Identity::new(&caller, &headers).unwrap();
        let primary = |m: &Value| lane.receipt(&caller, &headers, &[], m).unwrap().unwrap().0;
        let history = json!([
            {"role":"user","content":"request"},
            {"role":"assistant","tool_calls":[{"id":"a"},{"id":"b"}]},
            {"role":"tool","tool_call_id":"b","content":"two"},
            {"role":"tool","tool_call_id":"a","content":"one"},
            {"role":"assistant","tool_calls":[{"id":"c"},{"id":"d"}]},
            {"role":"tool","tool_call_id":"d","content":"four"},
            {"role":"tool","tool_call_id":"c","content":"three"}
        ]);
        let key = primary(&history);
        let mut retry = history.clone();
        retry[1]["reasoning"] = json!("visible summary");
        retry[4]["reasoning_content"] = json!("other summary");
        retry.as_array_mut().unwrap().swap(2, 3);
        retry.as_array_mut().unwrap().swap(5, 6);
        assert_eq!(primary(&retry), key);
        assert_eq!(history[2]["tool_call_id"], "b");

        // Different IDs and values, the caller's tool order, and the
        // boundary between two tool batches remain semantically significant.
        let mut edited = history.clone();
        edited[2]["tool_call_id"] = json!("another");
        assert_ne!(primary(&edited), key);
        edited[1]["tool_calls"][1]["id"] = json!("another");
        assert_ne!(primary(&edited), key);
        for (path, value) in [
            ("/2/content", json!("updated")),
            ("/1/tool_calls", json!([{"id":"b"},{"id":"a"}])),
            ("/0/content", json!("other")),
        ] {
            let mut altered = history.clone();
            *altered.pointer_mut(path).unwrap() = value;
            assert_ne!(primary(&altered), key);
        }
        let mut crossed = history.clone();
        crossed.as_array_mut().unwrap().swap(2, 5);
        assert_ne!(primary(&crossed), key);
        assert_ne!(
            primary(&json!([{"role":"user","content":[{"reasoning":"a"}]}])),
            primary(&json!([{"role":"user","content":[{"reasoning":"b"}]}]))
        );
        assert_ne!(
            primary(&json!([{"role":"tool","tool_call_id":"a","content":[1,2]}])),
            primary(&json!([{"role":"tool","tool_call_id":"a","content":[2,1]}]))
        );
    }

    #[test]
    fn receipt_prefers_stable_ids_and_reads_previous_formats() {
        fn vector(hex: &str) -> Hash {
            std::array::from_fn(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap())
        }
        let caller = [9; 32];
        let raw=br#"{"messages":[{"role":"assistant","content":"ok","reasoning":"abc"},{"role":"tool","tool_call_id":"b","content":"two"},{"role":"tool","tool_call_id":"a","content":"one"}]}"#;
        let request: Value = serde_json::from_slice(raw).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", "trace".parse().unwrap());
        headers.insert("x-conversation-request-id", "request".parse().unwrap());
        let receipt = |h: &HeaderMap| {
            Identity::new(&caller, h)
                .unwrap()
                .receipt(&caller, h, raw, &request["messages"])
                .unwrap()
                .unwrap()
        };
        let (key, legacy) = receipt(&headers);
        // Fixed fixtures from the v1 byte-based and 0.2.0 structured encodings.
        let v1 = vector("d273ebdb811ba08790c19ca04a3c87b9db3e659682f00f6d95b361c1ea77ed90");
        let v2 = vector("43cf8054237b21d0e8e0788de6a201084ca2fa4c8cc3c4d37c77a1cf1009840e");
        assert_eq!(legacy, vec![v2, v1]);
        headers.insert("x-request-id", "retry".parse().unwrap());
        assert_eq!(receipt(&headers).0, key);
        headers.insert("x-conversation-message-id", "stable".parse().unwrap());
        let message = receipt(&headers).0;
        assert_ne!(message, key);
        headers.insert("x-conversation-request-id", "fresh".parse().unwrap());
        assert_eq!(receipt(&headers).0, message);
        headers.insert("idempotency-key", "same".parse().unwrap());
        let idem = receipt(&headers).0;
        headers.insert("x-conversation-message-id", "changed".parse().unwrap());
        assert_eq!(receipt(&headers).0, idem);
        assert_ne!(idem, message);
    }
    #[test]
    fn auth_failure_defers_only_the_same_revision() {
        let account = |rev| crate::config::Account {
            scope: [rev; 32],
            token: String::new(),
            account: String::new(),
        };
        let rejected = Rejected::default();
        rejected.mark([1; 32]);
        let mut a = [account(1), account(2), account(3)];
        rejected.rank(&mut a);
        assert_eq!(a.map(|x| x.scope[0]), [2, 3, 1]);
        let mut rotated = [account(4), account(2)];
        rejected.rank(&mut rotated);
        assert_eq!(rotated[0].scope, [4; 32]);
        rejected
            .0
            .lock()
            .unwrap()
            .insert([1; 32], Instant::now() - Duration::from_secs(61));
        let mut a = [account(1), account(2)];
        rejected.rank(&mut a);
        assert_eq!(a[0].scope, [1; 32]);
    }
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
            assert!(matches!(
                db.reserve(b, [[33; 32], a]),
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
