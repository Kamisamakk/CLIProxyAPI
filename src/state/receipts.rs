//! Durable write-before-delivery, with an in-memory reservation until commit.
use crate::config::{Hash, digest};
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::{
    collections::HashSet,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};
#[cfg(test)]
use uuid::Uuid;
const RECEIPTS: TableDefinition<&[u8], u64> = TableDefinition::new("released_v1");
const RETENTION: u64 = 900;
const BINDINGS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("tool_binding_v2");

/// The outbound logical operation is provider-independent; its subsequent
/// results must return to the exact provider, model and account that issued it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Binding {
    pub route: Hash,
    pub owner: Hash,
    pub group: Hash,
}
impl Binding {
    pub fn group(keys: &[Hash]) -> Hash {
        let mut ids = keys.to_vec();
        ids.sort_unstable();
        digest(&[b"tool-group-v2", ids.as_flattened()])
    }
    pub fn key(lane: &Hash, id: &str) -> Hash {
        digest(&[b"tool-result-v2", lane, id.as_bytes()])
    }
    fn bytes(self, until: u64) -> [u8; 104] {
        let mut out = [0; 104];
        out[..8].copy_from_slice(&until.to_le_bytes());
        out[8..40].copy_from_slice(&self.route);
        out[40..72].copy_from_slice(&self.owner);
        out[72..].copy_from_slice(&self.group);
        out
    }
    fn read(v: &[u8]) -> Result<(u64, Self), &'static str> {
        if v.len() != 104 {
            return Err("receipt_read");
        }
        Ok((
            u64::from_le_bytes(v[..8].try_into().unwrap()),
            Self {
                route: v[8..40].try_into().unwrap(),
                owner: v[40..72].try_into().unwrap(),
                group: v[72..].try_into().unwrap(),
            },
        ))
    }
}
pub struct DeliveryDb {
    store: Database,
    pending: Mutex<HashSet<Hash>>,
    next_cleanup: AtomicU64,
    legacy_until: u64,
}
// This lease covers the gap between lookup and durable commit, including
// anonymous clients and canceled waiters on a still-running disk transaction.
pub struct Reservation {
    db: Arc<DeliveryDb>,
    key: Hash,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.db.pending.lock() {
            pending.remove(&self.key);
        }
    }
}
#[cfg(test)]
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
        // The database is exclusively owned. This binary only writes canonical
        // keys. Stop computing obsolete aliases after the last inherited expiry.
        let legacy_until = {
            let table = txn.open_table(RECEIPTS).map_err(|_| "receipt_init")?;
            let mut last = 0;
            for row in table.iter().map_err(|_| "receipt_init")? {
                let (_, until) = row.map_err(|_| "receipt_init")?;
                last = last.max(until.value());
            }
            last
        };
        txn.open_table(BINDINGS).map_err(|_| "receipt_init")?;
        txn.commit().map_err(|_| "receipt_init")?;
        Ok(Self {
            store: db,
            pending: Mutex::default(),
            next_cleanup: AtomicU64::new(0),
            legacy_until,
        })
    }
    fn now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }
    pub fn has_legacy(&self) -> bool {
        self.legacy_until > Self::now()
    }
    #[cfg(test)]
    fn seen(&self, k: &Hash) -> Result<bool, &'static str> {
        self.any_seen(std::iter::once(*k))
    }
    fn any_seen(&self, keys: impl Iterator<Item = Hash>) -> Result<bool, &'static str> {
        let tx = self.store.begin_read().map_err(|_| "receipt_read")?;
        let table = tx.open_table(RECEIPTS).map_err(|_| "receipt_read")?;
        let now = Self::now();
        for k in keys {
            if table
                .get(&k[..])
                .map_err(|_| "receipt_read")?
                .is_some_and(|v| v.value() > now)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
    // Check each batch even when the caller appended another user message.
    // No plaintext names or arguments are persisted. One read snapshot per turn.
    pub fn check_history(
        &self,
        lane: &Hash,
        messages: &[serde_json::Value],
        route: Hash,
        pending: Option<Binding>,
    ) -> Result<(Option<Hash>, bool), &'static str> {
        let mut owner = None;
        let mut final_bound = false;
        let mut bindings = None;
        let now = Self::now();
        let mut pos = 0;
        let mut last_group = None;
        while pos < messages.len() {
            if messages[pos]["role"] != "tool" {
                pos += 1;
                continue;
            }
            let mut keys = Vec::new();
            while pos < messages.len() && messages[pos]["role"] == "tool" {
                if keys.len() >= crate::protocol::MAX_CALLS {
                    return Err("invalid_tool_call");
                }
                let id = messages[pos]["tool_call_id"]
                    .as_str()
                    .ok_or("invalid_tool_call")?;
                keys.push(Binding::key(lane, id));
                pos += 1;
            }
            let group = Binding::group(&keys);
            last_group = Some(group);
            final_bound = false;
            if let Some(bound) = pending
                && bound.group == group
            {
                if route != bound.route || owner.is_some_and(|o| o != bound.owner) {
                    return Err("tool_route_conflict");
                }
                owner = Some(bound.owner);
                final_bound = true;
                continue;
            }
            if bindings.is_none() {
                let tx = self.store.begin_read().map_err(|_| "receipt_read")?;
                bindings = Some(tx.open_table(BINDINGS).map_err(|_| "receipt_read")?);
            }
            let table = bindings.as_ref().ok_or("receipt_read")?;
            for k in keys {
                if let Some(v) = table.get(&k[..]).map_err(|_| "receipt_read")? {
                    let (until, stored) = Binding::read(v.value())?;
                    if until <= now {
                        continue;
                    }
                    if stored.group != group {
                        return Err("invalid_tool_call");
                    }
                    if route != stored.route || owner.is_some_and(|o| o != stored.owner) {
                        return Err("tool_route_conflict");
                    }
                    owner = Some(stored.owner);
                    final_bound = true;
                }
            }
        }
        if messages.last().is_some_and(|m| m["role"] == "tool")
            && pending.is_some_and(|b| Some(b.group) != last_group)
        {
            return Err("invalid_tool_call");
        }
        Ok((owner, final_bound))
    }
    pub async fn release(
        self: &Arc<Self>,
        lease: Option<Reservation>,
        binding: Option<(Binding, Vec<Hash>)>,
    ) -> Result<(), &'static str> {
        if lease.is_none() && binding.is_none() {
            return Ok(());
        }
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            db.write(lease.as_ref().map(|r| &r.key), binding, Self::now())
        })
        .await
        .map_err(|_| "receipt_write")?
    }
    #[cfg(test)]
    fn record(&self, k: &Hash, now: u64) -> Result<(), &'static str> {
        self.write(Some(k), None, now)
    }
    fn write(
        &self,
        key: Option<&Hash>,
        binding: Option<(Binding, Vec<Hash>)>,
        now: u64,
    ) -> Result<(), &'static str> {
        let tx = self.store.begin_write().map_err(|_| "receipt_write")?;
        let sweep = now >= self.next_cleanup.load(Ordering::Relaxed);
        if let Some(k) = key {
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
            if sweep && table.len().map_err(|_| "receipt_read")? >= 128 {
                table
                    .retain(|_, until| until > now)
                    .map_err(|_| "receipt_cleanup")?;
            }
            table
                .insert(&k[..], now + RETENTION)
                .map_err(|_| "receipt_write")?;
        }
        if let Some((claim, keys)) = binding {
            let mut table = tx.open_table(BINDINGS).map_err(|_| "receipt_write")?;
            if sweep && table.len().map_err(|_| "receipt_read")? >= 128 {
                table
                    .retain(|_, v| Binding::read(v).is_ok_and(|(until, _)| until > now))
                    .map_err(|_| "receipt_cleanup")?;
            }
            let value = claim.bytes(now + RETENTION);
            for k in keys {
                if let Some(v) = table.get(&k[..]).map_err(|_| "receipt_read")?
                    && Binding::read(v.value())?.0 > now
                {
                    return Err("tool_already_released");
                }
                table
                    .insert(&k[..], &value[..])
                    .map_err(|_| "receipt_write")?;
            }
        }
        tx.commit().map_err(|_| "receipt_write")?;
        if sweep {
            self.next_cleanup
                .store(now.saturating_add(60), Ordering::Relaxed)
        }
        Ok(())
    }
    pub fn reserve(
        self: &Arc<Self>,
        key: Hash,
        legacy: impl IntoIterator<Item = Hash>,
    ) -> Result<Reservation, &'static str> {
        if !self.pending.lock().map_err(|_| "receipt_read")?.insert(key) {
            return Err("request_in_flight");
        }
        let lease = Reservation {
            db: self.clone(),
            key,
        };
        if self.any_seen(std::iter::once(key).chain(legacy))? {
            return Err("tool_already_released");
        }
        Ok(lease)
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
            assert!(!db.has_legacy());
            assert!(!db.seen(&key).unwrap());
            db.record(&key, now).unwrap();
        }
        {
            let db = DeliveryDb::open(&dir).unwrap();
            assert!(db.has_legacy());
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
}
