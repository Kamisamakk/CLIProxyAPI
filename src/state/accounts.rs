//! Coalesce only overlapping directory reads. Never cache credentials on a timer.
use crate::config::{Account, Config, Hash};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};
use tokio::sync::OnceCell;
type Read = Result<Vec<Account>, &'static str>;
type Flight = OnceCell<Read>;

#[derive(Default)]
pub struct AccountSource(Mutex<Weak<Flight>>);
impl AccountSource {
    fn begin(&self) -> Result<Arc<Flight>, &'static str> {
        let mut slot = self.0.lock().map_err(|_| "no_access")?;
        if let Some(pending) = slot.upgrade().filter(|job| job.get().is_none()) {
            return Ok(pending);
        }
        let job = Arc::new(Flight::new());
        *slot = Arc::downgrade(&job);
        Ok(job)
    }

    pub async fn read(&self, cfg: &Arc<Config>) -> Read {
        let job = self.begin()?;
        job.get_or_init(|| async {
            let cfg = cfg.clone();
            tokio::task::spawn_blocking(move || cfg.accounts())
                .await
                .map_err(|_| "no_access")?
                .map_err(|_| "no_access")
        })
        .await;
        // Most lookups have a single waiter. Move its snapshot instead of
        // making a second copy of every credential. Concurrent waiters need
        // independent ordering, but share the disk read and decode.
        match Arc::try_unwrap(job) {
            Ok(done) => done.into_inner().ok_or("no_access")?,
            Err(shared) => shared.get().ok_or("no_access")?.clone(),
        }
    }
}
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

#[cfg(test)]
mod tests {
    use super::*;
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
    fn overlapping_reads_share_a_flight_but_the_next_turn_rechecks_disk() {
        let cache = AccountSource::default();
        let a = cache.begin().unwrap();
        assert!(Arc::ptr_eq(&a, &cache.begin().unwrap()));
        assert!(a.set(Err("no_access")).is_ok());
        let next = cache.begin().unwrap();
        assert!(!Arc::ptr_eq(&a, &next));
        drop(next);
        assert!(cache.0.lock().unwrap().upgrade().is_none());
    }
}
