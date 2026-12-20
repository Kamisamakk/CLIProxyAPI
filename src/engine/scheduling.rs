//! Limit simultaneous large JSON and hashing jobs without holding a permit
//! across network or client waits. Small turns stay on the async fast path.
pub struct WorkBudget(tokio::sync::Semaphore);
impl WorkBudget {
    pub fn new() -> Self {
        let slots = std::thread::available_parallelism()
            .map_or(2, |n| n.get().saturating_sub(1).clamp(1, 4));
        Self(tokio::sync::Semaphore::new(slots))
    }
    pub async fn run<T>(&self, heavy: bool, work: impl FnOnce() -> T) -> T {
        if !heavy {
            return work();
        }
        let _permit = self
            .0
            .acquire()
            .await
            .expect("local work budget is never closed");
        tokio::task::block_in_place(work)
    }
}
