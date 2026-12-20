//! A single delayed second tunnel may compete only BEFORE WS authentication.
//! The loser is dropped before the winning socket can see a request header.
use super::Setup;
use std::{
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

#[derive(Default)]
pub(super) struct Gate(Mutex<Option<Instant>>);
impl Gate {
    pub(super) const fn new() -> Self {
        Self(Mutex::new(None))
    }
    fn claim(&self) -> bool {
        let Ok(mut last) = self.0.lock() else {
            return false;
        };
        if last.is_some_and(|t| t.elapsed() < Duration::from_secs(30)) {
            return false;
        }
        *last = Some(Instant::now());
        true
    }
}
pub(super) type Demand = Option<oneshot::Receiver<()>>;
pub(super) async fn open<T, F: Future<Output = Result<T, Setup>>>(
    dial: impl Fn() -> F,
    demand: Demand,
    delay: Duration,
    gate: &Gate,
) -> Result<(T, &'static str), Setup> {
    let first = dial();
    tokio::pin!(first);
    let due = async {
        tokio::time::sleep(delay).await;
        if let Some(signal) = demand {
            return signal.await.is_ok();
        }
        true
    };
    tokio::select! {
        biased;
        r=&mut first => return r.map(|t|(t,"single")),
        needed=due => if !needed || !gate.claim(){return first.await.map(|t|(t,"single"))}
    }
    let second = dial();
    tokio::pin!(second);
    tokio::select! {
        biased;
        r=&mut first=>match r {
            Ok(t)=>Ok((t,"primary")),
            Err(Setup::Http)=>second.await.map(|t|(t,"alternate")),
            Err(e)=>Err(e)
        },
        r=&mut second=>match r {
            Ok(t)=>Ok((t,"alternate")),
            Err(_)=>first.await.map(|t|(t,"primary")),
        },
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    #[tokio::test]
    async fn backup_only_on_demand_and_rate_limited() {
        let gate = Gate::default();
        let attempts = Cell::new(0);
        let dial = || {
            let n = attempts.get() + 1;
            attempts.set(n);
            async move {
                if n == 1 {
                    std::future::pending::<()>().await;
                }
                Ok(n)
            }
        };
        let (tx, rx) = oneshot::channel();
        let request = open(dial, Some(rx), Duration::from_millis(1), &gate);
        tokio::pin!(request);
        assert!(
            tokio::time::timeout(Duration::from_millis(15), &mut request)
                .await
                .is_err()
        );
        assert_eq!(attempts.get(), 1);
        tx.send(()).unwrap();
        let r = tokio::time::timeout(Duration::from_secs(1), request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r, (2, "alternate"));
        assert!(!gate.claim());
    }
    #[tokio::test]
    async fn fast_success_or_rejection_never_opens_another_tunnel() {
        let gate = Gate::default();
        for reject in [false, true] {
            let count = Cell::new(0);
            let r = open(
                || {
                    count.set(count.get() + 1);
                    async {
                        if reject {
                            Err(Setup::Unavailable)
                        } else {
                            Ok(1)
                        }
                    }
                },
                None,
                Duration::ZERO,
                &gate,
            )
            .await;
            assert_eq!(r.is_err(), reject);
            assert_eq!(count.get(), 1);
        }
        assert!(gate.claim());
    }
}
