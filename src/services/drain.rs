use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::sync::Notify;

#[derive(Clone, Default)]
pub struct Drain {
    inner: Arc<DrainInner>,
}

#[derive(Default)]
struct DrainInner {
    active: AtomicUsize,
    idle: Notify,
}

pub struct DrainGuard {
    inner: Arc<DrainInner>,
}

impl Drain {
    /// Starts tracking one unit of background work.
    pub fn guard(&self) -> DrainGuard {
        self.inner.active.fetch_add(1, Ordering::AcqRel);
        DrainGuard {
            inner: self.inner.clone(),
        }
    }

    /// Waits until all tracked work is complete, or returns false at the limit.
    pub async fn wait(&self, limit: Duration) -> bool {
        tokio::time::timeout(limit, async {
            loop {
                let notified = self.inner.idle.notified();
                if self.inner.active.load(Ordering::Acquire) == 0 {
                    return;
                }
                notified.await;
            }
        })
        .await
        .is_ok()
    }
}

impl Drop for DrainGuard {
    fn drop(&mut self) {
        if self.inner.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            // Wake all current shutdown waiters and retain a permit for a
            // waiter that is between checking the counter and awaiting.
            self.inner.idle.notify_waiters();
            self.inner.idle.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wait_observes_tracked_work_and_timeout() {
        let drain = Drain::default();
        let guard = drain.guard();
        assert!(!drain.wait(Duration::from_millis(1)).await);
        drop(guard);
        assert!(drain.wait(Duration::from_secs(1)).await);
    }
}
