//! A cancel is tied to the execution running when it was requested. A retry keeps that
//! execution's permit until the server has acknowledged the last CancelRequest.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use spelaion_driver_api::{DriverError, Result};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};
use tokio_postgres::Client;

/// How long a cancel waits before it asks again, each time longer, then every [`THEN_EVERY`]
/// while the statement runs. A request can reach the server before the statement does, or another
/// server behind the same address (SpelaionDB's SDB-852 and SDB-856).
const ASK_AGAIN_AFTER: [Duration; 5] = [
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(800),
    Duration::from_millis(1600),
    Duration::from_millis(3200),
];
const THEN_EVERY: Duration = Duration::from_secs(5);

/// The waits between one request and the next.
pub fn waits() -> impl Iterator<Item = Duration> {
    ASK_AGAIN_AFTER
        .into_iter()
        .chain(std::iter::repeat(THEN_EVERY))
}

#[derive(Default)]
pub struct Order {
    gate: Arc<AsyncMutex<()>>,
    state: Mutex<State>,
    failed: AtomicBool,
}

#[derive(Default)]
struct State {
    submitted: u64,
    cancelled_up_to: u64,
    active: Option<Arc<Active>>,
}

pub struct Active {
    _permit: OwnedMutexGuard<()>,
    cancelled: AtomicBool,
    finished: AtomicBool,
    ended: Notify,
}

impl Active {
    fn new(permit: OwnedMutexGuard<()>) -> Arc<Self> {
        Arc::new(Self {
            _permit: permit,
            cancelled: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            ended: Notify::new(),
        })
    }

    pub fn finished(&self) -> bool {
        self.finished.load(Ordering::SeqCst)
    }

    /// Waits for the execution to end, `limit` at most: whoever waits holds its permit.
    pub async fn ended_within(&self, limit: Duration) {
        // The permit `notify_one` leaves covers an end before this wait: one task asks at a time.
        if !self.finished() {
            let _ = tokio::time::timeout(limit, self.ended.notified()).await;
        }
    }
}

pub struct Execution {
    order: Arc<Order>,
    active: Arc<Active>,
}

impl Execution {
    /// If preparation or catalog lookup was in flight, no user statement needs to run.
    pub fn check(&self) -> Result<()> {
        if self.active.cancelled.load(Ordering::SeqCst) {
            Err(DriverError::Cancelled)
        } else {
            Ok(())
        }
    }
}

impl Drop for Execution {
    fn drop(&mut self) {
        let mut state = self.order.state.lock().expect("execution lock poisoned");
        self.active.finished.store(true, Ordering::SeqCst);
        self.active.ended.notify_one();
        state.active = None;
    }
}

impl Order {
    pub fn fail(&self) {
        self.failed.store(true, Ordering::SeqCst);
    }

    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    /// Every command that sends SQL takes the same permit. In particular, catalog work
    /// must wait if a cancel for an earlier execution is still on its way to the server.
    pub async fn lock(&self, client: &Client) -> Result<OwnedMutexGuard<()>> {
        let permit = self.gate.clone().lock_owned().await;
        loop {
            if self.failed() || client.is_closed() {
                return Err(DriverError::Connection("the connection is closed".into()));
            }
            // A dropped stream or preparation can leave responses to drain. Do not make
            // a new execution cancellable while the previous one is still on the backend.
            if client.transaction_status().is_some() {
                return Ok(permit);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    pub async fn start(self: &Arc<Self>, client: &Client) -> Result<Execution> {
        let id = {
            let mut state = self.state.lock().expect("execution lock poisoned");
            state.submitted += 1;
            state.submitted
        };
        let permit = self.lock(client).await?;
        let mut state = self.state.lock().expect("execution lock poisoned");
        if id <= state.cancelled_up_to {
            return Err(DriverError::Cancelled);
        }
        let active = Active::new(permit);
        state.active = Some(active.clone());
        Ok(Execution {
            order: self.clone(),
            active,
        })
    }

    /// The execution to stop, unless there is none or a task is already asking for it.
    pub fn cancel(&self) -> Option<Arc<Active>> {
        let mut state = self.state.lock().expect("execution lock poisoned");
        state.cancelled_up_to = state.submitted;
        let active = state.active.as_ref()?;
        if active.cancelled.swap(true, Ordering::SeqCst) {
            return None;
        }
        Some(active.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_cancel_keeps_the_permit_after_the_execution_has_ended() {
        let order = Arc::new(Order::default());
        let permit = order.gate.clone().lock_owned().await;
        let active = Active::new(permit);
        order.state.lock().unwrap().active = Some(active.clone());
        let execution = Execution {
            order: order.clone(),
            active,
        };
        let cancelling = order.cancel().unwrap();
        assert!(matches!(execution.check(), Err(DriverError::Cancelled)));
        drop(execution);
        assert!(cancelling.finished());
        assert!(order.cancel().is_none());
        assert!(order.gate.try_lock().is_err());
        drop(cancelling);
        assert!(order.gate.try_lock().is_ok());
    }

    #[tokio::test]
    async fn one_task_asks_and_an_end_before_its_wait_is_not_missed() {
        let order = Arc::new(Order::default());
        let permit = order.gate.clone().lock_owned().await;
        let active = Active::new(permit);
        order.state.lock().unwrap().active = Some(active.clone());
        let execution = Execution {
            order: order.clone(),
            active,
        };
        let asking = order.cancel().unwrap();
        assert!(order.cancel().is_none());
        // It ended before the wait began: the wait does not last.
        drop(execution);
        tokio::time::timeout(
            Duration::from_secs(5),
            asking.ended_within(Duration::from_secs(60)),
        )
        .await
        .expect("the end was missed");
    }
}
