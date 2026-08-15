//! The worker runtime: the loop that claims tasks, runs handlers, and acks.
//!
//! # Batch size is concurrency
//!
//! [`Config::concurrency`] is both the claim batch size and the number of
//! handlers that run at the same time. This is one value on purpose. A worker
//! that claimed 10 tasks and ran them one after the other would let task 10's
//! lease run out while tasks 1 to 9 were busy. A second worker would then claim
//! task 10, and the worker would make the duplicate delivery that the rest of
//! this design exists to prevent.
//!
//! # Two ways to lose a task, neither of them acks
//!
//! Each running handler has a guard beside it ([`lease_guard`]). The guard ends
//! the handler for one of two reasons:
//!
//! - **The lease was stolen.** A heartbeat came back [`Error::Fenced`], so the
//!   task now belongs to another worker (PLAN.md F2).
//! - **The local deadline passed.** The heartbeat hung, so the worker cannot
//!   know if it still holds the lease (PLAN.md F13).
//!
//! The guard wins the `select!` in both cases and the handler future is
//! dropped, which cancels it. Neither path acks and neither path is a retry:
//! losing a lease is not a transient error.
//!
//! The local deadline is a monotonic [`Instant`] and it is the one clock a
//! worker is permitted to read. It only ever stops work early, and it never
//! feeds a claim decision, so PLAN.md F5 stays true.

use crate::failpoint;
use crate::store::Store;
use crate::types::*;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::Instant;

/// Any error a handler wants to report. Boxed so a handler can use `?` on
/// whatever it likes. The text becomes the task's `last_error`.
pub type HandlerError = Box<dyn std::error::Error + Send + Sync>;
pub type HandlerResult = std::result::Result<(), HandlerError>;

pub type BoxFuture = Pin<Box<dyn Future<Output = HandlerResult> + Send>>;
type Handler = Arc<dyn Fn(Task) -> BoxFuture + Send + Sync>;

/// Counters for the tests and for the Section 6 verifier.
///
/// `fenced_acks` is the one that matters. PLAN.md 6.3: a chaos run that ends
/// with `fenced_acks == 0` never reached the zombie window, so it proves
/// nothing about F2 and the harness must fail it.
#[derive(Debug, Default)]
pub struct Metrics {
    pub claimed: AtomicU64,
    pub acked: AtomicU64,
    pub nacked: AtomicU64,
    /// Acks the store refused because the lease had moved on (F2).
    pub fenced_acks: AtomicU64,
    /// Handlers cancelled because a heartbeat was fenced (F2).
    pub lease_lost: AtomicU64,
    /// Handlers cancelled by the local monotonic deadline (F13).
    pub deadline_hits: AtomicU64,
}

impl Metrics {
    fn bump(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub queue: String,
    /// Written to `lease_owner`. Diagnostic only: fencing uses the epoch, never
    /// the owner name, so a repeated owner name cannot break correctness.
    pub owner: String,
    pub lease_ttl: Duration,
    /// Claim batch size **and** handler concurrency. See the module docs.
    pub concurrency: usize,
    /// First wait after an empty claim. Doubles up to `max_poll_interval`.
    pub poll_interval: Duration,
    pub max_poll_interval: Duration,
    /// Wait before a failed task is visible again.
    // ponytail: one flat value. Phase 5.1 makes this the base of
    // `rand(0, min(cap, base * 2^attempts))`, which is what F8 asks for.
    pub retry_backoff: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            queue: DEFAULT_QUEUE.into(),
            owner: format!("worker-{}", std::process::id()),
            lease_ttl: Duration::from_secs(30),
            concurrency: 8,
            poll_interval: Duration::from_millis(100),
            max_poll_interval: Duration::from_secs(2),
            retry_backoff: Duration::from_secs(5),
        }
    }
}

pub struct Worker<S: Store> {
    store: Arc<S>,
    cfg: Arc<Config>,
    handlers: HashMap<String, Handler>,
    metrics: Arc<Metrics>,
}

impl<S: Store> Worker<S> {
    pub fn new(store: Arc<S>, cfg: Config) -> Self {
        Self {
            store,
            cfg: Arc::new(cfg),
            handlers: HashMap::new(),
            metrics: Arc::new(Metrics::default()),
        }
    }

    /// Attach a handler to a task `kind`. A task whose kind has no handler is
    /// nacked, so it retries and then dead-letters. It is not silently acked.
    pub fn register<F, Fut>(mut self, kind: impl Into<String>, f: F) -> Self
    where
        F: Fn(Task) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.handlers
            .insert(kind.into(), Arc::new(move |t| Box::pin(f(t))));
        self
    }

    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    /// Poll until cancelled. This never returns on its own: a worker stops
    /// because its process stops, which is exactly what the chaos harness does
    /// to it.
    ///
    /// A claim that fails is reported and retried. A worker that gave up on the
    /// first database hiccup would leave its tasks to time out.
    pub async fn run(&self) {
        let mut idle = self.cfg.poll_interval;
        loop {
            // Read before the call, not after. The store starts the lease when
            // it processes the claim, which is at or after this instant, so a
            // deadline measured from here can only ever be early.
            let claimed_at = Instant::now();
            let batch = match self
                .store
                .claim(
                    &self.cfg.queue,
                    &self.cfg.owner,
                    self.cfg.lease_ttl,
                    self.cfg.concurrency,
                )
                .await
            {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("rivet: claim failed: {e}");
                    tokio::time::sleep(idle).await;
                    continue;
                }
            };

            if batch.is_empty() {
                tokio::time::sleep(idle).await;
                idle = (idle * 2).min(self.cfg.max_poll_interval);
                continue;
            }
            idle = self.cfg.poll_interval;
            Metrics::bump(&self.metrics.claimed, batch.len() as u64);
            // Dies holding a fresh lease. The task must come back on its own,
            // by the lease running out, because nothing here will nack it (F1).
            failpoint::fire("after_claim");

            let mut set = JoinSet::new();
            for task in batch {
                set.spawn(run_one(
                    self.store.clone(),
                    self.cfg.clone(),
                    self.metrics.clone(),
                    self.handlers.get(&task.kind).cloned(),
                    task,
                    claimed_at,
                ));
            }
            while set.join_next().await.is_some() {}
        }
    }
}

/// Why the guard ended the handler.
#[derive(Debug, Clone, Copy)]
enum LeaseEnd {
    /// A heartbeat was fenced: another worker owns this task now.
    Stolen,
    /// The local deadline passed: the heartbeat hung and the lease may be gone.
    Deadline,
}

async fn run_one<S: Store>(
    store: Arc<S>,
    cfg: Arc<Config>,
    metrics: Arc<Metrics>,
    handler: Option<Handler>,
    task: Task,
    claimed_at: Instant,
) {
    let (id, epoch) = (task.id, task.lease_epoch);

    let Some(handler) = handler else {
        let why = Error::NoHandler(task.kind).to_string();
        nack(&*store, &cfg, &metrics, id, epoch, &why).await;
        return;
    };

    // The guard and the handler race. Dropping the loser cancels it, which is
    // how a fenced worker stops touching the task.
    let outcome = tokio::select! {
        result = handler(task) => match result {
            Ok(()) => Ok(()),
            Err(e) => Err(e.to_string()),
        },
        end = lease_guard(&*store, &cfg, id, epoch, claimed_at) => {
            match end {
                LeaseEnd::Stolen => Metrics::bump(&metrics.lease_lost, 1),
                LeaseEnd::Deadline => Metrics::bump(&metrics.deadline_hits, 1),
            }
            // No ack and no nack. The task is not ours. A nack would also have
            // to reach a store that has just proved slow or hostile, and the
            // lease releases the task on its own anyway.
            return;
        }
    };

    match outcome {
        // The money window (PLAN.md W2). The effect is done and the queue does
        // not know it yet, so the next delivery runs the handler again. Only
        // the idempotency key stops that from making a second effect.
        Ok(()) => {
            failpoint::fire("after_effect_before_ack");
            match store.ack(id, epoch).await {
                Ok(()) => Metrics::bump(&metrics.acked, 1),
                // The handler finished but the lease had already gone. The effect
                // is safe because it carries the idempotency key; the queue state
                // is safe because the store refused this write.
                Err(Error::Fenced { .. }) => Metrics::bump(&metrics.fenced_acks, 1),
                Err(e) => eprintln!("rivet: ack of task {id} failed: {e}"),
            }
        }
        Err(why) => nack(&*store, &cfg, &metrics, id, epoch, &why).await,
    }
}

async fn nack<S: Store>(
    store: &S,
    cfg: &Config,
    metrics: &Metrics,
    id: TaskId,
    epoch: i64,
    why: &str,
) {
    match store.nack(id, epoch, why, cfg.retry_backoff).await {
        Ok(()) => Metrics::bump(&metrics.nacked, 1),
        Err(Error::Fenced { .. }) => Metrics::bump(&metrics.lease_lost, 1),
        Err(e) => eprintln!("rivet: nack of task {id} failed: {e}"),
    }
}

/// Hold the lease for as long as the handler needs it, and report the moment
/// that stops being possible.
///
/// The deadline moves forward only on a heartbeat that came back. A heartbeat
/// that hangs therefore lets the deadline arrive, which is F13.
async fn lease_guard<S: Store>(
    store: &S,
    cfg: &Config,
    id: TaskId,
    epoch: i64,
    claimed_at: Instant,
) -> LeaseEnd {
    let ttl = cfg.lease_ttl;
    // A third of the lease gives two spare beats before the lease runs out.
    let interval = (ttl / 3).max(Duration::from_millis(1));
    let mut deadline = claimed_at + ttl;
    let mut next_beat = claimed_at + interval;

    loop {
        tokio::time::sleep_until(next_beat.min(deadline)).await;
        if Instant::now() >= deadline {
            return LeaseEnd::Deadline;
        }

        // Dies with the lease still live and a handler still running. Another
        // worker takes the task when the lease runs out (F1, and the zombie
        // window in F2 if this process is only stopped and not dead).
        failpoint::fire("during_heartbeat");

        // Again: read before the call. The store extends from its own clock at
        // or after this instant, so the local deadline stays the earlier one.
        let sent = Instant::now();
        match tokio::time::timeout_at(deadline, store.heartbeat(id, epoch, ttl)).await {
            Ok(Ok(())) => {
                deadline = sent + ttl;
                next_beat = sent + interval;
            }
            Ok(Err(Error::Fenced { .. })) => return LeaseEnd::Stolen,
            // Something transient. Keep trying: the deadline is the backstop,
            // and it is already running.
            Ok(Err(e)) => {
                eprintln!("rivet: heartbeat of task {id} failed: {e}");
                next_beat = Instant::now() + interval;
            }
            // The heartbeat itself did not come back before the deadline.
            Err(_) => return LeaseEnd::Deadline,
        }
    }
}
