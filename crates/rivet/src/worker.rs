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

/// The prefix a worker prints when the store refuses one of its acks. The chaos
/// harness counts these lines on the stderr of its children, so the two sides
/// share this constant instead of each spelling the text out (PLAN.md 6.3).
pub const FENCED_ACK_MARKER: &str = "rivet: fenced ack";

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
    /// The first wait after a handler error. Each attempt doubles the window
    /// that the wait comes from. See [`backoff`].
    pub retry_backoff: Duration,
    /// The largest wait between two attempts.
    pub retry_backoff_cap: Duration,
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
            retry_backoff_cap: Duration::from_secs(60),
        }
    }
}

/// The wait before the next attempt: `rand(0, min(cap, base * 2^n))`, where
/// `n` counts the attempts that already happened (PLAN.md F8).
///
/// The random part is the point. Without it, every task that failed in the same
/// sweep comes back in the same sweep, and the same storm repeats until the
/// attempts run out.
///
/// The random part comes from the task id and the attempt number, and not from
/// a generator or a clock. Two tasks that fail together get two different
/// waits, which is what F8 asks for, and one task keeps the same wait if you
/// run the same chaos seed again.
///
/// This gives a `Duration`. The store still adds it to its own `now()`, so the
/// worker clock has no part in the decision (F5).
pub fn backoff(base: Duration, cap: Duration, id: TaskId, attempts: i32) -> Duration {
    // 31 keeps the shift inside u32 and the window is at the cap long before.
    let n = attempts.clamp(1, 31) as u32 - 1;
    let window = base.saturating_mul(1u32 << n).min(cap);

    // The SplitMix64 finalizer. It is a good mixer and it is four lines, which
    // is all that a jitter value needs.
    let mut z = (id as u64) ^ ((attempts as u64) << 48);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    // 53 bits is the full mantissa of an f64, so this fraction covers [0, 1).
    window.mul_f64((z >> 11) as f64 / (1u64 << 53) as f64)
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
    let (id, epoch, attempts) = (task.id, task.lease_epoch, task.attempts);

    let Some(handler) = handler else {
        let why = Error::NoHandler(task.kind).to_string();
        nack(&*store, &cfg, &metrics, id, epoch, attempts, &why).await;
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
            // The same window, but this worker lives through it. See
            // `failpoint::stall`: it is how a chaos run reaches a stale ack.
            failpoint::stall("stall_before_ack").await;
            match store.ack(id, epoch).await {
                Ok(()) => Metrics::bump(&metrics.acked, 1),
                // The handler finished but the lease had already gone. The effect
                // is safe because it carries the idempotency key; the queue state
                // is safe because the store refused this write.
                Err(Error::Fenced { .. }) => {
                    Metrics::bump(&metrics.fenced_acks, 1);
                    // The chaos harness counts these lines. A worker that is
                    // killed cannot report a counter at exit, and this is the
                    // number the whole run is judged on (PLAN.md 6.3).
                    eprintln!("{FENCED_ACK_MARKER} task {id} epoch {epoch}");
                }
                Err(e) => eprintln!("rivet: ack of task {id} failed: {e}"),
            }
        }
        Err(why) => nack(&*store, &cfg, &metrics, id, epoch, attempts, &why).await,
    }
}

async fn nack<S: Store>(
    store: &S,
    cfg: &Config,
    metrics: &Metrics,
    id: TaskId,
    epoch: i64,
    attempts: i32,
    why: &str,
) {
    let wait = backoff(cfg.retry_backoff, cfg.retry_backoff_cap, id, attempts);
    match store.nack(id, epoch, why, wait).await {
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

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: Duration = Duration::from_secs(1);
    const CAP: Duration = Duration::from_secs(60);

    /// The window that the wait comes from, as [`backoff`] computes it.
    fn window(attempts: i32) -> Duration {
        let n = attempts.clamp(1, 31) as u32 - 1;
        BASE.saturating_mul(1u32 << n).min(CAP)
    }

    /// F8. Each attempt doubles the window, and no sample leaves its window.
    #[test]
    fn handler_error_reschedules_with_growing_delay() {
        for attempts in 1..=6 {
            let w = window(attempts);
            assert_eq!(w, BASE * (1 << (attempts - 1)), "window must double");

            let mut largest = Duration::ZERO;
            for id in 1..500 {
                let d = backoff(BASE, CAP, id, attempts);
                assert!(d < w, "sample {d:?} left its window {w:?}");
                largest = largest.max(d);
            }
            // Full jitter draws from [0, window), so with 500 tasks the top of
            // the window is well covered. This is what makes the growth real
            // and not only a bigger number on paper.
            assert!(
                largest > w.mul_f64(0.9),
                "attempt {attempts}: largest {largest:?} does not fill {w:?}"
            );
        }
    }

    #[test]
    fn backoff_is_capped() {
        for attempts in [10, 20, 31, 1000, i32::MAX] {
            for id in 1..200 {
                assert!(backoff(BASE, CAP, id, attempts) < CAP);
            }
        }
    }

    /// The spread is the whole point of F8: tasks that fail together must not
    /// come back together.
    #[test]
    fn two_tasks_that_fail_together_get_different_waits() {
        let a = backoff(BASE, CAP, 1, 3);
        let b = backoff(BASE, CAP, 2, 3);
        assert_ne!(a, b);
    }
}
