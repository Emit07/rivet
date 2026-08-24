//! Phase 3.3: many workers against one store.
//!
//! The checks are generic over [`Store`] and each one runs twice, against
//! `MemoryStore` and against Postgres. A worker bug that only shows up under
//! real network latency would otherwise hide behind the fast backend.
//!
//! Two of the checks need a store that misbehaves in a chosen way, so
//! [`FaultyStore`] wraps a real store and either delays an ack or hangs a
//! heartbeat. This is how the dangerous windows are reached in one process.
//! Section 6 reaches the same windows with signals and separate processes.

use rivet::store::Store;
use rivet::types::*;
use rivet::worker::{Config, Metrics, Worker};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;

const LEASE: Duration = Duration::from_secs(5);
/// Long enough for a slow box, short enough to fail rather than hang forever.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

fn config(queue: &str, owner: &str, lease: Duration) -> Config {
    Config {
        queue: queue.into(),
        owner: owner.into(),
        lease_ttl: lease,
        concurrency: 4,
        poll_interval: Duration::from_millis(20),
        max_poll_interval: Duration::from_millis(50),
        retry_backoff: Duration::from_millis(50),
        retry_backoff_cap: Duration::from_millis(200),
    }
}

async fn enqueue_n<S: Store>(store: &S, queue: &str, n: usize) -> Vec<TaskId> {
    let mut ids = Vec::with_capacity(n);
    for i in 0..n {
        let task = NewTask::new("work", json!({ "n": i }), format!("k{i}")).queue(queue);
        ids.push(store.enqueue(task).await.unwrap().id());
    }
    ids
}

/// Poll until nothing is left to do. Fails the test rather than hanging.
async fn drain<S: Store>(store: &S, queue: &str) -> Stats {
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    loop {
        let s = store.stats(queue).await.unwrap();
        if s.unfinished() == 0 {
            return s;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "queue {queue:?} did not drain in {DRAIN_TIMEOUT:?}: {s:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Poll `f` until it gives a value. Fails the test if it never does.
///
/// Used instead of `sleep(long_enough)` wherever the moment being waited for
/// depends on how fast the database answers.
async fn wait_for<T, F, Fut>(limit: Duration, what: &str, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "waited {limit:?} for {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn stop(handles: Vec<JoinHandle<()>>) {
    for h in handles {
        h.abort();
    }
}

// -- the checks ------------------------------------------------------------

/// No task is lost when several workers share a queue.
pub async fn n_workers_each_task_executed_at_least_once<S: Store>(store: Arc<S>) {
    let q = "many_workers";
    let ids = enqueue_n(&*store, q, 40).await;

    let seen: Arc<Mutex<HashSet<TaskId>>> = Arc::default();
    let handles: Vec<_> =
        (0..4)
            .map(|i| {
                let seen = seen.clone();
                let worker = Worker::new(store.clone(), config(q, &format!("w{i}"), LEASE))
                    .register("work", move |t: Task| {
                        let seen = seen.clone();
                        async move {
                            seen.lock().unwrap().insert(t.id);
                            Ok(())
                        }
                    });
                tokio::spawn(async move { worker.run().await })
            })
            .collect();

    let stats = drain(&*store, q).await;
    stop(handles);

    assert_eq!(stats.done, ids.len() as i64, "every task acked");
    assert_eq!(stats.dead, 0);
    let seen = seen.lock().unwrap();
    for id in ids {
        assert!(seen.contains(&id), "task {id} never ran");
    }
}

/// One task is never inside two handlers at the same time. The lease is what
/// makes this true, so the handler holds its slot for long enough to overlap
/// with a competing claim if one were possible.
pub async fn no_task_claimed_by_two_workers_concurrently<S: Store>(store: Arc<S>) {
    let q = "no_double_claim";
    enqueue_n(&*store, q, 24).await;

    // task id -> handlers in it right now. Any value above 1 is the bug.
    let live: Arc<Mutex<HashMap<TaskId, usize>>> = Arc::default();
    let worst = Arc::new(AtomicU64::new(0));

    let handles: Vec<_> =
        (0..4)
            .map(|i| {
                let (live, worst) = (live.clone(), worst.clone());
                let worker = Worker::new(store.clone(), config(q, &format!("w{i}"), LEASE))
                    .register("work", move |t: Task| {
                        let (live, worst) = (live.clone(), worst.clone());
                        async move {
                            let n = {
                                let mut live = live.lock().unwrap();
                                let n = live.entry(t.id).or_insert(0);
                                *n += 1;
                                *n
                            };
                            worst.fetch_max(n as u64, std::sync::atomic::Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            *live.lock().unwrap().get_mut(&t.id).unwrap() -= 1;
                            Ok(())
                        }
                    });
                tokio::spawn(async move { worker.run().await })
            })
            .collect();

    let stats = drain(&*store, q).await;
    stop(handles);

    assert_eq!(
        Metrics::get(&worst),
        1,
        "a task was in two handlers at once"
    );
    assert_eq!(stats.done, 24);
}

/// F2 end to end. The handler finishes, but the ack stalls past the lease.
/// Another worker takes the task in the meantime, so the late ack must be
/// refused and the task must not read as done.
///
/// The stall is on the ack and not on the handler on purpose: once the handler
/// returns, the lease guard has done its job and stops. The ack that follows
/// carries the epoch and nothing else, and it is the last thing standing
/// between a frozen worker and corrupt queue state.
pub async fn stalled_ack_is_fenced_and_task_is_not_done<S: Store>(inner: Arc<S>) {
    let q = "stalled_ack";
    let lease = Duration::from_secs(1);
    let id = inner
        .enqueue(NewTask::new("work", json!({}), "k1").queue(q))
        .await
        .unwrap()
        .id();

    let store = Arc::new(FaultyStore {
        inner: inner.clone(),
        // Must outlast the lease and the steal below. Nothing waits on this
        // number, so a generous one costs the test nothing.
        ack_delay: Duration::from_secs(5),
        hang_heartbeat: false,
    });
    let worker =
        Worker::new(store, config(q, "slow", lease)).register("work", |_: Task| async { Ok(()) });
    let metrics = worker.metrics();
    let handle = tokio::spawn(async move { worker.run().await });

    // Let the worker take the task first, or the steal below would simply win
    // the race to an unclaimed task and prove nothing.
    wait_for(Duration::from_secs(10), "the worker to claim", || async {
        (Metrics::get(&metrics.claimed) >= 1).then_some(())
    })
    .await;

    // Take the task the moment the stalled worker's lease runs out. Waiting for
    // the condition and not for a fixed delay: the worker's first claim can be
    // slow on a cold pool, and a test that races that is a test that flakes.
    let stolen = wait_for(Duration::from_secs(10), "the lease to expire", || async {
        let got = inner
            .claim(q, "thief", Duration::from_secs(30), 1)
            .await
            .unwrap();
        (!got.is_empty()).then_some(got)
    })
    .await;
    assert_eq!(stolen[0].id, id);

    // Now let the late ack land.
    wait_for(
        Duration::from_secs(10),
        "the stalled ack to be fenced",
        || async { (Metrics::get(&metrics.fenced_acks) == 1).then_some(()) },
    )
    .await;
    handle.abort();

    assert_eq!(Metrics::get(&metrics.acked), 0);

    let t = inner.get(id).await.unwrap().unwrap();
    assert_eq!(t.state, TaskState::Pending, "a fenced ack marked it done");
    assert_eq!(t.lease_owner.as_deref(), Some("thief"));
    assert_eq!(
        t.lease_epoch, stolen[0].lease_epoch,
        "epoch moved after the steal"
    );
}

/// F13. The heartbeat never comes back, so the local monotonic deadline is the
/// only thing that can stop the handler. It must stop it, and the worker must
/// not ack.
pub async fn hung_heartbeat_cancels_handler_at_deadline<S: Store>(inner: Arc<S>) {
    let q = "hung_heartbeat";
    let lease = Duration::from_secs(1);
    let id = inner
        .enqueue(NewTask::new("work", json!({}), "k1").queue(q))
        .await
        .unwrap()
        .id();

    let finished = Arc::new(AtomicU64::new(0));
    let store = Arc::new(FaultyStore {
        inner: inner.clone(),
        ack_delay: Duration::ZERO,
        hang_heartbeat: true,
    });

    let done = finished.clone();
    let worker = Worker::new(store, config(q, "hung", lease)).register("work", move |_: Task| {
        let done = done.clone();
        async move {
            // Far longer than the lease. Only cancellation can end this.
            tokio::time::sleep(Duration::from_secs(30)).await;
            done.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        }
    });
    let metrics = worker.metrics();
    let handle = tokio::spawn(async move { worker.run().await });

    wait_for(
        Duration::from_secs(10),
        "the local deadline to fire",
        || async { (Metrics::get(&metrics.deadline_hits) >= 1).then_some(()) },
    )
    .await;

    // The task must also go back to the queue instead of being stuck on a
    // worker that cannot make progress: the second attempt proves it did.
    let t = wait_for(
        Duration::from_secs(10),
        "the task to be handed out again",
        || async { inner.get(id).await.unwrap().filter(|t| t.attempts >= 2) },
    )
    .await;
    handle.abort();

    assert_eq!(Metrics::get(&finished), 0, "the handler was not cancelled");
    assert_eq!(
        Metrics::get(&metrics.acked),
        0,
        "a task past its lease was acked"
    );
    assert_eq!(t.state, TaskState::Pending);
}

// -- the misbehaving store -------------------------------------------------

/// A [`Store`] that delays or hangs one operation and passes the rest through.
/// Only the worker sees it; the test holds the real store and reads the truth
/// from there.
struct FaultyStore<S> {
    inner: Arc<S>,
    ack_delay: Duration,
    hang_heartbeat: bool,
}

#[async_trait::async_trait]
impl<S: Store> Store for FaultyStore<S> {
    async fn enqueue(&self, task: NewTask) -> Result<Enqueued> {
        self.inner.enqueue(task).await
    }

    async fn claim(
        &self,
        queue: &str,
        owner: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<Task>> {
        self.inner.claim(queue, owner, lease, limit).await
    }

    async fn ack(&self, id: TaskId, epoch: i64) -> Result<()> {
        tokio::time::sleep(self.ack_delay).await;
        self.inner.ack(id, epoch).await
    }

    async fn nack(&self, id: TaskId, epoch: i64, error: &str, backoff: Duration) -> Result<()> {
        self.inner.nack(id, epoch, error, backoff).await
    }

    async fn heartbeat(&self, id: TaskId, epoch: i64, lease: Duration) -> Result<()> {
        if self.hang_heartbeat {
            std::future::pending::<()>().await;
        }
        self.inner.heartbeat(id, epoch, lease).await
    }

    async fn sweep_dead(&self, queue: &str) -> Result<u64> {
        self.inner.sweep_dead(queue).await
    }

    async fn list_dead(&self, queue: &str, limit: usize) -> Result<Vec<Task>> {
        self.inner.list_dead(queue, limit).await
    }

    async fn requeue(&self, id: TaskId) -> Result<bool> {
        self.inner.requeue(id).await
    }

    async fn purge_dead(&self, queue: &str) -> Result<u64> {
        self.inner.purge_dead(queue).await
    }

    async fn get(&self, id: TaskId) -> Result<Option<Task>> {
        self.inner.get(id).await
    }

    async fn stats(&self, queue: &str) -> Result<Stats> {
        self.inner.stats(queue).await
    }
}

// -- run every check against both backends ---------------------------------

macro_rules! worker_tests {
    ($($name:ident),* $(,)?) => {
        mod memory {
            $(
                #[tokio::test(flavor = "multi_thread")]
                async fn $name() {
                    super::$name(std::sync::Arc::new(rivet::MemoryStore::new())).await;
                }
            )*
        }

        mod postgres {
            $(
                #[sqlx::test]
                async fn $name(pool: sqlx::PgPool) {
                    let store = std::sync::Arc::new(rivet::PostgresStore::new(pool));
                    super::$name(store).await;
                }
            )*
        }
    };
}

worker_tests! {
    n_workers_each_task_executed_at_least_once,
    no_task_claimed_by_two_workers_concurrently,
    stalled_ack_is_fenced_and_task_is_not_done,
    hung_heartbeat_cancels_handler_at_deadline,
}
