//! Backend-independent test suite for [`Store`] implementations.
//!
//! Every check here is generic, so the same assertions run against
//! [`crate::memory::MemoryStore`] and against Postgres. That is what makes the
//! fast in-memory store a trustworthy stand-in for the real one.
//!
//! Each check uses its own queue name, so one store instance can host all of
//! them without cross-talk.
//!
//! Timings are short real durations. Postgres decides its own `now()` and it
//! cannot be rewound, so a fake clock would not help here.

use crate::store::Store;
use crate::types::*;
use serde_json::json;
use std::time::Duration;

const LEASE: Duration = Duration::from_millis(300);
/// Comfortably past `LEASE`, with room for a slow CI box.
const PAST_LEASE: Duration = Duration::from_millis(600);

async fn sleep(d: Duration) {
    tokio::time::sleep(d).await;
}

fn task(queue: &str, key: &str) -> NewTask {
    NewTask::new("noop", json!({ "n": 1 }), key).queue(queue)
}

async fn enqueue_one<S: Store>(store: &S, queue: &str, key: &str) -> TaskId {
    match store.enqueue(task(queue, key)).await.unwrap() {
        Enqueued::Created(id) => id,
        Enqueued::Duplicate(id) => panic!("unexpected duplicate for {key:?}: {id}"),
    }
}

fn assert_fenced(r: Result<()>, what: &str) {
    match r {
        Err(Error::Fenced { .. }) => {}
        other => panic!("{what}: expected Fenced, got {other:?}"),
    }
}

pub async fn claim_then_ack_marks_done<S: Store>(store: &S) {
    let q = "claim_then_ack";
    let id = enqueue_one(store, q, "k1").await;

    let claimed = store.claim(q, "w1", LEASE, 10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, id);
    assert_eq!(claimed[0].attempts, 1, "attempts increment at claim time");
    assert_eq!(claimed[0].lease_epoch, 1, "a claim bumps the epoch");
    assert_eq!(claimed[0].lease_owner.as_deref(), Some("w1"));

    store.ack(id, claimed[0].lease_epoch).await.unwrap();

    let t = store.get(id).await.unwrap().unwrap();
    assert_eq!(t.state, TaskState::Done);

    let s = store.stats(q).await.unwrap();
    assert_eq!(s.done, 1);
    assert_eq!(s.unfinished(), 0);
}

pub async fn two_claims_never_return_same_task<S: Store>(store: &S) {
    let q = "two_claims";
    enqueue_one(store, q, "k1").await;
    enqueue_one(store, q, "k2").await;

    let a = store.claim(q, "w1", LEASE, 10).await.unwrap();
    let b = store.claim(q, "w2", LEASE, 10).await.unwrap();

    assert_eq!(a.len(), 2, "first claim takes everything visible");
    assert!(b.is_empty(), "leases are still held, nothing left to claim");
}

/// F1: a worker that dies holding a task must not strand it.
/// F7: the silent death still burns an attempt.
pub async fn expired_lease_is_reclaimable<S: Store>(store: &S) {
    let q = "expired_lease";
    let id = enqueue_one(store, q, "k1").await;

    let first = store.claim(q, "w1", LEASE, 10).await.unwrap();
    assert_eq!(first[0].attempts, 1);

    // w1 "dies" here: no ack, no nack, no heartbeat.
    sleep(PAST_LEASE).await;

    let second = store.claim(q, "w2", LEASE, 10).await.unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].id, id);
    assert_eq!(
        second[0].attempts, 2,
        "a worker that died silently must still burn an attempt (F7)"
    );
    assert!(
        second[0].lease_epoch > first[0].lease_epoch,
        "reclaim must bump the fencing token"
    );
}

/// F2: the stale worker wakes up and tries to ack work that is no longer its
/// own. This is the invariant the SIGSTOP chaos mode attacks.
pub async fn stale_epoch_ack_is_rejected<S: Store>(store: &S) {
    let q = "stale_ack";
    let id = enqueue_one(store, q, "k1").await;

    let stale = store.claim(q, "w1", LEASE, 10).await.unwrap()[0].clone();
    sleep(PAST_LEASE).await;
    let fresh = store.claim(q, "w2", LEASE, 10).await.unwrap()[0].clone();

    assert_fenced(store.ack(id, stale.lease_epoch).await, "stale ack");
    assert_eq!(
        store.get(id).await.unwrap().unwrap().state,
        TaskState::Pending,
        "a fenced ack must not change the row"
    );

    store.ack(id, fresh.lease_epoch).await.unwrap();
    assert_eq!(store.get(id).await.unwrap().unwrap().state, TaskState::Done);

    // And once the task is terminal, even the winner cannot ack it twice.
    assert_fenced(store.ack(id, fresh.lease_epoch).await, "ack after done");
}

/// The half that is easy to forget: a stale worker must not be able to
/// reschedule somebody else's task either.
pub async fn stale_epoch_nack_is_rejected<S: Store>(store: &S) {
    let q = "stale_nack";
    let id = enqueue_one(store, q, "k1").await;

    let stale = store.claim(q, "w1", LEASE, 10).await.unwrap()[0].clone();
    sleep(PAST_LEASE).await;
    let fresh = store.claim(q, "w2", LEASE, 10).await.unwrap()[0].clone();

    assert_fenced(
        store.nack(id, stale.lease_epoch, "boom", LEASE).await,
        "stale nack",
    );
    let t = store.get(id).await.unwrap().unwrap();
    assert_eq!(t.lease_owner.as_deref(), Some("w2"), "w2 still holds it");
    assert!(
        t.last_error.is_none(),
        "a fenced nack must not write an error"
    );

    store
        .nack(id, fresh.lease_epoch, "boom", Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().last_error.as_deref(),
        Some("boom")
    );
}

/// A heartbeat extends the lease and must leave the epoch alone. If it bumped
/// the epoch the worker would fence itself on its own ack.
pub async fn heartbeat_extends_but_does_not_bump_epoch<S: Store>(store: &S) {
    let q = "heartbeat";
    let id = enqueue_one(store, q, "k1").await;

    let claimed = store.claim(q, "w1", LEASE, 10).await.unwrap()[0].clone();

    sleep(LEASE / 2).await;
    store
        .heartbeat(id, claimed.lease_epoch, LEASE)
        .await
        .unwrap();

    // Past the original expiry. Without the heartbeat this would be claimable.
    sleep(LEASE * 3 / 4).await;
    assert!(
        store.claim(q, "w2", LEASE, 10).await.unwrap().is_empty(),
        "heartbeat must have pushed the lease out"
    );

    let t = store.get(id).await.unwrap().unwrap();
    assert_eq!(
        t.lease_epoch, claimed.lease_epoch,
        "heartbeat must not bump the epoch"
    );
    store.ack(id, claimed.lease_epoch).await.unwrap();
}

pub async fn heartbeat_after_lease_stolen_is_fenced<S: Store>(store: &S) {
    let q = "heartbeat_stolen";
    let id = enqueue_one(store, q, "k1").await;

    let stale = store.claim(q, "w1", LEASE, 10).await.unwrap()[0].clone();
    sleep(PAST_LEASE).await;
    store.claim(q, "w2", LEASE, 10).await.unwrap();

    // This is the signal the worker runtime uses to cancel its handler.
    assert_fenced(
        store.heartbeat(id, stale.lease_epoch, LEASE).await,
        "stale heartbeat",
    );
}

/// F7: a handler error must not increment attempts. Only a claim does.
pub async fn attempts_increment_at_claim_not_at_failure<S: Store>(store: &S) {
    let q = "attempts";
    let id = enqueue_one(store, q, "k1").await;

    let c1 = store.claim(q, "w1", LEASE, 10).await.unwrap()[0].clone();
    assert_eq!(c1.attempts, 1);

    store
        .nack(id, c1.lease_epoch, "boom", Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        store.get(id).await.unwrap().unwrap().attempts,
        1,
        "nack must not increment attempts"
    );

    let c2 = store.claim(q, "w1", LEASE, 10).await.unwrap()[0].clone();
    assert_eq!(c2.attempts, 2);
}

pub async fn nacked_task_is_not_visible_until_backoff_elapses<S: Store>(store: &S) {
    let q = "backoff";
    let id = enqueue_one(store, q, "k1").await;

    let c = store.claim(q, "w1", LEASE, 10).await.unwrap()[0].clone();
    store
        .nack(id, c.lease_epoch, "boom", PAST_LEASE)
        .await
        .unwrap();

    assert!(
        store.claim(q, "w1", LEASE, 10).await.unwrap().is_empty(),
        "still backing off"
    );
    let s = store.stats(q).await.unwrap();
    assert_eq!(s.delayed, 1, "a backing-off task is delayed, not in flight");
    assert_eq!(s.in_flight, 0);

    sleep(PAST_LEASE + Duration::from_millis(100)).await;
    assert_eq!(store.claim(q, "w1", LEASE, 10).await.unwrap().len(), 1);
}

/// F11. Re-enqueueing identical work is normal producer retry behaviour and
/// must succeed. The same key over *different* work is a real bug and is loud.
pub async fn enqueue_is_idempotent_per_key<S: Store>(store: &S) {
    let q = "idem";
    let id = enqueue_one(store, q, "k1").await;

    let again = store.enqueue(task(q, "k1")).await.unwrap();
    assert_eq!(again, Enqueued::Duplicate(id));
    assert_eq!(store.stats(q).await.unwrap().ready, 1, "no second row");

    let conflict = store
        .enqueue(NewTask::new("noop", json!({ "n": 999 }), "k1").queue(q))
        .await;
    match conflict {
        Err(Error::IdemKeyConflict { existing, .. }) => assert_eq!(existing, id),
        other => panic!("expected IdemKeyConflict, got {other:?}"),
    }
}

pub async fn same_key_in_different_queues_is_allowed<S: Store>(store: &S) {
    let a = enqueue_one(store, "idem_q_a", "shared").await;
    let b = enqueue_one(store, "idem_q_b", "shared").await;
    assert_ne!(a, b, "idempotency keys are scoped per queue");
}

/// F7: exhausted attempts mean the task is dead-lettered. Burial happens
/// inline on the next claim. rivet needs no reaper daemon.
pub async fn task_dies_after_max_attempts<S: Store>(store: &S) {
    let q = "dlq";
    let id = store
        .enqueue(
            NewTask::new("noop", json!({}), "k1")
                .queue(q)
                .max_attempts(2),
        )
        .await
        .unwrap()
        .id();

    for expected in 1..=2 {
        let c = store.claim(q, "w1", LEASE, 10).await.unwrap();
        assert_eq!(c[0].attempts, expected);
        store
            .nack(id, c[0].lease_epoch, "boom", Duration::ZERO)
            .await
            .unwrap();
    }

    // Third claim finds attempts exhausted and buries instead of handing out.
    let c = store.claim(q, "w1", LEASE, 10).await.unwrap();
    assert!(c.is_empty(), "an exhausted task must not be handed out");

    let t = store.get(id).await.unwrap().unwrap();
    assert_eq!(t.state, TaskState::Dead);
    assert_eq!(t.attempts, 2, "burial must not burn another attempt");

    let s = store.stats(q).await.unwrap();
    assert_eq!(s.dead, 1);
    assert_eq!(s.unfinished(), 0, "a dead task is finished (L1)");
}

/// Burial normally rides along with a claim. With no worker polling, nothing
/// would ever bury an exhausted task, so L1 needs this escape hatch.
pub async fn sweep_buries_exhausted_tasks_with_no_workers<S: Store>(store: &S) {
    let q = "sweep";
    let id = store
        .enqueue(
            NewTask::new("noop", json!({}), "k1")
                .queue(q)
                .max_attempts(1),
        )
        .await
        .unwrap()
        .id();

    let c = store.claim(q, "w1", LEASE, 10).await.unwrap();
    store
        .nack(id, c[0].lease_epoch, "boom", Duration::ZERO)
        .await
        .unwrap();

    assert_eq!(store.sweep_dead(q).await.unwrap(), 1);
    assert_eq!(store.get(id).await.unwrap().unwrap().state, TaskState::Dead);
    assert_eq!(store.sweep_dead(q).await.unwrap(), 0, "sweep is idempotent");
}

pub async fn dead_tasks_are_never_claimed_again<S: Store>(store: &S) {
    let q = "dead_stays_dead";
    let id = store
        .enqueue(
            NewTask::new("noop", json!({}), "k1")
                .queue(q)
                .max_attempts(1),
        )
        .await
        .unwrap()
        .id();

    let c = store.claim(q, "w1", LEASE, 10).await.unwrap();
    store
        .nack(id, c[0].lease_epoch, "boom", Duration::ZERO)
        .await
        .unwrap();
    store.sweep_dead(q).await.unwrap();

    sleep(PAST_LEASE).await;
    assert!(store.claim(q, "w1", LEASE, 10).await.unwrap().is_empty());
    assert_fenced(store.ack(id, 99).await, "ack on a dead task");
}

/// Burn every attempt with a nack, so the burial reason must name the handler
/// and must keep the last error the handler gave (PLAN.md 5.2).
pub async fn dead_letter_keeps_the_handler_error<S: Store>(store: &S) {
    let q = "dlq_reason_handler";
    let id = store
        .enqueue(
            NewTask::new("noop", json!({}), "k1")
                .queue(q)
                .max_attempts(1),
        )
        .await
        .unwrap()
        .id();

    let c = store.claim(q, "w1", LEASE, 10).await.unwrap();
    store
        .nack(id, c[0].lease_epoch, "boom", Duration::ZERO)
        .await
        .unwrap();
    assert!(store.claim(q, "w1", LEASE, 10).await.unwrap().is_empty());

    let why = store.get(id).await.unwrap().unwrap().last_error.unwrap();
    assert!(
        why.starts_with("boom"),
        "the handler error must stay: {why:?}"
    );
    assert!(why.ends_with(DEAD_HANDLER_ERROR), "wrong reason: {why:?}");
}

/// F7 and PLAN.md 5.2. The worker dies without an ack and without a nack. Each
/// silent death must still burn an attempt, and the burial reason must say that
/// nobody ever answered. Under chaos this is the normal reason, and a verifier
/// that cannot tell it from a poison task reports correct behaviour as a bug.
pub async fn worker_that_dies_silently_still_burns_an_attempt<S: Store>(store: &S) {
    let q = "dlq_reason_lost";
    let id = store
        .enqueue(
            NewTask::new("noop", json!({}), "k1")
                .queue(q)
                .max_attempts(2),
        )
        .await
        .unwrap()
        .id();

    for expected in 1..=2 {
        let c = store.claim(q, "w1", LEASE, 10).await.unwrap();
        assert_eq!(c[0].attempts, expected, "a silent death burns an attempt");
        // No ack, no nack, no heartbeat. Wait for the lease to run out.
        sleep(PAST_LEASE).await;
    }

    assert!(store.claim(q, "w1", LEASE, 10).await.unwrap().is_empty());
    let t = store.get(id).await.unwrap().unwrap();
    assert_eq!(t.state, TaskState::Dead);
    assert_eq!(t.last_error.as_deref(), Some(DEAD_WORKER_LOST));
}

/// The operator path, and the fencing hole inside it: a worker that stopped
/// while it held the task can start again after the requeue, and its old epoch
/// must not ack the new attempt.
pub async fn dlq_requeue_makes_task_runnable_again<S: Store>(store: &S) {
    let q = "dlq_requeue";
    let id = store
        .enqueue(
            NewTask::new("noop", json!({}), "k1")
                .queue(q)
                .max_attempts(1),
        )
        .await
        .unwrap()
        .id();

    let stale = store.claim(q, "w1", LEASE, 10).await.unwrap()[0].clone();
    sleep(PAST_LEASE).await;
    assert!(store.claim(q, "w1", LEASE, 10).await.unwrap().is_empty());
    assert_eq!(store.get(id).await.unwrap().unwrap().state, TaskState::Dead);

    assert!(store.requeue(id).await.unwrap());
    let t = store.get(id).await.unwrap().unwrap();
    assert_eq!(t.state, TaskState::Pending);
    assert_eq!(
        t.attempts, 0,
        "requeue gives the task all its attempts back"
    );
    assert!(t.last_error.is_none());
    assert!(
        t.lease_epoch > stale.lease_epoch,
        "requeue must move the fencing token"
    );
    assert_fenced(
        store.ack(id, stale.lease_epoch).await,
        "ack from before the requeue",
    );

    let again = store.claim(q, "w2", LEASE, 10).await.unwrap();
    assert_eq!(again.len(), 1, "a requeued task is claimable");
    store.ack(id, again[0].lease_epoch).await.unwrap();

    assert!(!store.requeue(id).await.unwrap(), "a done task is not dead");
}

pub async fn dlq_list_and_purge<S: Store>(store: &S) {
    let q = "dlq_list";
    for key in ["k1", "k2"] {
        let id = store
            .enqueue(
                NewTask::new("noop", json!({}), key)
                    .queue(q)
                    .max_attempts(1),
            )
            .await
            .unwrap()
            .id();
        let c = store.claim(q, "w1", LEASE, 10).await.unwrap();
        store
            .nack(id, c[0].lease_epoch, "boom", Duration::ZERO)
            .await
            .unwrap();
    }
    store.sweep_dead(q).await.unwrap();

    let dead = store.list_dead(q, 50).await.unwrap();
    assert_eq!(dead.len(), 2);
    assert!(dead.iter().all(|t| t.state == TaskState::Dead));
    assert_eq!(store.list_dead(q, 1).await.unwrap().len(), 1, "limit holds");

    assert_eq!(store.purge_dead(q).await.unwrap(), 2);
    assert_eq!(store.stats(q).await.unwrap().dead, 0);
    // A purge releases the key, so the same work can go in again (F14).
    enqueue_one(store, q, "k1").await;
}
