//! Runs the same backend-independent suite against `PostgresStore`, plus the
//! durability checks that only a real disk-backed store can answer.
//!
//! Needs `DATABASE_URL` and a role with `CREATEDB`: `#[sqlx::test]` builds a
//! fresh database per test, migrates it, and drops it afterwards.
//!
//! Without a database, run `cargo test --test memory_store` instead.

use rivet::{Enqueued, Error, NewTask, PostgresStore, Store, TaskState};
use serde_json::json;
use sqlx::PgPool;
use std::time::Duration;

/// The list is deliberately identical to `tests/memory_store.rs`. If the two
/// ever drift, the fast in-memory store has stopped being a trustworthy
/// stand-in for the real one.
macro_rules! conformance_tests {
    ($($name:ident),* $(,)?) => {$(
        #[sqlx::test]
        async fn $name(pool: PgPool) -> sqlx::Result<()> {
            rivet::conformance::$name(&PostgresStore::new(pool)).await;
            Ok(())
        }
    )*};
}

conformance_tests! {
    claim_then_ack_marks_done,
    two_claims_never_return_same_task,
    expired_lease_is_reclaimable,
    stale_epoch_ack_is_rejected,
    stale_epoch_nack_is_rejected,
    heartbeat_extends_but_does_not_bump_epoch,
    heartbeat_after_lease_stolen_is_fenced,
    attempts_increment_at_claim_not_at_failure,
    nacked_task_is_not_visible_until_backoff_elapses,
    enqueue_is_idempotent_per_key,
    same_key_in_different_queues_is_allowed,
    task_dies_after_max_attempts,
    sweep_buries_exhausted_tasks_with_no_workers,
    dead_tasks_are_never_claimed_again,
    dead_letter_keeps_the_handler_error,
    worker_that_dies_silently_still_burns_an_attempt,
    dlq_requeue_makes_task_runnable_again,
    dlq_list_and_purge,
}

/// Long enough that a reconnect cannot eat it. Dropping a pool and building a
/// new one costs ~150 ms here, and the first claim on a cold pool another
/// ~200 ms, so the 300 ms lease the conformance suite uses would expire
/// *during* the reconnect and this test would pass or fail on machine speed.
const RECONNECT_PROOF_LEASE: Duration = Duration::from_secs(5);
const SHORT_LEASE: Duration = Duration::from_millis(300);
const PAST_SHORT_LEASE: Duration = Duration::from_millis(600);

/// Throw away the store and every connection it held, then come back cold.
///
/// This is not a server restart. Postgres keeps running. It proves that
/// nothing rivet needs lives in process memory. Kill the worker, and the
/// queue state stays exactly where it was.
async fn reconnect(pool: PgPool) -> sqlx::Result<PostgresStore> {
    let opts = pool.connect_options().as_ref().clone();
    pool.close().await;
    Ok(PostgresStore::new(PgPool::connect_with(opts).await?))
}

/// Phase 2.4. The *lease* is durable, not just the row.
///
/// A restart must not hand a leased task straight back out. The worker holding
/// it may still be alive and mid-effect, and re-claiming it would manufacture
/// the very double delivery the design exists to prevent.
#[sqlx::test]
async fn lease_survives_losing_every_connection(pool: PgPool) -> sqlx::Result<()> {
    let q = "restart_lease";

    let before = PostgresStore::new(pool.clone());
    let id = before
        .enqueue(NewTask::new("noop", json!({ "n": 1 }), "k1").queue(q))
        .await
        .unwrap()
        .id();
    let claimed = before
        .claim(q, "w1", RECONNECT_PROOF_LEASE, 10)
        .await
        .unwrap()[0]
        .clone();
    drop(before);

    let after = reconnect(pool).await?;

    let t = after.get(id).await.unwrap().unwrap();
    assert_eq!(t.state, TaskState::Pending);
    assert_eq!(t.attempts, 1, "the burnt attempt survived");
    assert_eq!(t.lease_epoch, claimed.lease_epoch);
    assert_eq!(t.lease_owner.as_deref(), Some("w1"));

    assert!(
        after
            .claim(q, "w2", SHORT_LEASE, 10)
            .await
            .unwrap()
            .is_empty(),
        "a leased task must not be handed out again just because we reconnected"
    );

    // w1 never died. Its fencing token is still the live one, so it can go on
    // extending its own lease across the reconnect.
    after
        .heartbeat(id, claimed.lease_epoch, RECONNECT_PROOF_LEASE)
        .await
        .unwrap();

    Ok(())
}

/// Phase 2.4, the other half: it is still only a *lease*. Once it runs out the
/// task comes back on its own, and the reclaim bumps the fencing token so the
/// pre-reconnect worker is locked out (F1 and F2 across a restart).
#[sqlx::test]
async fn expired_lease_is_reclaimable_after_reconnect(pool: PgPool) -> sqlx::Result<()> {
    let q = "restart_expiry";

    let before = PostgresStore::new(pool.clone());
    let id = before
        .enqueue(NewTask::new("noop", json!({ "n": 1 }), "k1").queue(q))
        .await
        .unwrap()
        .id();
    let stale = before.claim(q, "w1", SHORT_LEASE, 10).await.unwrap()[0].clone();
    drop(before);

    let after = reconnect(pool).await?;
    tokio::time::sleep(PAST_SHORT_LEASE).await;

    let reclaimed = after.claim(q, "w2", SHORT_LEASE, 10).await.unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].id, id);
    assert_eq!(reclaimed[0].attempts, 2, "the silent death still burns one");
    assert!(
        reclaimed[0].lease_epoch > stale.lease_epoch,
        "reclaim after a reconnect must still bump the fencing token"
    );

    assert!(
        matches!(
            after.ack(id, stale.lease_epoch).await,
            Err(Error::Fenced { .. })
        ),
        "the pre-reconnect worker must be fenced, exactly as if nothing restarted"
    );

    Ok(())
}

/// F11 across a reconnect: the unique index is on disk, not in process memory,
/// so the idempotency key is still taken.
#[sqlx::test]
async fn idempotency_key_survives_reconnect(pool: PgPool) -> sqlx::Result<()> {
    let q = "restart_idem";
    let task = || NewTask::new("noop", json!({ "n": 1 }), "k1").queue(q);

    let before = PostgresStore::new(pool.clone());
    let id = before.enqueue(task()).await.unwrap().id();
    drop(before);

    let after = reconnect(pool).await?;
    assert_eq!(
        after.enqueue(task()).await.unwrap(),
        Enqueued::Duplicate(id)
    );
    assert_eq!(after.stats(q).await.unwrap().ready, 1, "no second row");

    Ok(())
}
