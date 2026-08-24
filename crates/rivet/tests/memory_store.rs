//! Runs the backend-independent suite against `MemoryStore`.
//!
//! Section 2 points the same list at `PostgresStore`. If a check only passes
//! here, the in-memory store has stopped being a trustworthy stand-in.

macro_rules! conformance_tests {
    ($($name:ident),* $(,)?) => {$(
        #[tokio::test]
        async fn $name() {
            rivet::conformance::$name(&rivet::MemoryStore::new()).await;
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
