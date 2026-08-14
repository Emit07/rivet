//! rivet — a task queue with **effectively-once** execution under worker failure.
//!
//! Exactly-once *delivery* is impossible. rivet does not claim it. What it
//! gives you is the pair that actually works:
//!
//! - **Delivery is at-least-once.** A task may be handed to a worker many times.
//! - **The side effect is exactly-once**, because it is guarded by an
//!   idempotency key, so the 2nd..Nth delivery is a no-op that returns the
//!   1st result.
//!
//! Two mechanisms, two different jobs, and neither is sufficient alone:
//!
//! - **Fencing (`lease_epoch`) protects the queue state.** It stops a stalled
//!   worker from acking a task that now belongs to somebody else.
//! - **The idempotency key protects the effect.** A stalled worker's *already
//!   in-flight* request cannot be recalled; only the key stops it landing twice.
//!
//! See `PLAN.md` for the failure catalogue and the windows the chaos harness
//! aims at.

pub mod conformance;
pub mod memory;
pub mod postgres;
pub mod store;
pub mod types;

pub use memory::MemoryStore;
pub use postgres::PostgresStore;
pub use store::Store;
pub use types::{
    DEFAULT_MAX_ATTEMPTS, DEFAULT_QUEUE, Enqueued, Error, NewTask, Result, Stats, Task, TaskId,
    TaskState,
};
