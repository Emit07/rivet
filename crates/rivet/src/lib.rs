//! rivet: a task queue with **effectively-once** execution under worker failure.
//!
//! Exactly-once *delivery* is not possible. rivet does not make this claim.
//! rivet gives you the pair that works:
//!
//! - **Delivery is at-least-once.** A worker can receive one task many times.
//! - **The side effect is exactly-once.** An idempotency key guards the side
//!   effect. Delivery 2 to delivery N is a no-op. Each no-op returns the
//!   result of delivery 1.
//!
//! rivet uses two mechanisms. Each mechanism does a different job. Neither
//! mechanism is sufficient alone:
//!
//! - **Fencing (`lease_epoch`) protects the queue state.** It stops a stalled
//!   worker from acking a task that now belongs to somebody else.
//! - **The idempotency key protects the effect.** A stalled worker can have a
//!   request in flight. You cannot recall this request. Only the key stops
//!   the request from landing twice.
//!
//! Read `PLAN.md` for the failure catalogue and the windows the chaos harness
//! targets.

pub mod conformance;
pub mod effect;
pub mod failpoint;
pub mod memory;
pub mod postgres;
pub mod store;
pub mod types;
pub mod worker;

pub use effect::EffectClient;
pub use memory::MemoryStore;
pub use postgres::PostgresStore;
pub use store::Store;
pub use types::{
    DEAD_HANDLER_ERROR, DEAD_WORKER_LOST, DEFAULT_MAX_ATTEMPTS, DEFAULT_QUEUE, Enqueued, Error,
    NewTask, Result, Stats, Task, TaskId, TaskState,
};
pub use worker::{HandlerError, HandlerResult, Metrics, Worker};
