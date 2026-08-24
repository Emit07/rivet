//! The storage contract.
//!
//! # The fencing contract
//!
//! `ack`, `nack`, and `heartbeat` each take the `lease_epoch` that the caller
//! believes it holds. If the store's epoch moved on, the call returns
//! [`Error::Fenced`] and **must not** change the row. This is what stops a
//! stalled worker from acking a task that now belongs to somebody else.
//!
//! Only [`Store::claim`] bumps the epoch. A heartbeat extends the lease and
//! leaves the epoch alone. If a heartbeat bumped the epoch, a worker would
//! fence itself.
//!
//! # The clock contract
//!
//! Each implementation decides what "now" is, and this decision is
//! authoritative. Callers never send a timestamp. A caller sends a `Duration`,
//! and the store adds it to its own clock. This is what makes worker clock
//! skew harmless (PLAN.md F5).

use crate::types::{Enqueued, NewTask, Result, Stats, Task, TaskId};
use async_trait::async_trait;
use std::time::Duration;

#[async_trait]
pub trait Store: Send + Sync + 'static {
    async fn enqueue(&self, task: NewTask) -> Result<Enqueued>;

    /// Take up to `limit` runnable tasks and hold them for `lease`.
    ///
    /// Also buries tasks whose attempts are exhausted. Burial happens here and
    /// not in a background reaper, so it only runs while something is polling;
    /// [`Store::sweep_dead`] covers an idle queue.
    ///
    /// `attempts` is incremented **here**, not on failure, so a worker that
    /// dies silently still burns an attempt (PLAN.md F7).
    async fn claim(
        &self,
        queue: &str,
        owner: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<Task>>;

    /// Mark done. `Err(Fenced)` if the caller no longer holds the lease.
    async fn ack(&self, id: TaskId, epoch: i64) -> Result<()>;

    /// Reschedule after a handler error. `Err(Fenced)` if the lease was lost.
    async fn nack(&self, id: TaskId, epoch: i64, error: &str, backoff: Duration) -> Result<()>;

    /// Extend the lease without bumping the epoch. `Err(Fenced)` means the
    /// lease was stolen and the worker must cancel its in-flight handler.
    async fn heartbeat(&self, id: TaskId, epoch: i64, lease: Duration) -> Result<()>;

    /// Bury pending tasks whose attempts are exhausted. Returns how many.
    /// Only needed when no worker is polling; `claim` does this inline.
    async fn sweep_dead(&self, queue: &str) -> Result<u64>;

    /// Dead tasks, most recently buried first.
    async fn list_dead(&self, queue: &str, limit: usize) -> Result<Vec<Task>>;

    /// Make a dead task runnable again: `pending`, `attempts` 0, visible now.
    /// Returns `false` if the task does not exist or is not dead.
    ///
    /// This bumps `lease_epoch`. A worker that stopped while it held the task
    /// can come back after the requeue, and its old epoch must not ack the new
    /// attempt.
    ///
    /// The `idem_key` does not change, so a requeued task that already made
    /// its effect gets a replay and the effect does not run again. This is
    /// correct, and it still surprises an operator who expects a re-run.
    async fn requeue(&self, id: TaskId) -> Result<bool>;

    /// Delete every dead task in the queue. Returns how many.
    ///
    /// A purge releases the `(queue, idem_key)` pair, so the same key can go
    /// into the queue again. The dedup row in the effect store is what stops
    /// the effect from running twice, and that row has a limited life. Purge
    /// only tasks that are older than the dedup retention time (PLAN.md F14).
    async fn purge_dead(&self, queue: &str) -> Result<u64>;

    async fn get(&self, id: TaskId) -> Result<Option<Task>>;

    async fn stats(&self, queue: &str) -> Result<Stats>;
}
