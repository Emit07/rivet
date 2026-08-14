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

    async fn get(&self, id: TaskId) -> Result<Option<Task>>;

    async fn stats(&self, queue: &str) -> Result<Stats>;
}
