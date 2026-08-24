//! Core types and the task state machine.
//!
//! There are only three states. A *claimed* task is not a state: it is a
//! `Pending` task whose `visible_at` is in the future. See PLAN.md §6 for why
//! (it removes the need for a reaper daemon and leader election).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type TaskId = i64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "task_state", rename_all = "lowercase")]
pub enum TaskState {
    /// Runnable, or in flight. `visible_at > now()` means in flight.
    Pending,
    /// Acked by the worker that held the lease.
    Done,
    /// Dead-lettered: attempts exhausted. Never claimed again.
    Dead,
}

#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Task {
    pub id: TaskId,
    pub queue: String,
    pub kind: String,
    pub payload: Value,
    pub idem_key: String,
    pub state: TaskState,
    pub attempts: i32,
    pub max_attempts: i32,
    pub visible_at: DateTime<Utc>,
    /// Fencing token. Bumped by a claim, never by a heartbeat.
    pub lease_epoch: i64,
    pub lease_owner: Option<String>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl Task {
    /// A claim is in flight when its lease has not yet run out.
    pub fn in_flight(&self, now: DateTime<Utc>) -> bool {
        self.state == TaskState::Pending && self.lease_owner.is_some() && self.visible_at > now
    }
}

#[derive(Debug, Clone)]
pub struct NewTask {
    pub queue: String,
    pub kind: String,
    pub payload: Value,
    /// Caller-supplied. Unique per queue. Travels unchanged to the effect
    /// store, so it is what makes the side effect exactly-once.
    pub idem_key: String,
    pub max_attempts: i32,
}

pub const DEFAULT_MAX_ATTEMPTS: i32 = 5;
pub const DEFAULT_QUEUE: &str = "default";

/// Why a task went to the dead-letter queue: no worker ever answered for it.
/// The last attempt kept the lease and then stopped, so the harness killed the
/// worker or the machine went away.
pub const DEAD_WORKER_LOST: &str = "max attempts exceeded (no ack, worker lost)";

/// Why a task went to the dead-letter queue: the handler gave an error each
/// time. This is a poison task.
///
/// Burial puts this after the last handler error, so the text stays. Both
/// reasons are the end of `last_error`, and the Section 6 verifier reads them
/// to tell a poison task from a task that chaos killed. Without the split, a
/// dead count under chaos looks like a bug and is not one.
pub const DEAD_HANDLER_ERROR: &str = "max attempts exceeded (handler error)";

impl NewTask {
    pub fn new(kind: impl Into<String>, payload: Value, idem_key: impl Into<String>) -> Self {
        Self {
            queue: DEFAULT_QUEUE.into(),
            kind: kind.into(),
            payload,
            idem_key: idem_key.into(),
            max_attempts: DEFAULT_MAX_ATTEMPTS,
        }
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    pub fn max_attempts(mut self, n: i32) -> Self {
        self.max_attempts = n;
        self
    }
}

/// Outcome of `Store::enqueue`.
///
/// A producer that retries the same enqueue must not get an error. This is
/// normal at-least-once behaviour on the producer side. A *different* payload
/// under the same key is a real bug and gets [`Error::IdemKeyConflict`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Enqueued {
    Created(TaskId),
    /// Same key, same kind and payload: the earlier task is returned.
    Duplicate(TaskId),
}

impl Enqueued {
    pub fn id(self) -> TaskId {
        match self {
            Enqueued::Created(id) | Enqueued::Duplicate(id) => id,
        }
    }

    pub fn is_duplicate(self) -> bool {
        matches!(self, Enqueued::Duplicate(_))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Stats {
    /// Runnable now.
    pub ready: i64,
    /// Claimed, lease not yet expired.
    pub in_flight: i64,
    /// Pending but scheduled for the future (backoff).
    pub delayed: i64,
    pub done: i64,
    pub dead: i64,
}

impl Stats {
    /// Liveness invariant L1 is checked against this after a drain.
    pub fn unfinished(&self) -> i64 {
        self.ready + self.in_flight + self.delayed
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The lease was lost: another worker holds a newer epoch, or the task
    /// already reached a terminal state. The worker must abandon the task and
    /// must never ack it.
    #[error("fenced: task {id} epoch {epoch} is stale")]
    Fenced { id: TaskId, epoch: i64 },

    /// Same idempotency key, different work. Loud on purpose (PLAN.md F11).
    #[error("idempotency key {key:?} already used by task {existing} with different content")]
    IdemKeyConflict { key: String, existing: TaskId },

    #[error("no handler registered for kind {0:?}")]
    NoHandler(String),

    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),

    #[error("migration failed: {0}")]
    Migrate(String),
}

pub type Result<T> = std::result::Result<T, Error>;
