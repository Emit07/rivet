//! In-memory [`Store`]. Used for fast tests and as the reference implementation
//! that the Postgres store must agree with (see [`crate::conformance`]).
//!
//! It uses real wall-clock time and not a fake clock. The same conformance
//! suite runs against Postgres, and Postgres `now()` cannot be rewound. Those
//! tests must use short real lease times for this reason. A fake clock here
//! would be built and never used.

use crate::store::Store;
use crate::types::*;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

#[derive(Default)]
struct Inner {
    tasks: HashMap<TaskId, Task>,
    /// (queue, idem_key) -> task id. Mirrors the UNIQUE index in Postgres.
    idem: HashMap<(String, String), TaskId>,
    next_id: TaskId,
}

// ponytail: one global lock over the whole store. This is fine. This backend
// is for tests and single-process use. Postgres is the store that must scale.
#[derive(Default)]
pub struct MemoryStore {
    inner: Mutex<Inner>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Duration -> chrono, saturating. A negative or absurd lease cannot produce a
/// timestamp in the past, which would silently make a task claimable by two
/// workers at once.
fn deadline(now: DateTime<Utc>, d: Duration) -> DateTime<Utc> {
    chrono::Duration::from_std(d)
        .ok()
        .and_then(|d| now.checked_add_signed(d))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

/// Send a task to the dead-letter queue and record why.
///
/// `lease_owner` is still set when the last attempt kept the lease and never
/// answered, because `nack` releases the owner and a lost worker cannot. This
/// is what tells a killed worker from a handler that gave an error. Mirrors the
/// CASE in [`crate::postgres`].
fn bury(t: &mut Task, now: DateTime<Utc>) {
    t.state = TaskState::Dead;
    t.updated_at = now;
    t.last_error = Some(match (&t.lease_owner, &t.last_error) {
        (Some(_), _) => DEAD_WORKER_LOST.to_string(),
        (None, Some(why)) => format!("{why} | {DEAD_HANDLER_ERROR}"),
        (None, None) => DEAD_WORKER_LOST.to_string(),
    });
}

impl Inner {
    /// Shared guard for every fenced write. Returns the row only if the caller
    /// still holds the lease.
    fn fenced_mut(&mut self, id: TaskId, epoch: i64) -> Result<&mut Task> {
        match self.tasks.get_mut(&id) {
            Some(t) if t.lease_epoch == epoch && t.state == TaskState::Pending => Ok(t),
            _ => Err(Error::Fenced { id, epoch }),
        }
    }
}

#[async_trait]
impl Store for MemoryStore {
    async fn enqueue(&self, new: NewTask) -> Result<Enqueued> {
        let now = Utc::now();
        let mut inner = self.inner.lock().unwrap();

        let key = (new.queue.clone(), new.idem_key.clone());
        if let Some(&existing) = inner.idem.get(&key) {
            let t = &inner.tasks[&existing];
            // Producer retrying the identical enqueue is normal at-least-once
            // behaviour. Same key with different work is a real bug (F11).
            return if t.kind == new.kind && t.payload == new.payload {
                Ok(Enqueued::Duplicate(existing))
            } else {
                Err(Error::IdemKeyConflict {
                    key: new.idem_key,
                    existing,
                })
            };
        }

        inner.next_id += 1;
        let id = inner.next_id;
        inner.tasks.insert(
            id,
            Task {
                id,
                queue: new.queue,
                kind: new.kind,
                payload: new.payload,
                idem_key: new.idem_key,
                state: TaskState::Pending,
                attempts: 0,
                max_attempts: new.max_attempts,
                visible_at: now,
                lease_epoch: 0,
                lease_owner: None,
                last_error: None,
                created_at: now,
                updated_at: now,
            },
        );
        inner.idem.insert(key, id);
        Ok(Enqueued::Created(id))
    }

    async fn claim(
        &self,
        queue: &str,
        owner: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<Task>> {
        let now = Utc::now();
        let mut inner = self.inner.lock().unwrap();

        // Same candidate set the Postgres CTE picks: oldest visible first, and
        // exhausted tasks consume a slot from `limit` just as they do there.
        let mut cand: Vec<(DateTime<Utc>, TaskId)> = inner
            .tasks
            .values()
            .filter(|t| t.state == TaskState::Pending && t.queue == queue && t.visible_at <= now)
            .map(|t| (t.visible_at, t.id))
            .collect();
        cand.sort_unstable();
        cand.truncate(limit);

        let mut claimed = Vec::new();
        for (_, id) in cand {
            let t = inner.tasks.get_mut(&id).expect("id came from this map");
            if t.attempts >= t.max_attempts {
                bury(t, now);
            } else {
                t.attempts += 1;
                t.lease_epoch += 1;
                t.lease_owner = Some(owner.to_string());
                t.visible_at = deadline(now, lease);
                t.updated_at = now;
                claimed.push(t.clone());
            }
        }
        Ok(claimed)
    }

    async fn ack(&self, id: TaskId, epoch: i64) -> Result<()> {
        let now = Utc::now();
        let mut inner = self.inner.lock().unwrap();
        let t = inner.fenced_mut(id, epoch)?;
        t.state = TaskState::Done;
        t.updated_at = now;
        Ok(())
    }

    async fn nack(&self, id: TaskId, epoch: i64, error: &str, backoff: Duration) -> Result<()> {
        let now = Utc::now();
        let mut inner = self.inner.lock().unwrap();
        let t = inner.fenced_mut(id, epoch)?;
        t.visible_at = deadline(now, backoff);
        // Released, not held. Without this a backing-off task would still look
        // in flight in `stats`.
        t.lease_owner = None;
        t.last_error = Some(error.to_string());
        t.updated_at = now;
        Ok(())
    }

    async fn heartbeat(&self, id: TaskId, epoch: i64, lease: Duration) -> Result<()> {
        let now = Utc::now();
        let mut inner = self.inner.lock().unwrap();
        let t = inner.fenced_mut(id, epoch)?;
        // Extend only. The epoch stays put, or the worker would fence itself.
        t.visible_at = deadline(now, lease);
        t.updated_at = now;
        Ok(())
    }

    async fn sweep_dead(&self, queue: &str) -> Result<u64> {
        let now = Utc::now();
        let mut inner = self.inner.lock().unwrap();
        let mut n = 0;
        for t in inner.tasks.values_mut() {
            if t.state == TaskState::Pending
                && t.queue == queue
                && t.visible_at <= now
                && t.attempts >= t.max_attempts
            {
                bury(t, now);
                n += 1;
            }
        }
        Ok(n)
    }

    async fn list_dead(&self, queue: &str, limit: usize) -> Result<Vec<Task>> {
        let inner = self.inner.lock().unwrap();
        let mut dead: Vec<Task> = inner
            .tasks
            .values()
            .filter(|t| t.state == TaskState::Dead && t.queue == queue)
            .cloned()
            .collect();
        dead.sort_unstable_by(|a, b| b.updated_at.cmp(&a.updated_at).then(b.id.cmp(&a.id)));
        dead.truncate(limit);
        Ok(dead)
    }

    async fn requeue(&self, id: TaskId) -> Result<bool> {
        let now = Utc::now();
        let mut inner = self.inner.lock().unwrap();
        match inner.tasks.get_mut(&id) {
            Some(t) if t.state == TaskState::Dead => {
                t.state = TaskState::Pending;
                t.attempts = 0;
                t.visible_at = now;
                // The old holder must not be able to ack the new attempt.
                t.lease_epoch += 1;
                t.lease_owner = None;
                t.last_error = None;
                t.updated_at = now;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn purge_dead(&self, queue: &str) -> Result<u64> {
        let mut inner = self.inner.lock().unwrap();
        let gone: Vec<(TaskId, String)> = inner
            .tasks
            .values()
            .filter(|t| t.state == TaskState::Dead && t.queue == queue)
            .map(|t| (t.id, t.idem_key.clone()))
            .collect();
        for (id, key) in &gone {
            inner.tasks.remove(id);
            inner.idem.remove(&(queue.to_string(), key.clone()));
        }
        Ok(gone.len() as u64)
    }

    async fn get(&self, id: TaskId) -> Result<Option<Task>> {
        Ok(self.inner.lock().unwrap().tasks.get(&id).cloned())
    }

    async fn stats(&self, queue: &str) -> Result<Stats> {
        let now = Utc::now();
        let inner = self.inner.lock().unwrap();
        let mut s = Stats::default();
        for t in inner.tasks.values().filter(|t| t.queue == queue) {
            match t.state {
                TaskState::Done => s.done += 1,
                TaskState::Dead => s.dead += 1,
                TaskState::Pending if t.visible_at <= now => s.ready += 1,
                TaskState::Pending if t.lease_owner.is_some() => s.in_flight += 1,
                TaskState::Pending => s.delayed += 1,
            }
        }
        Ok(s)
    }
}
