//! Postgres [`Store`]. The real backend.
//!
//! # Every timestamp comes from the server
//!
//! No statement here ever binds a computed instant. Durations are sent as whole
//! milliseconds and the *server* writes `now() + $n * INTERVAL '1 millisecond'`.
//! A worker with a wrong clock therefore cannot shorten or extend a lease
//! (PLAN.md F5).
//!
//! # 0 rows affected means fenced
//!
//! `ack`, `nack` and `heartbeat` all carry `lease_epoch` in the WHERE clause.
//! Postgres reports how many rows an UPDATE touched, so "the caller lost the
//! lease" and "the write was skipped" are the same observation, with no
//! read-then-write race in between.

use crate::store::Store;
use crate::types::*;
use async_trait::async_trait;
use serde_json::Value;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;

/// Roughly a century, in milliseconds. A nonsense lease is clamped here so it
/// cannot overflow the timestamp arithmetic and land *behind* now(), which
/// would quietly make a task claimable by two workers at once. Mirrors the
/// saturating `deadline()` in [`crate::memory`].
const MAX_MILLIS: i64 = 100 * 365 * 24 * 60 * 60 * 1000;

fn millis(d: Duration) -> i64 {
    d.as_millis().min(MAX_MILLIS as u128) as i64
}

pub struct PostgresStore {
    pool: PgPool,
}

impl PostgresStore {
    /// Wrap an existing pool. This assumes the migrations already ran. This
    /// is the path `#[sqlx::test]` uses, because the macro migrates for us.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Connect and bring the schema up to date.
    ///
    /// `max_conns` is per process, not per cluster. 4 is the default in the
    /// compose file: 16 workers x 4 = 64 connections, which fits under the
    /// `max_connections=200` set there. sqlx's own default of 10 would exhaust
    /// Postgres's default of 100 at 16 workers and read as a throughput
    /// ceiling in the Section 7 benchmark.
    pub async fn connect(url: &str, max_conns: u32) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(max_conns)
            .connect(url)
            .await?;
        sqlx::migrate!()
            .run(&pool)
            .await
            .map_err(|e| Error::Migrate(e.to_string()))?;
        Ok(Self::new(pool))
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Run a fenced UPDATE. 0 rows means the caller no longer holds the lease.
    async fn fenced(
        &self,
        q: sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
        id: TaskId,
        epoch: i64,
    ) -> Result<()> {
        if q.execute(&self.pool).await?.rows_affected() == 0 {
            return Err(Error::Fenced { id, epoch });
        }
        Ok(())
    }
}

#[async_trait]
impl Store for PostgresStore {
    async fn enqueue(&self, new: NewTask) -> Result<Enqueued> {
        let inserted: Option<TaskId> = sqlx::query_scalar(
            "INSERT INTO tasks (queue, kind, payload, idem_key, max_attempts)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (queue, idem_key) DO NOTHING
             RETURNING id",
        )
        .bind(&new.queue)
        .bind(&new.kind)
        .bind(&new.payload)
        .bind(&new.idem_key)
        .bind(new.max_attempts)
        .fetch_optional(&self.pool)
        .await?;

        if let Some(id) = inserted {
            return Ok(Enqueued::Created(id));
        }

        // No race here. DO NOTHING waits on the conflicting insert's speculative
        // lock, so by the time it returns nothing the other row is *committed*
        // and this second statement's snapshot is guaranteed to see it.
        let (id, kind, payload): (TaskId, String, Value) = sqlx::query_as(
            "SELECT id, kind, payload FROM tasks WHERE queue = $1 AND idem_key = $2",
        )
        .bind(&new.queue)
        .bind(&new.idem_key)
        .fetch_one(&self.pool)
        .await?;

        // Producer retrying the identical enqueue is normal at-least-once
        // behaviour. Same key with different work is a real bug (F11).
        if kind == new.kind && payload == new.payload {
            Ok(Enqueued::Duplicate(id))
        } else {
            Err(Error::IdemKeyConflict {
                key: new.idem_key,
                existing: id,
            })
        }
    }

    async fn claim(
        &self,
        queue: &str,
        owner: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<Task>> {
        // One round trip: pick the candidates, bury the exhausted ones, hand
        // out the rest.
        //
        // MATERIALIZED is not decoration. Inlined, `cand` would be evaluated
        // once per reference and `FOR UPDATE SKIP LOCKED` would lock two
        // different row sets. PG12+ materializes a multiply-referenced CTE
        // anyway; the keyword stops the correctness argument from resting on
        // planner behaviour.
        //
        // `buried` and `claimed` read the same snapshot of `cand` and their
        // predicates are disjoint, so no row is updated twice (which Postgres
        // does not allow). A data-modifying CTE runs even though the outer
        // SELECT does not reference it, so `buried` fires regardless.
        //
        // The burial reason is two bound parameters and not two SQL literals,
        // so the text cannot become different from the constants that the
        // Section 6 verifier reads.
        let rows = sqlx::query_as::<_, Task>(
            "WITH cand AS MATERIALIZED (
                 SELECT id FROM tasks
                 WHERE state = 'pending' AND queue = $1 AND visible_at <= now()
                 ORDER BY visible_at
                 LIMIT $2
                 FOR UPDATE SKIP LOCKED
             ),
             buried AS (
                 UPDATE tasks t SET
                     state = 'dead',
                     updated_at = now(),
                     last_error = CASE
                         WHEN t.lease_owner IS NOT NULL THEN $5
                         WHEN t.last_error IS NOT NULL THEN t.last_error || ' | ' || $6
                         ELSE $5
                     END
                 FROM cand
                 WHERE t.id = cand.id AND t.attempts >= t.max_attempts
                 RETURNING t.id
             ),
             claimed AS (
                 UPDATE tasks t SET
                     attempts    = t.attempts + 1,
                     lease_epoch = t.lease_epoch + 1,
                     lease_owner = $3,
                     visible_at  = now() + ($4::bigint * INTERVAL '1 millisecond'),
                     updated_at  = now()
                 FROM cand
                 WHERE t.id = cand.id AND t.attempts < t.max_attempts
                 RETURNING t.*
             )
             SELECT * FROM claimed",
        )
        .bind(queue)
        .bind(limit as i64)
        .bind(owner)
        .bind(millis(lease))
        .bind(DEAD_WORKER_LOST)
        .bind(DEAD_HANDLER_ERROR)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn ack(&self, id: TaskId, epoch: i64) -> Result<()> {
        let q = sqlx::query(
            "UPDATE tasks SET state = 'done', updated_at = now()
             WHERE id = $1 AND lease_epoch = $2 AND state = 'pending'",
        )
        .bind(id)
        .bind(epoch);
        self.fenced(q, id, epoch).await
    }

    async fn nack(&self, id: TaskId, epoch: i64, error: &str, backoff: Duration) -> Result<()> {
        let q = sqlx::query(
            // lease_owner is released, not held. Without that a backing-off
            // task would still count as in flight in `stats`.
            "UPDATE tasks SET
                 visible_at  = now() + ($4::bigint * INTERVAL '1 millisecond'),
                 lease_owner = NULL,
                 last_error  = $3,
                 updated_at  = now()
             WHERE id = $1 AND lease_epoch = $2 AND state = 'pending'",
        )
        .bind(id)
        .bind(epoch)
        .bind(error)
        .bind(millis(backoff));
        self.fenced(q, id, epoch).await
    }

    async fn heartbeat(&self, id: TaskId, epoch: i64, lease: Duration) -> Result<()> {
        let q = sqlx::query(
            // Extend only. The epoch stays put, or the worker would fence
            // itself on its own ack.
            "UPDATE tasks SET
                 visible_at = now() + ($3::bigint * INTERVAL '1 millisecond'),
                 updated_at = now()
             WHERE id = $1 AND lease_epoch = $2 AND state = 'pending'",
        )
        .bind(id)
        .bind(epoch)
        .bind(millis(lease));
        self.fenced(q, id, epoch).await
    }

    async fn sweep_dead(&self, queue: &str) -> Result<u64> {
        // The same CASE as the `buried` CTE in `claim`. A row here has an
        // expired lease, so `lease_owner IS NOT NULL` means the last worker
        // never answered.
        let n = sqlx::query(
            "UPDATE tasks SET
                 state = 'dead',
                 updated_at = now(),
                 last_error = CASE
                     WHEN lease_owner IS NOT NULL THEN $2
                     WHEN last_error IS NOT NULL THEN last_error || ' | ' || $3
                     ELSE $2
                 END
             WHERE queue = $1
               AND state = 'pending'
               AND visible_at <= now()
               AND attempts >= max_attempts",
        )
        .bind(queue)
        .bind(DEAD_WORKER_LOST)
        .bind(DEAD_HANDLER_ERROR)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(n)
    }

    async fn list_dead(&self, queue: &str, limit: usize) -> Result<Vec<Task>> {
        let rows = sqlx::query_as::<_, Task>(
            "SELECT * FROM tasks WHERE queue = $1 AND state = 'dead'
             ORDER BY updated_at DESC, id DESC LIMIT $2",
        )
        .bind(queue)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn requeue(&self, id: TaskId) -> Result<bool> {
        let n = sqlx::query(
            // The epoch moves. A worker that stopped while it held this task
            // must not ack the new attempt when it starts again.
            "UPDATE tasks SET
                 state       = 'pending',
                 attempts    = 0,
                 visible_at  = now(),
                 lease_epoch = lease_epoch + 1,
                 lease_owner = NULL,
                 last_error  = NULL,
                 updated_at  = now()
             WHERE id = $1 AND state = 'dead'",
        )
        .bind(id)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(n == 1)
    }

    async fn purge_dead(&self, queue: &str) -> Result<u64> {
        let n = sqlx::query("DELETE FROM tasks WHERE queue = $1 AND state = 'dead'")
            .bind(queue)
            .execute(&self.pool)
            .await?
            .rows_affected();
        Ok(n)
    }

    async fn get(&self, id: TaskId) -> Result<Option<Task>> {
        let t = sqlx::query_as::<_, Task>("SELECT * FROM tasks WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(t)
    }

    async fn stats(&self, queue: &str) -> Result<Stats> {
        // One now() for the whole row, so the buckets cannot double-count or
        // drop a task that crosses its lease deadline mid-query.
        let (ready, in_flight, delayed, done, dead): (i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT
                 count(*) FILTER (WHERE state = 'pending' AND visible_at <= now()),
                 count(*) FILTER (WHERE state = 'pending' AND visible_at > now()
                                    AND lease_owner IS NOT NULL),
                 count(*) FILTER (WHERE state = 'pending' AND visible_at > now()
                                    AND lease_owner IS NULL),
                 count(*) FILTER (WHERE state = 'done'),
                 count(*) FILTER (WHERE state = 'dead')
             FROM tasks WHERE queue = $1",
        )
        .bind(queue)
        .fetch_one(&self.pool)
        .await?;

        Ok(Stats {
            ready,
            in_flight,
            delayed,
            done,
            dead,
        })
    }
}
