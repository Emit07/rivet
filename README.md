# rivet

Rivet is a task queue for distributed systems, written in Rust. Rivet gives
effectively-once execution when a worker fails. A chaos harness tests this
guarantee.

## What it guarantees

Exactly-once delivery is not possible. Rivet does not make this claim. Rivet
gives you two guarantees that work together:

- **Delivery is at-least-once.** A worker can receive one task many times.
- **The side effect is exactly-once.** An idempotency key protects the side
  effect. Delivery 2 to delivery N is a no-op. Each no-op returns the result
  of delivery 1.

Rivet uses two mechanisms. Each mechanism does a different job. Neither
mechanism is sufficient alone.

A fencing token protects the queue state. The technical name for the fencing
token is `lease_epoch`. The fencing token stops a stalled worker from acking a
task that now belongs to a different worker.

The idempotency key protects the side effect. A stalled worker can have a
request in flight. You cannot recall this request. The idempotency key stops
the request from landing twice.

## Quickstart

Do these steps to start rivet:

1. Start the database.

   ```sh
   docker compose up -d rivet-db
   ```

2. Run the tests.

   ```sh
   cargo test
   ```

The committed `.env` file supplies `DATABASE_URL`. You do not need to set it
yourself. Expect 14 checks against the in-memory store and 17 checks against
the Postgres store.

If you do not have Docker, use the in-memory backend. The in-memory backend
needs no database.

```sh
cargo test --test memory_store
```

## Status

Sections 0 to 2 are complete. These sections give you the core state machine,
an in-memory store, a Postgres store, and one conformance suite. Both stores
must pass this suite.

These items are not complete yet:

- Multi-worker leases
- The idempotency layer
- The dead-letter queue
- The chaos harness
- The benchmark

## Design

`rivet::conformance` is a public module. Every rule for the storage layer is
in this module, as a generic check. A new `Store` implementation inherits the
full suite. You do not need to test a new store in isolation.

The state machine has three states: `pending`, `done`, and `dead`. There is no
`claimed` state. A claimed task is a `pending` task with a `visible_at` value
in the future.

This design combines two conditions into one indexed check: a task that is
runnable now, and a task with an expired lease. Crash recovery uses the normal
claim path for this reason. Rivet needs no reaper daemon and no leader
election.

## Licence

Choose MIT or Apache-2.0.
