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
yourself. Expect 14 checks against the in-memory store, 17 checks against the
Postgres store, and 8 multi-worker checks.

If you do not have Docker, use the in-memory backend. The in-memory backend
needs no database.

```sh
cargo test --test memory_store
```

## Run a worker

Add a task, then start a worker for it. Use two terminals, because the worker
runs until you stop it.

```sh
cargo run -- enqueue --queue demo --kind noop --idem-key job-1
cargo run -- worker  --queue demo --lease-ttl-secs 5 --concurrency 4
cargo run -- stats   --queue demo
```

Each flag also reads an environment variable. The names are `RIVET_QUEUE`,
`RIVET_LEASE_TTL_SECS`, `RIVET_CONCURRENCY`, `RIVET_RETRY_BACKOFF_SECS`,
`RIVET_POOL_SIZE`, and `RIVET_OWNER`.

The binary knows two demo kinds. `noop` always succeeds. `fail` always fails,
which shows you the retry path and the dead-letter path.

An `enqueue` with a key that you used before prints `duplicate` and does not
add a second task. A producer that retries is normal, and it is not an error.
The same key with different work is an error, because that is a bug in the
producer.

## Status

Sections 0 to 3 are complete. These sections give you the core state machine,
an in-memory store, a Postgres store, one conformance suite that both stores
must pass, the multi-worker runtime, and the `rivet` binary.

These items are not complete yet:

- The idempotency layer
- The dead-letter queue and the retry policy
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

In the worker, the batch size and the concurrency are one value. A worker that
claimed 10 tasks and ran them one after the other would let the lease of task
10 run out while tasks 1 to 9 were busy. A second worker would then claim task
10. The worker would make the duplicate delivery that this design prevents.

A guard runs beside each handler. The guard stops the handler for one of two
reasons: a heartbeat came back fenced, or a local deadline passed. The local
deadline is a monotonic timer, and it is the only clock a worker reads. It
stops work early, and it never gives a time value to the database. Every
decision timestamp comes from the database server.

## Licence

Choose MIT or Apache-2.0.
