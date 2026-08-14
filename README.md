# rivet

A distributed task queue in Rust with **effectively-once** execution under
worker failure — and a chaos harness that tries to break it.

## What it guarantees

Exactly-once *delivery* is impossible, and rivet does not claim it. What it
gives you is the pair that actually works:

- **Delivery is at-least-once.** A task may be handed to a worker many times.
- **The side effect is exactly-once**, because it is guarded by an idempotency
  key, so the 2nd..Nth delivery is a no-op that returns the 1st result.

Two mechanisms do two different jobs, and neither is sufficient alone. A
**fencing token** (`lease_epoch`) protects the queue state: it stops a stalled
worker from acking a task that now belongs to somebody else. The **idempotency
key** protects the effect: a stalled worker's already in-flight request cannot
be recalled, and only the key stops it landing twice.

## Quickstart

```sh
docker compose up -d rivet-db
cargo test
```

That is all — `DATABASE_URL` comes from the committed `.env`. Expect 14 checks
against the in-memory store and 17 against Postgres.

No Docker? The in-memory backend needs nothing:

```sh
cargo test --test memory_store
```

## Status

Sections 0–2 are done: the core state machine, an in-memory store, a Postgres
store, and one conformance suite that both backends must pass. Multi-worker
leases, the idempotency layer, the dead-letter queue, the chaos harness and the
benchmark are still to come.

## Design

`rivet::conformance` is public. Every rule the storage layer must obey lives
there as a generic check, so any new `Store` implementation inherits the whole
suite rather than being tested in isolation.

The state machine has three states — `pending`, `done`, `dead`. There is no
`claimed` state: a claimed task is a `pending` task whose `visible_at` is in the
future. That collapses "runnable now" and "lease expired, take it back" into a
single indexed predicate, so crash recovery rides on the ordinary claim path and
needs no reaper daemon and no leader election.

## Licence

MIT or Apache-2.0, at your option.
