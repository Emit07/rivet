# rivet benchmark

Run at 2026-08-25 16:26:14.018529+00.

| Workers | Throughput (task/s) | p50 e2e | p99 e2e | p50 service | p99 service |
|---|---|---|---|---|---|
| 1 | 315 | 13541.1 ms | 17005.9 ms | 3.9 ms | 17.3 ms |
| 4 | 654 | 8369.8 ms | 9385.6 ms | 9.4 ms | 37.4 ms |
| 16 | 1526 | 3823.0 ms | 3950.5 ms | 23.1 ms | 50.4 ms |

End to end is `updated_at - created_at`: enqueue to ack, waiting included.
Service is claim to ack, which is the part the queue controls.
Both come from the Postgres clock, so container clock skew cannot reach them.

The workload is offered as one backlog, so the end-to-end columns are mostly
the time a task waited its turn. They measure the size of the backlog. Use
`--rate N` to offer load below capacity, which is what makes end-to-end
latency a property of the queue. Service time is unaffected either way.

## Samples

| Workers | Samples after warm-up | Retried |
|---|---|---|
| 1 | 4388 | 0 |
| 4 | 4106 | 0 |
| 16 | 1232 | 0 |

A retried task ran more than once, so its end-to-end value holds a backoff
wait. Under a clean bench run this column is 0.

## How to repeat it

```sh
./target/release/chaos bench --workers 1,4,16 --tasks 5000 --warmup-secs 3
```

- tasks per run: 5000
- offered load: the whole workload is inserted before the workers start
- handler: `noop`
- payload: 80 bytes
- warm-up discarded: 3s
- lease: 2s
- concurrency per worker: 4
- pool size per worker: 2
- machine: Intel(R) Core(TM) i5-4300U CPU @ 1.90GHz, 4 hardware threads
- postgres: PostgreSQL 18.6 (Debian 18.6-1.pgdg13+2) on x86_64-pc-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit
