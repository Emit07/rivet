//! `chaos bench` (PLAN.md Section 7).
//!
//! # Every number comes from one clock
//!
//! The latencies are read from the task rows, not from anything a worker
//! recorded. End to end is `updated_at - created_at`. Service time is
//! `updated_at - visible_at + lease_ttl`, because a claim sets
//! `visible_at = now() + lease_ttl` and the ack that follows sets `updated_at`
//! and leaves `visible_at` alone. Both endpoints are written by the Postgres
//! server, so the clock skew between the harness container, the worker
//! containers and the database cannot reach the result.
//!
//! `ponytail:` a heartbeat also moves `visible_at`, so service time is really
//! "since the last lease refresh". The bench handlers finish in milliseconds
//! and the first heartbeat is at `lease_ttl / 3`, so no heartbeat fires. A
//! benchmark with slow handlers would need the claim time stored in its own
//! column.
//!
//! # Two ways to offer the load, and they measure different things
//!
//! With `--rate 0` (the default) every task is inserted **before** the workers
//! start. The queue then holds a full backlog and the run measures how fast the
//! workers drain it. Inserting while the workers run would cap the result at
//! the speed of this program's inserts and report it as a queue number.
//!
//! With `--rate N` the workers start first and tasks arrive at N per second.
//! That is the shape that makes end-to-end latency mean something: under a
//! backlog, `updated_at - created_at` is mostly the time a task spent waiting
//! its turn, so it measures the size of the backlog and not the queue.

use crate::supervisor::Supervisor;
use crate::{Cli, Fallible};
use rivet::{NewTask, PostgresStore, Store};
use serde_json::json;
use sqlx::Row as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

#[derive(clap::Args)]
pub struct Bench {
    /// Worker counts to run, in order. One row of the table each.
    #[arg(long, value_delimiter = ',', default_values_t = [1usize, 4, 16])]
    workers: Vec<usize>,
    /// Tasks per run. The same count at every worker count.
    #[arg(long, default_value_t = 5000)]
    tasks: usize,
    /// Tasks offered per second. 0 inserts them all first, which is what
    /// measures throughput. See the module docs.
    #[arg(long, default_value_t = 0)]
    rate: u64,
    /// Discard every task that finished inside this window after the first one
    /// finished, so that pool warm-up and the first cold claim stay out of the
    /// numbers.
    #[arg(long, default_value_t = 3)]
    warmup_secs: u64,
    /// A run that has not drained in this long is a failed run.
    #[arg(long, default_value_t = 300)]
    timeout_secs: u64,
    /// Bytes of filler in each payload. A throughput number without the payload
    /// size is not a number.
    #[arg(long, default_value_t = 64)]
    payload_bytes: usize,
    /// The handler to measure. `noop` measures the queue. `effect` measures the
    /// queue and the effect service together.
    #[arg(long, default_value = "noop")]
    kind: String,
    /// Where to write the report. Also printed to stdout, which is the useful
    /// path inside a container.
    #[arg(long, default_value = "bench/results.md")]
    out: PathBuf,
}

/// One row of the table: one worker count.
struct Row {
    workers: usize,
    throughput: f64,
    p50_e2e: f64,
    p99_e2e: f64,
    p50_service: f64,
    p99_service: f64,
    samples: usize,
    retried: usize,
}

/// One measured task.
struct Sample {
    e2e_ms: f64,
    service_ms: f64,
    /// Seconds since the epoch, from the database server.
    finished_at: f64,
    attempts: i32,
}

pub async fn run(cli: &Cli, b: &Bench, store: &Arc<PostgresStore>) -> Fallible {
    if b.tasks == 0 || b.workers.is_empty() {
        return Err("nothing to measure: --tasks and --workers must not be empty".into());
    }
    let mut rows = Vec::new();
    for &workers in &b.workers {
        rows.push(one_run(cli, b, store, workers).await?);
    }

    let report = markdown(cli, b, &rows, store).await?;
    println!("\n{report}");
    if let Some(dir) = b.out.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir)?;
    }
    match std::fs::write(&b.out, &report) {
        Ok(()) => eprintln!("bench: wrote {}", b.out.display()),
        // Inside the container there is nowhere useful to put it, and the
        // report is on stdout above. Losing the file must not fail the run.
        Err(e) => eprintln!("bench: could not write {}: {e}", b.out.display()),
    }
    Ok(())
}

async fn one_run(cli: &Cli, b: &Bench, store: &Arc<PostgresStore>, workers: usize) -> Fallible<Row> {
    // Rows from the previous worker count are not evidence about this one, and
    // the idempotency keys repeat between runs.
    sqlx::query("DELETE FROM tasks WHERE queue = $1")
        .bind(&cli.queue)
        .execute(store.pool())
        .await?;

    // The chaos spec arms `stall_before_ack` on every worker, which is right
    // for a run that has to reach the ack window and wrong for one that is
    // timing it: a 5% chance of sleeping past the lease put 3.5s into p99
    // service time and had tasks stolen and re-run.
    let mut spec = cli.spec()?;
    spec.abort_points.clear();
    spec.stall_points.clear();

    let mut sup = Supervisor::new(spec);
    let started = Instant::now();

    if b.rate == 0 {
        enqueue(store, b, &cli.queue).await?;
        for _ in 0..workers {
            sup.spawn(false)?;
        }
    } else {
        for _ in 0..workers {
            sup.spawn(false)?;
        }
        enqueue(store, b, &cli.queue).await?;
    }
    eprintln!("bench: {workers} workers, {} tasks, offered", b.tasks);

    drain(&mut sup, cli, store, b).await?;
    // Before the samples are read. A worker that is still acking would make the
    // measured window a moving target.
    sup.shutdown();
    eprintln!("bench: {workers} workers drained in {:?}", started.elapsed());

    summarise(workers, b, samples(cli, store, b).await?)
}

/// Insert the workload.
///
/// `--rate 0` fires them in batches of 256, which is the fastest this can go
/// without opening more connections than the pool has. A rate spaces them out
/// instead, and each insert still runs on its own task so that a slow one does
/// not push the whole schedule back.
async fn enqueue(store: &Arc<PostgresStore>, b: &Bench, queue: &str) -> Fallible {
    const BATCH: usize = 256;
    let pad = "x".repeat(b.payload_bytes);
    let mut set: JoinSet<rivet::Result<rivet::Enqueued>> = JoinSet::new();
    let mut ticker = (b.rate > 0).then(|| {
        let mut t = tokio::time::interval(Duration::from_secs_f64(1.0 / b.rate as f64));
        // Catch up rather than stretch the run if an insert is late.
        t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
        t
    });

    for i in 0..b.tasks {
        if let Some(t) = &mut ticker {
            t.tick().await;
        }
        let task = NewTask::new(&b.kind, json!({ "n": i, "pad": pad }), format!("bench-{i}"))
            .queue(queue.to_owned());
        let store = store.clone();
        set.spawn(async move { store.enqueue(task).await });
        if set.len() >= BATCH {
            join_all(&mut set).await?;
        }
    }
    join_all(&mut set).await
}

async fn join_all(set: &mut JoinSet<rivet::Result<rivet::Enqueued>>) -> Fallible {
    while let Some(joined) = set.join_next().await {
        joined??;
    }
    Ok(())
}

async fn drain(sup: &mut Supervisor, cli: &Cli, store: &PostgresStore, b: &Bench) -> Fallible {
    let deadline = Instant::now() + Duration::from_secs(b.timeout_secs);
    let mut next_print = Instant::now();
    loop {
        let s = store.stats(&cli.queue).await?;
        if s.unfinished() == 0 {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!(
                "bench: not drained after {}s, {} tasks left",
                b.timeout_secs,
                s.unfinished()
            )
            .into());
        }
        // No failpoints are armed here, so a worker that died did so for a real
        // reason. Replace it, or the run stalls and reports a timeout instead.
        let dead = sup.reap()?;
        if dead.aborts + dead.other > 0 {
            eprintln!("bench: replaced {} worker(s)", dead.aborts + dead.other);
        }
        if next_print <= Instant::now() {
            eprintln!("bench: left {} done {} dead {}", s.unfinished(), s.done, s.dead);
            next_print = Instant::now() + Duration::from_secs(5);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Read the latencies out of the task rows. See the module docs for why these
/// two expressions are the right ones.
async fn samples(cli: &Cli, store: &PostgresStore, b: &Bench) -> Fallible<Vec<Sample>> {
    let lease_ms = cli.lease_ttl().as_millis() as f64;
    let rows = sqlx::query(
        "SELECT
           (EXTRACT(EPOCH FROM (updated_at - created_at)) * 1000.0)::double precision AS e2e_ms,
           (EXTRACT(EPOCH FROM (updated_at - visible_at)) * 1000.0)::double precision + $2
             AS service_ms,
           EXTRACT(EPOCH FROM updated_at)::double precision AS finished_at,
           attempts
         FROM tasks
         WHERE queue = $1 AND state = 'done'
         ORDER BY updated_at",
    )
    .bind(&cli.queue)
    .bind(lease_ms)
    .fetch_all(store.pool())
    .await?;

    let all: Vec<Sample> = rows
        .iter()
        .map(|r| Sample {
            e2e_ms: r.get("e2e_ms"),
            service_ms: r.get("service_ms"),
            finished_at: r.get("finished_at"),
            attempts: r.get("attempts"),
        })
        .collect();
    Ok(after_warmup(all, b.warmup_secs))
}

/// Drop everything that finished inside the warm-up window. The window starts
/// at the *first* completion, not at the start of the run, so waiting for the
/// workers to come up does not eat the window.
fn after_warmup(samples: Vec<Sample>, warmup_secs: u64) -> Vec<Sample> {
    let Some(first) = samples.first().map(|s| s.finished_at) else {
        return samples;
    };
    let from = first + warmup_secs as f64;
    samples
        .into_iter()
        .filter(|s| s.finished_at >= from)
        .collect()
}

fn summarise(workers: usize, b: &Bench, samples: Vec<Sample>) -> Fallible<Row> {
    if samples.len() < 2 {
        return Err(format!(
            "bench: {} sample(s) left after a {}s warm-up. Raise --tasks or lower --warmup-secs.",
            samples.len(),
            b.warmup_secs
        )
        .into());
    }
    // The measured window, from the database clock. Using wall time here would
    // put the harness's clock back into a number that has kept it out so far.
    let window = samples.last().unwrap().finished_at - samples[0].finished_at;
    let retried = samples.iter().filter(|s| s.attempts > 1).count();

    let mut e2e: Vec<f64> = samples.iter().map(|s| s.e2e_ms).collect();
    let mut service: Vec<f64> = samples.iter().map(|s| s.service_ms).collect();
    e2e.sort_by(f64::total_cmp);
    service.sort_by(f64::total_cmp);

    Ok(Row {
        workers,
        throughput: match window > 0.0 {
            true => samples.len() as f64 / window,
            false => f64::NAN,
        },
        p50_e2e: pct(&e2e, 0.5),
        p99_e2e: pct(&e2e, 0.99),
        p50_service: pct(&service, 0.5),
        p99_service: pct(&service, 0.99),
        samples: samples.len(),
        retried,
    })
}

/// The `p` quantile of an already sorted slice, nearest rank. No histogram
/// library: a run is thousands of samples, and sorting them is free next to
/// the run itself.
fn pct(sorted: &[f64], p: f64) -> f64 {
    let i = ((p * sorted.len() as f64) as usize).min(sorted.len() - 1);
    sorted[i]
}

/// The report (PLAN.md 7.3). A throughput number without the machine, the
/// Postgres version, the payload size, the concurrency and the pool size is not
/// a number anybody can repeat.
async fn markdown(cli: &Cli, b: &Bench, rows: &[Row], store: &PostgresStore) -> Fallible<String> {
    let pg: String = sqlx::query_scalar("SELECT version()")
        .fetch_one(store.pool())
        .await?;
    // The database clock again, so the report and the samples agree on when.
    let when: String = sqlx::query_scalar("SELECT now()::text")
        .fetch_one(store.pool())
        .await?;
    let payload = json!({ "n": 0, "pad": "x".repeat(b.payload_bytes) }).to_string();
    let cmd: Vec<String> = std::env::args().collect();

    let mut s = String::new();
    s.push_str("# rivet benchmark\n\n");
    s.push_str(&format!("Run at {when}.\n\n"));
    s.push_str("| Workers | Throughput (task/s) | p50 e2e | p99 e2e | p50 service | p99 service |\n");
    s.push_str("|---|---|---|---|---|---|\n");
    for r in rows {
        s.push_str(&format!(
            "| {} | {:.0} | {:.1} ms | {:.1} ms | {:.1} ms | {:.1} ms |\n",
            r.workers, r.throughput, r.p50_e2e, r.p99_e2e, r.p50_service, r.p99_service
        ));
    }
    s.push_str("\nEnd to end is `updated_at - created_at`: enqueue to ack, waiting included.\n");
    s.push_str("Service is claim to ack, which is the part the queue controls.\n");
    s.push_str("Both come from the Postgres clock, so container clock skew cannot reach them.\n");
    if b.rate == 0 {
        s.push_str(
            "\nThe workload is offered as one backlog, so the end-to-end columns are mostly\n\
             the time a task waited its turn. They measure the size of the backlog. Use\n\
             `--rate N` to offer load below capacity, which is what makes end-to-end\n\
             latency a property of the queue. Service time is unaffected either way.\n",
        );
    }

    s.push_str("\n## Samples\n\n| Workers | Samples after warm-up | Retried |\n|---|---|---|\n");
    for r in rows {
        s.push_str(&format!(
            "| {} | {} | {} |\n",
            r.workers, r.samples, r.retried
        ));
    }
    s.push_str("\nA retried task ran more than once, so its end-to-end value holds a backoff\n");
    s.push_str("wait. Under a clean bench run this column is 0.\n");

    s.push_str("\n## How to repeat it\n\n```sh\n");
    s.push_str(&cmd.join(" "));
    s.push_str("\n```\n\n");
    s.push_str(&format!("- tasks per run: {}\n", b.tasks));
    s.push_str(&format!(
        "- offered load: {}\n",
        match b.rate {
            0 => "the whole workload is inserted before the workers start".to_owned(),
            n => format!("{n} tasks/s, workers started first"),
        }
    ));
    s.push_str(&format!("- handler: `{}`\n", b.kind));
    s.push_str(&format!("- payload: {} bytes\n", payload.len()));
    s.push_str(&format!("- warm-up discarded: {}s\n", b.warmup_secs));
    s.push_str(&format!("- lease: {:?}\n", cli.lease_ttl()));
    s.push_str(&format!("- concurrency per worker: {}\n", cli.concurrency));
    s.push_str(&format!("- pool size per worker: {}\n", cli.pool_size));
    s.push_str(&format!("- machine: {}\n", machine()));
    s.push_str(&format!("- postgres: {pg}\n"));
    Ok(s)
}

/// Enough about the machine to make the numbers comparable. `/proc/cpuinfo` is
/// there in the container as well, and it costs no dependency.
fn machine() -> String {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get().to_string())
        .unwrap_or_else(|_| "?".into());
    let model = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("model name"))
                .and_then(|l| l.split_once(':'))
                .map(|(_, v)| v.trim().to_owned())
        })
        .unwrap_or_else(|| "unknown cpu".into());
    format!("{model}, {cores} hardware threads")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(finished_at: f64) -> Sample {
        Sample {
            e2e_ms: 1.0,
            service_ms: 1.0,
            finished_at,
            attempts: 1,
        }
    }

    #[test]
    fn percentiles_are_the_nearest_rank() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(pct(&v, 0.5), 51.0);
        assert_eq!(pct(&v, 0.99), 100.0);
        // The last index, and not one past it.
        assert_eq!(pct(&v, 1.0), 100.0);
        assert_eq!(pct(&[7.0], 0.99), 7.0);
    }

    /// The window starts at the first completion, so a slow worker start-up
    /// does not spend the warm-up before any task has finished.
    #[test]
    fn the_warmup_window_starts_at_the_first_completion() {
        let s = vec![
            sample(1000.0),
            sample(1002.9),
            sample(1003.0),
            sample(1010.0),
        ];
        let kept = after_warmup(s, 3);
        assert_eq!(kept.len(), 2);
        assert_eq!(kept[0].finished_at, 1003.0);
    }

    /// Throughput is measured over the window the samples describe, not over
    /// the whole run, or the discarded warm-up would still lower it.
    #[test]
    fn throughput_covers_the_measured_window_only() {
        let b = Bench {
            workers: vec![1],
            tasks: 10,
            rate: 0,
            warmup_secs: 0,
            timeout_secs: 10,
            payload_bytes: 0,
            kind: "noop".into(),
            out: "bench/results.md".into(),
        };
        // 100 samples, one every 100 ms, so the window is 9.9 s.
        let s: Vec<Sample> = (0..100).map(|i| sample(500.0 + f64::from(i) * 0.1)).collect();
        let row = summarise(4, &b, s).unwrap();
        assert!((row.throughput - 100.0 / 9.9).abs() < 0.01, "{}", row.throughput);
        assert_eq!(row.samples, 100);
    }
}
