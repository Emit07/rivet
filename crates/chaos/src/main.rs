//! The chaos harness (PLAN.md Section 6).
//!
//! It fills a queue, starts worker processes, kills them in three different
//! ways while they work, lets the queue settle, and then reads both databases
//! to check the invariants. Exit 0 means every invariant held.
//!
//! # The three modes
//!
//! | Mode | What it does | What it covers |
//! |---|---|---|
//! | `kill` | SIGKILL a worker at a random moment, restart it | the failures nobody thought of |
//! | `failpoint` | the worker aborts itself at a named point | W1 and W2, on purpose |
//! | `zombie` | SIGSTOP a worker, then SIGCONT it | a worker that is absent but not dead |
//!
//! One seed drives the whole run, and each worker gets `seed ^ slot`, so a run
//! that fails can be repeated.
//!
//! # A green run is not automatically a pass
//!
//! The verifier also requires that at least one ack was fenced. If none was,
//! the zombie window was never reached and the F2 proof is empty. See
//! [`verify::Report::failures`].

mod bench;
mod supervisor;
mod verify;

use clap::{Parser, Subcommand, ValueEnum};
use rivet::{NewTask, PostgresStore, Store};
use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use supervisor::{Spec, Supervisor};
use tokio::task::JoinSet;
use verify::Counts;

type Fallible<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Copy, Clone, PartialEq, Eq, ValueEnum)]
enum Mode {
    /// All three, mixed. This is the run that Section 6 reports.
    All,
    Kill,
    Failpoint,
    Zombie,
}

#[derive(Parser)]
#[command(
    name = "chaos",
    version,
    about = "Kill rivet workers, then check the invariants"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Option<Cmd>,

    #[arg(long, env = "DATABASE_URL")]
    database_url: String,
    #[arg(long, env = "EFFECT_DATABASE_URL")]
    effect_database_url: String,
    #[arg(
        long,
        env = "RIVET_EFFECT_URL",
        default_value = "http://127.0.0.1:8081"
    )]
    effect_url: String,
    #[arg(long, env = "RIVET_QUEUE", default_value = "chaos")]
    queue: String,
    /// The `rivet` binary. Beside this one by default.
    #[arg(long, env = "RIVET_BIN")]
    rivet_bin: Option<PathBuf>,

    #[arg(long, default_value_t = 4)]
    workers: usize,
    #[arg(long, default_value_t = 2000)]
    tasks: usize,
    /// Tasks whose handler always fails. They prove the dead-letter reason is
    /// honest: these die of a handler error, the rest die of a lost worker.
    #[arg(long, default_value_t = 2)]
    poison: usize,
    #[arg(long, value_enum, default_value_t = Mode::All)]
    mode: Mode,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// How long to keep killing workers. The run also stops early once every
    /// task has settled.
    #[arg(long, default_value_t = 30)]
    duration_secs: u64,
    /// How long to wait for the queue to drain after the chaos stops. A drain
    /// that does not finish in this time is an L1 failure.
    #[arg(long, default_value_t = 180)]
    drain_secs: u64,
    /// Average time between two chaos events.
    #[arg(long, default_value_t = 400)]
    interval_ms: u64,

    #[arg(long, default_value_t = 2)]
    lease_ttl_secs: u64,
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    #[arg(long, default_value_t = 2)]
    pool_size: u32,
    /// Turn off the stall that opens the zombie window on purpose. The run then
    /// has to fail on "no ack was ever fenced", which is the check that this
    /// flag exists to demonstrate.
    #[arg(long)]
    no_stall: bool,
    /// Keep whatever is already in the two databases. The default empties them,
    /// because a count of effects from an earlier run is not evidence about
    /// this one.
    #[arg(long)]
    keep: bool,
}

/// With no subcommand the binary does the chaos run, which is what compose
/// starts and what Section 6 reports.
#[derive(Subcommand)]
enum Cmd {
    /// Measure throughput and latency instead of breaking things (Section 7).
    Bench(bench::Bench),
}

impl Cli {
    fn lease_ttl(&self) -> Duration {
        Duration::from_secs(self.lease_ttl_secs)
    }

    /// The points that make a worker abort itself. Low probabilities: each one
    /// costs a whole batch of tasks, which then have to wait out a lease.
    fn abort_points(&self) -> String {
        match self.mode {
            Mode::All | Mode::Failpoint => {
                "after_claim:0.02,mid_effect:0.03,after_effect_before_ack:0.05".into()
            }
            Mode::Kill | Mode::Zombie => String::new(),
        }
    }

    /// The stall is armed in every mode, because it is the only thing that
    /// reaches the zombie window reliably. See `rivet::failpoint::stall`.
    fn stall_points(&self) -> String {
        match self.no_stall {
            true => String::new(),
            false => "stall_before_ack:0.05".into(),
        }
    }

    fn spec(&self) -> Fallible<Spec> {
        let bin = match &self.rivet_bin {
            Some(p) => p.clone(),
            None => std::env::current_exe()?
                .parent()
                .ok_or("the chaos binary has no directory")?
                .join("rivet"),
        };
        if !bin.exists() {
            return Err(format!("no rivet binary at {}", bin.display()).into());
        }
        warn_if_stale(&bin);
        Ok(Spec {
            bin,
            database_url: self.database_url.clone(),
            effect_url: self.effect_url.clone(),
            queue: self.queue.clone(),
            lease_ttl: self.lease_ttl(),
            concurrency: self.concurrency,
            pool_size: self.pool_size,
            // Short, because the run is short. A task that fails here has to
            // come back inside the run or it looks like a lost task.
            retry_backoff_secs: 1,
            retry_backoff_cap_secs: 4,
            abort_points: self.abort_points(),
            stall_points: self.stall_points(),
            // Longer than the lease, or the task is never stolen and the ack
            // that follows the stall is accepted rather than fenced.
            stall_ms: self.lease_ttl_secs * 1500 + 500,
            seed: self.seed,
        })
    }
}

#[tokio::main]
async fn main() -> Fallible {
    let _ = dotenvy::dotenv();
    let cli = Cli::parse();

    let store = Arc::new(PostgresStore::connect(&cli.database_url, 8).await?);

    // Before the effect store is touched. The default `noop` workload has no
    // side effect, so a bench run must not need the effect service to be up.
    if let Some(Cmd::Bench(b)) = &cli.cmd {
        return bench::run(&cli, b, &store).await;
    }

    let effect_db = PgPoolOptions::new()
        .max_connections(2)
        .connect(&cli.effect_database_url)
        .await?;
    // The service migrates this too. Doing it here as well means the harness
    // does not have to wait for the service before it can read a table.
    effect_svc::MIGRATOR.run(&effect_db).await?;

    if !cli.keep {
        reset(store.pool(), &effect_db).await?;
    }
    wait_for_effect_svc(&cli.effect_url).await?;

    let mut counts = Counts {
        enqueued: enqueue_all(&store, &cli).await?,
        ..Counts::default()
    };

    // The supervisor kills its workers when it is dropped. Everything that can
    // return early below is inside this scope for that reason.
    let mut sup = Supervisor::new(cli.spec()?);
    let outcome = tokio::select! {
        r = run(&mut sup, &cli, &store, &mut counts) => r,
        _ = tokio::signal::ctrl_c() => Err("interrupted".into()),
    };
    // Before the verifier reads anything. A worker that is still claiming would
    // make the numbers a moving target.
    sup.shutdown();
    counts.fenced_acks = sup.fenced_acks();
    outcome?;

    let report = verify::collect(store.pool(), &effect_db, &cli.queue, counts).await?;
    report.print();
    // `exit` runs no destructor, and the workers are already stopped above.
    if !report.ok() {
        std::process::exit(1);
    }
    Ok(())
}

/// Start the workers, break them, and wait for the queue to settle.
async fn run(
    sup: &mut Supervisor,
    cli: &Cli,
    store: &PostgresStore,
    counts: &mut Counts,
) -> Fallible {
    for i in 0..cli.workers {
        // In `all`, half the workers carry the abort points. The other half
        // stay up long enough to finish work, or the run makes no progress.
        let armed = match cli.mode {
            Mode::Failpoint => true,
            Mode::All => i % 2 == 0,
            Mode::Kill | Mode::Zombie => false,
        };
        sup.spawn(armed)?;
    }
    eprintln!(
        "chaos: {} workers, {} tasks, seed {}, lease {:?}",
        cli.workers,
        counts.enqueued,
        cli.seed,
        cli.lease_ttl()
    );

    let mut rng = Rng::new(cli.seed);
    let end = Instant::now() + Duration::from_secs(cli.duration_secs);
    let mut next_print = Instant::now();

    while Instant::now() < end {
        // Jittered, so the events do not land in step with the lease or the
        // poll interval.
        let wait = Duration::from_millis(cli.interval_ms).mul_f64(0.5 + rng.f64());
        tokio::time::sleep(wait).await;

        sup.resume_due()?;
        counts.aborts += sup.reap()?.aborts;

        match cli.mode {
            // Nothing to do: these workers kill themselves, and `reap` above
            // notices and replaces them.
            Mode::Failpoint => {}
            Mode::Kill => kill(sup, &mut rng, counts)?,
            Mode::Zombie => zombie(sup, &mut rng, cli, counts)?,
            Mode::All => match rng.f64() < 0.5 {
                true => kill(sup, &mut rng, counts)?,
                false => zombie(sup, &mut rng, cli, counts)?,
            },
        }

        let s = store.stats(&cli.queue).await?;
        if next_print <= Instant::now() {
            eprintln!(
                "chaos: ready {} in flight {} delayed {} done {} dead {} (kill {} abort {} zombie {})",
                s.ready,
                s.in_flight,
                s.delayed,
                s.done,
                s.dead,
                counts.kills,
                counts.aborts,
                counts.zombies
            );
            next_print = Instant::now() + Duration::from_secs(2);
        }
        if s.done + s.dead == counts.enqueued {
            eprintln!("chaos: every task settled, stopping early");
            break;
        }
    }

    // The chaos is over. A frozen worker would hold its tasks past the drain,
    // and an armed one would keep aborting, so neither is left in place.
    sup.resume_all()?;
    sup.disarm()?;
    drain(sup, cli, store).await
}

fn kill(sup: &mut Supervisor, rng: &mut Rng, counts: &mut Counts) -> Fallible {
    if sup.len() == 0 {
        return Ok(());
    }
    let i = rng.below(sup.len());
    sup.kill_and_replace(i)?;
    counts.kills += 1;
    Ok(())
}

fn zombie(sup: &mut Supervisor, rng: &mut Rng, cli: &Cli, counts: &mut Counts) -> Fallible {
    if sup.len() == 0 {
        return Ok(());
    }
    let i = rng.below(sup.len());
    // Longer than the lease, so the task really is taken by somebody else
    // while this worker is away.
    let nap = cli.lease_ttl().mul_f64(1.5);
    if sup.stop(i, nap)? {
        counts.zombies += 1;
    }
    Ok(())
}

/// Wait for the queue to settle. Nothing is swept by hand here: a task that
/// only reaches its final state because the harness pushed it there would make
/// L1 meaningless.
async fn drain(sup: &mut Supervisor, cli: &Cli, store: &PostgresStore) -> Fallible {
    let deadline = Instant::now() + Duration::from_secs(cli.drain_secs);
    loop {
        let s = store.stats(&cli.queue).await?;
        if s.ready + s.in_flight + s.delayed == 0 {
            eprintln!("chaos: drained, done {} dead {}", s.done, s.dead);
            return Ok(());
        }
        if Instant::now() > deadline {
            eprintln!(
                "chaos: drain gave up with ready {} in flight {} delayed {}",
                s.ready, s.in_flight, s.delayed
            );
            return Ok(());
        }
        // The workers should be quiet now, but one that dies here would stall
        // the drain and read as an L1 failure.
        sup.reap()?;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Empty both databases.
///
/// The effect table is the evidence for S1, and rows from an earlier run are
/// not evidence about this one. Compose gives these two servers no volume, so
/// in a container run this is already true.
async fn reset(queue_db: &PgPool, effect_db: &PgPool) -> Fallible {
    sqlx::query("TRUNCATE tasks RESTART IDENTITY")
        .execute(queue_db)
        .await?;
    sqlx::query("TRUNCATE dedup, effects RESTART IDENTITY")
        .execute(effect_db)
        .await?;
    eprintln!("chaos: emptied the queue database and the effect database");
    Ok(())
}

/// The workload: one task per effect, plus a few tasks that always fail.
async fn enqueue_all(store: &Arc<PostgresStore>, cli: &Cli) -> Fallible<i64> {
    // 256 at a time. Sequential inserts are the slowest part of a 50000 task
    // run, and an unbounded set would open more connections than the pool has.
    const BATCH: usize = 256;
    let started = Instant::now();
    let mut set = JoinSet::new();

    for i in 0..cli.tasks + cli.poison {
        let poison = i >= cli.tasks;
        let task = match poison {
            false => NewTask::new("effect", json!({ "n": i }), format!("chaos-{i}")),
            // Fewer attempts, so a poison task reaches the dead-letter queue
            // inside a short run instead of looking like a lost task.
            true => NewTask::new("fail", json!({}), format!("poison-{i}")).max_attempts(3),
        }
        .queue(cli.queue.clone());

        let store = store.clone();
        set.spawn(async move { store.enqueue(task).await });
        if set.len() >= BATCH {
            join_all(&mut set).await?;
        }
    }
    join_all(&mut set).await?;

    let n = (cli.tasks + cli.poison) as i64;
    eprintln!("chaos: enqueued {n} tasks in {:?}", started.elapsed());
    Ok(n)
}

async fn join_all(set: &mut JoinSet<rivet::Result<rivet::Enqueued>>) -> Fallible {
    while let Some(joined) = set.join_next().await {
        joined??;
    }
    Ok(())
}

/// Wait until something answers on the effect service's port.
///
/// Without this the first workers would fail every task they take, burn
/// attempts on a service that is only slow to start, and dead-letter work that
/// was never going to fail.
async fn wait_for_effect_svc(url: &str) -> Fallible {
    let addr = url
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_owned();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if tokio::net::TcpStream::connect(&addr).await.is_ok() {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!("effect-svc did not answer on {addr}").into());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Say so if the worker binary is older than this one.
///
/// `cargo run -p chaos` builds the harness and the rivet **library**, and not
/// the rivet **binary**, so a change to the worker can be missing from the
/// processes this harness starts. That produces a green run that describes the
/// code from the last `cargo build --workspace`, which is worse than a red one.
fn warn_if_stale(bin: &std::path::Path) {
    let age = |p: &std::path::Path| std::fs::metadata(p).ok()?.modified().ok();
    let (Some(worker), Ok(here)) = (age(bin), std::env::current_exe().map(|p| age(&p))) else {
        return;
    };
    if here.is_some_and(|here| worker < here) {
        eprintln!(
            "chaos: WARNING {} is older than this harness. Run `cargo build --workspace` \
             first, or this run tests the previous worker.",
            bin.display()
        );
    }
}

/// SplitMix64, the same generator the failpoints use. The harness needs a
/// repeatable sequence, not a good distribution.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `0..n`. `n` is a worker count here, so the modulo bias is
    /// far below anything that matters.
    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }

    fn f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}
