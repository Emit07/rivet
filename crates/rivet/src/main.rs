//! The `rivet` command line program.
//!
//! Every option also reads an environment variable, because the Section 6
//! compose file configures workers with the environment and a person at a
//! terminal wants flags. clap gives both from one declaration.
//!
//! `rivet dlq` is not here yet. Phase 5.3 adds it, together with the retry
//! policy it reports on.

use clap::{Args, Parser, Subcommand};
use rivet::worker::Config;
use rivet::{EffectClient, NewTask, PostgresStore, Store, Task, Worker};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser)]
#[command(name = "rivet", version, about = "Effectively-once task queue")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Claim tasks and run them until the process stops.
    Worker(WorkerArgs),
    /// Add one task.
    Enqueue(EnqueueArgs),
    /// Print the queue counters.
    Stats(Common),
}

#[derive(Args, Clone)]
struct Common {
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,
    #[arg(long, env = "RIVET_QUEUE", default_value = rivet::DEFAULT_QUEUE)]
    queue: String,
}

#[derive(Args)]
struct WorkerArgs {
    #[command(flatten)]
    common: Common,
    /// How long a claim holds a task before another worker may take it.
    #[arg(long, env = "RIVET_LEASE_TTL_SECS", default_value_t = 30)]
    lease_ttl_secs: u64,
    /// Claim batch size and handler concurrency. One value, see worker docs.
    #[arg(long, env = "RIVET_CONCURRENCY", default_value_t = 8)]
    concurrency: usize,
    /// Wait before a failed task becomes visible again.
    #[arg(long, env = "RIVET_RETRY_BACKOFF_SECS", default_value_t = 5)]
    retry_backoff_secs: u64,
    /// Connections per worker process. 16 workers x 4 fits the 200 that the
    /// compose file gives Postgres. See PLAN.md 2.2.
    #[arg(long, env = "RIVET_POOL_SIZE", default_value_t = 4)]
    pool_size: u32,
    /// Written to `lease_owner`. Diagnostic only.
    #[arg(long, env = "RIVET_OWNER")]
    owner: Option<String>,
    /// Where the `effect` kind sends its work.
    #[arg(
        long,
        env = "RIVET_EFFECT_URL",
        default_value = "http://127.0.0.1:8081"
    )]
    effect_url: String,
}

#[derive(Args)]
struct EnqueueArgs {
    #[command(flatten)]
    common: Common,
    /// Which handler runs this task.
    #[arg(long)]
    kind: String,
    /// The idempotency key. Unique per queue, and it is what makes the side
    /// effect exactly-once, so it must describe the work and not the attempt.
    #[arg(long)]
    idem_key: String,
    #[arg(long, default_value = "{}")]
    payload: String,
    #[arg(long, default_value_t = rivet::DEFAULT_MAX_ATTEMPTS)]
    max_attempts: i32,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Ignore a missing .env: in the compose file the environment is already set.
    let _ = dotenvy::dotenv();
    let cli = Cli::parse();

    match cli.command {
        Command::Worker(args) => {
            let store =
                Arc::new(PostgresStore::connect(&args.common.database_url, args.pool_size).await?);
            let cfg = Config {
                queue: args.common.queue.clone(),
                lease_ttl: Duration::from_secs(args.lease_ttl_secs),
                concurrency: args.concurrency,
                retry_backoff: Duration::from_secs(args.retry_backoff_secs),
                ..Config::default()
            };
            let cfg = match args.owner {
                Some(owner) => Config { owner, ..cfg },
                None => cfg,
            };
            eprintln!(
                "rivet: worker {} on queue {:?}, lease {}s, concurrency {}",
                cfg.owner, cfg.queue, args.lease_ttl_secs, cfg.concurrency
            );
            demo_handlers(Worker::new(store, cfg), &args.effect_url)
                .run()
                .await;
        }

        Command::Enqueue(args) => {
            let store = PostgresStore::connect(&args.common.database_url, 1).await?;
            let payload: Value = serde_json::from_str(&args.payload)?;
            let task = NewTask::new(args.kind, payload, args.idem_key)
                .queue(args.common.queue)
                .max_attempts(args.max_attempts);
            let result = store.enqueue(task).await?;
            // A repeated enqueue is normal producer behaviour, not an error,
            // but the operator still wants to know which one happened.
            let label = if result.is_duplicate() {
                "duplicate"
            } else {
                "created"
            };
            println!("{label} {}", result.id());
        }

        Command::Stats(common) => {
            let store = PostgresStore::connect(&common.database_url, 1).await?;
            let s = store.stats(&common.queue).await?;
            println!(
                "ready {} in_flight {} delayed {} done {} dead {}",
                s.ready, s.in_flight, s.delayed, s.done, s.dead
            );
        }
    }
    Ok(())
}

/// The kinds the shipped binary knows. `effect` is the one the chaos run
/// measures: it is the only kind with a side effect outside the queue. The
/// other two exercise the ack path and the retry path.
fn demo_handlers(w: Worker<PostgresStore>, effect_url: &str) -> Worker<PostgresStore> {
    w.register("noop", |_: Task| async { Ok(()) })
        .register("fail", |t: Task| async move {
            Err(format!("task {} always fails", t.id).into())
        })
        .register(
            "effect",
            rivet::effect::handler(EffectClient::new(effect_url)),
        )
}
