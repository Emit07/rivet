//! The `effect-svc` binary. See the crate docs for what the service promises.

use clap::Parser;
use sqlx::postgres::PgPoolOptions;

#[derive(Parser)]
#[command(name = "effect-svc", version, about = "Exactly-once side effect store")]
struct Cli {
    /// The effect database. This is not the queue database (PLAN.md §2).
    #[arg(long, env = "EFFECT_DATABASE_URL")]
    database_url: String,
    #[arg(long, env = "EFFECT_BIND", default_value = "127.0.0.1:8081")]
    bind: String,
    /// One connection per worker that can have an effect in flight.
    #[arg(long, env = "EFFECT_POOL_SIZE", default_value_t = 16)]
    pool_size: u32,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = dotenvy::dotenv();
    let cli = Cli::parse();

    let pool = PgPoolOptions::new()
        .max_connections(cli.pool_size)
        .connect(&cli.database_url)
        .await?;
    effect_svc::MIGRATOR.run(&pool).await?;

    let listener = tokio::net::TcpListener::bind(&cli.bind).await?;
    eprintln!("effect-svc: listening on {}", listener.local_addr()?);
    axum::serve(listener, effect_svc::app(pool)).await?;
    Ok(())
}
