//! Phase 4.3: the window between the effect and the ack (PLAN.md W2).
//!
//! This is the test the whole design exists for. A worker does the side effect,
//! and then the process is gone before the queue hears about it. The task is
//! still `pending`, so it will be delivered again. The second delivery runs the
//! handler again, in full. Only the idempotency key stops the second effect.
//!
//! The kill is real. A child `rivet worker` process aborts itself at the
//! `after_effect_before_ack` failpoint, which raises `SIGABRT`: no unwind, no
//! destructor, no orderly close of the connection to Postgres.
//!
//! The two stores are two databases here, exactly as in production. Sharing one
//! database would prove less, and would also collide on `_sqlx_migrations`.

use effect_svc::Count;
use rivet::store::Store;
use rivet::types::*;
use rivet::worker::{Config, Worker};
use rivet::{EffectClient, PostgresStore};
use serde_json::json;
use sqlx::{AssertSqlSafe, PgPool};
use std::process::{Child, Command, ExitStatus};
use std::sync::Arc;
use std::time::Duration;

const QUEUE: &str = "w2";
/// One database per test. They run at the same time, so they must not share.
const EFFECT_DB: &str = "rivet_effect_w2";
const EFFECT_DB_F15: &str = "rivet_effect_f15";
/// SIGABRT. The child must die this way, and not by an ordinary exit.
const SIGABRT: i32 = 6;

/// Swap the database name in the committed `DATABASE_URL`.
///
/// `ponytail:` a plain `rsplit_once('/')`, so a URL with query parameters
/// would need more care. The committed one has none.
fn db_url(name: &str) -> String {
    let base = dotenvy::var("DATABASE_URL").expect("DATABASE_URL, from the committed .env");
    let (prefix, _) = base.rsplit_once('/').expect("a URL with a database name");
    format!("{prefix}/{name}")
}

/// Make the effect database from nothing. It is dropped first, so a run that
/// failed earlier and left one behind does not change this run's answer.
async fn effect_db(admin: &PgPool, name: &str) -> PgPool {
    drop_effect_db(admin, name).await;
    // A database name cannot be a bind parameter. The name is a constant in
    // this file, which is what `AssertSqlSafe` asks the writer to confirm.
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(admin)
        .await
        .unwrap();
    let pool = PgPool::connect(&db_url(name)).await.unwrap();
    effect_svc::MIGRATOR.run(&pool).await.unwrap();
    pool
}

async fn serve(pool: PgPool) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, effect_svc::app(pool)).await.unwrap();
    });
    format!("http://{addr}")
}

async fn effect_count(base: &str, task_id: TaskId) -> i64 {
    reqwest::get(format!("{base}/effects/count?task_id={task_id}"))
        .await
        .unwrap()
        .json::<Count>()
        .await
        .unwrap()
        .count
}

/// A worker in another process, armed to abort after its first effect.
///
/// The lease is 1 second, so the task comes back quickly after the child dies.
fn spawn_doomed_worker(queue_url: &str, effect_url: &str) -> Child {
    Command::new(env!("CARGO_BIN_EXE_rivet"))
        .args(["worker", "--queue", QUEUE, "--lease-ttl-secs", "1"])
        .args(["--concurrency", "1", "--pool-size", "1"])
        .env("DATABASE_URL", queue_url)
        .env("RIVET_EFFECT_URL", effect_url)
        .env("RIVET_FAILPOINT", "after_effect_before_ack:1.0")
        .spawn()
        .expect("the rivet binary is built by `cargo test`")
}

/// Wait for the child to die on its own.
///
/// `try_wait` does not reap while it answers `None`, so the handle stays a
/// valid target for the whole loop. The kill is the timeout path only, and it
/// fails the test: a child that is still alive means the failpoint never fired
/// and the check proved nothing.
async fn wait_for_death(mut child: Child, limit: Duration) -> ExitStatus {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if tokio::time::Instant::now() > deadline {
            child.kill().unwrap();
            let status = child.wait().unwrap();
            panic!("the worker did not abort in {limit:?}, it was killed ({status})");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for<F, Fut>(limit: Duration, what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if f().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "waited {limit:?} for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// **W2.** Kill between the effect and the ack. One effect, still, afterwards.
#[sqlx::test]
async fn killing_between_effect_and_ack_creates_one_effect(queue: PgPool) {
    let effects = effect_db(&queue, EFFECT_DB).await;
    let effect_url = serve(effects.clone()).await;

    let queue_url: String = {
        let name: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&queue)
            .await
            .unwrap();
        db_url(&name)
    };

    let store = Arc::new(PostgresStore::new(queue.clone()));
    let id = store
        .enqueue(
            NewTask::new("effect", json!({ "amount": 100 }), "job-1")
                .queue(QUEUE)
                .max_attempts(5),
        )
        .await
        .unwrap()
        .id();

    // 1. The doomed delivery.
    let child = spawn_doomed_worker(&queue_url, &effect_url);
    let status = wait_for_death(child, Duration::from_secs(30)).await;
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(SIGABRT),
        "the worker must abort at the failpoint, not exit ({status})"
    );

    // 2. The effect happened. The queue does not know.
    assert_eq!(
        effect_count(&effect_url, id).await,
        1,
        "the effect ran once"
    );
    let task = store.get(id).await.unwrap().unwrap();
    assert_eq!(task.state, TaskState::Pending, "the ack never happened");
    assert_eq!(task.attempts, 1);

    // 3. The second delivery. The handler runs again, in full.
    let worker = Worker::new(store.clone(), config(QUEUE)).register(
        "effect",
        rivet::effect::handler(EffectClient::new(&effect_url)),
    );
    let metrics = worker.metrics();
    let running = tokio::spawn(async move { worker.run().await });

    wait_for(Duration::from_secs(30), "the retry to be acked", || async {
        rivet::Metrics::get(&metrics.acked) >= 1
    })
    .await;
    running.abort();

    // 4. Two deliveries, one effect.
    assert_eq!(effect_count(&effect_url, id).await, 1, "duplicate effect");
    let task = store.get(id).await.unwrap().unwrap();
    assert_eq!(task.state, TaskState::Done);
    assert_eq!(task.attempts, 2, "the second delivery burned an attempt");

    effects.close().await;
    drop_effect_db(&queue, EFFECT_DB).await;
}

/// **F15.** The same task key in two queues is two pieces of work.
///
/// The effect store dedups across every queue, so a worker that sent the bare
/// task key would make the second queue's task a replay of the first. The
/// second effect would never happen and nothing would report an error.
#[sqlx::test]
async fn worker_scopes_the_key_to_the_queue(queue: PgPool) {
    let effects = effect_db(&queue, EFFECT_DB_F15).await;
    let effect_url = serve(effects.clone()).await;
    let store = Arc::new(PostgresStore::new(queue.clone()));

    let queues = ["invoices", "emails"];
    for q in queues {
        let task = NewTask::new("effect", json!({ "amount": 100 }), "job-1").queue(q);
        let id = store.enqueue(task).await.unwrap().id();

        let worker = Worker::new(store.clone(), config(q)).register(
            "effect",
            rivet::effect::handler(EffectClient::new(&effect_url)),
        );
        let metrics = worker.metrics();
        let running = tokio::spawn(async move { worker.run().await });
        wait_for(Duration::from_secs(30), "the task to be acked", || async {
            rivet::Metrics::get(&metrics.acked) >= 1
        })
        .await;
        running.abort();

        assert_eq!(
            effect_count(&effect_url, id).await,
            1,
            "queue {q:?} did not get its own effect"
        );
    }

    effects.close().await;
    drop_effect_db(&queue, EFFECT_DB_F15).await;
}

async fn drop_effect_db(admin: &PgPool, name: &str) {
    sqlx::query(AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(admin)
    .await
    .unwrap();
}

fn config(queue: &str) -> Config {
    Config {
        queue: queue.into(),
        owner: "second".into(),
        lease_ttl: Duration::from_secs(5),
        concurrency: 1,
        poll_interval: Duration::from_millis(50),
        max_poll_interval: Duration::from_millis(200),
        retry_backoff: Duration::from_millis(100),
        retry_backoff_cap: Duration::from_millis(400),
    }
}
