//! Phase 4.3: what the effect store promises to a caller that retries.
//!
//! Every check runs against a fresh database. `#[sqlx::test]` makes one per
//! test and applies `migrations/`, so no test can see another test's rows.

use effect_svc::{Count, EffectResponse, IDEM_HEADER, REPLAY_HEADER, VerifyReport};
use serde_json::{Value, json};
use sqlx::PgPool;

/// Start the service on a port the operating system picks. The test process
/// holds the task, so the service stops when the test ends.
async fn serve(pool: PgPool) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, effect_svc::app(pool)).await.unwrap();
    });
    format!("http://{addr}")
}

async fn post(base: &str, key: &str, task_id: i64) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{base}/effect"))
        .header(IDEM_HEADER, key)
        .json(&json!({ "task_id": task_id, "payload": { "amount": 100 } }))
        .send()
        .await
        .unwrap()
}

fn is_replay(r: &reqwest::Response) -> bool {
    r.headers().get(REPLAY_HEADER).is_some()
}

async fn count(base: &str, task_id: i64) -> i64 {
    reqwest::get(format!("{base}/effects/count?task_id={task_id}"))
        .await
        .unwrap()
        .json::<Count>()
        .await
        .unwrap()
        .count
}

async fn verify(base: &str) -> VerifyReport {
    reqwest::get(format!("{base}/verify"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

/// F3: the check is on this side of the request, and it runs before the work.
#[sqlx::test]
async fn same_key_twice_creates_one_effect(pool: PgPool) {
    let base = serve(pool).await;

    let first = post(&base, "q:job-1", 1).await;
    assert_eq!(first.status(), 201);
    assert!(!is_replay(&first));

    let second = post(&base, "q:job-1", 1).await;
    assert_eq!(second.status(), 200);
    assert!(is_replay(&second));

    assert_eq!(count(&base, 1).await, 1, "the second call did work");
}

/// F11, and the 200-not-409 contract. A replay is the system working. A client
/// that read it as an error would fail a task that is in fact complete.
#[sqlx::test]
async fn replay_returns_original_response_200(pool: PgPool) {
    let base = serve(pool).await;

    let first: EffectResponse = post(&base, "q:job-1", 7).await.json().await.unwrap();

    let second = post(&base, "q:job-1", 7).await;
    assert_eq!(second.status(), 200);
    assert_eq!(second.headers()[REPLAY_HEADER], "true");
    let replayed: EffectResponse = second.json().await.unwrap();

    assert_eq!(replayed.effect_id, first.effect_id);
    assert_eq!(replayed.task_id, first.task_id);
}

/// The unique index does the work, not a read followed by a write. Eight
/// requests start together, so a "look first, then insert" service would let
/// more than one of them through.
#[sqlx::test]
async fn concurrent_same_key_creates_one_effect(pool: PgPool) {
    let base = serve(pool).await;

    let calls = (0..8).map(|_| {
        let base = base.clone();
        async move { post(&base, "q:job-1", 3).await }
    });
    let mut created = 0;
    let mut replays = 0;
    for r in futures_join(calls).await {
        match r.status().as_u16() {
            201 => created += 1,
            200 => replays += 1,
            other => panic!("unexpected status {other}"),
        }
    }

    assert_eq!(created, 1);
    assert_eq!(replays, 7);
    // The losers rolled back, so their effect rows are gone with them.
    assert_eq!(count(&base, 3).await, 1);
}

/// F15: one key, two queues, two different pieces of work.
#[sqlx::test]
async fn keys_in_different_queues_do_not_collide(pool: PgPool) {
    let base = serve(pool).await;

    assert_eq!(post(&base, "invoices:job-1", 1).await.status(), 201);
    assert_eq!(post(&base, "emails:job-1", 2).await.status(), 201);

    let report = verify(&base).await;
    assert_eq!(report.effects, 2);
    assert_eq!(report.dedup, 2);
    assert!(report.duplicate_task_ids.is_empty());
}

/// A missing key is a caller bug and must not become an effect.
#[sqlx::test]
async fn a_request_without_a_key_is_refused(pool: PgPool) {
    let base = serve(pool).await;

    let r = reqwest::Client::new()
        .post(format!("{base}/effect"))
        .json(&json!({ "task_id": 1, "payload": Value::Null }))
        .send()
        .await
        .unwrap();

    assert_eq!(r.status(), 400);
    assert_eq!(count(&base, 1).await, 0);
}

/// Run futures together and collect the answers. `ponytail:` this is
/// `join_all` from the futures crate, and it is four lines, so the crate can
/// stay out of the dependency list.
async fn futures_join<F>(fs: impl IntoIterator<Item = F>) -> Vec<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let mut set = tokio::task::JoinSet::new();
    for f in fs {
        set.spawn(f);
    }
    set.join_all().await
}
