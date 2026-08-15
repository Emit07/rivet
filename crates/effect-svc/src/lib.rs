//! The side effect, and the dedup row that guards it.
//!
//! # Why this is a separate service with a separate database
//!
//! A worker can crash after the effect and before the ack. Nothing removes that
//! window. So one store has to be the truth about whether the effect happened,
//! and it must be the store that holds the effect itself. `POST /effect` writes
//! the effect row and the dedup row in **one transaction**. If those were two
//! writes, the duplicate bug would only move one layer down (PLAN.md F4).
//!
//! # A replay is a success, not a conflict
//!
//! A repeated key returns `200` with the header `idempotent-replay: true` and
//! the **same body the first delivery got**. It does not return `409`. A replay
//! is the system working as designed, and a client that treats it as an error
//! would turn correct behaviour into a failed task (PLAN.md F3, F11).
//!
//! # The key is `{queue}:{idem_key}`
//!
//! Task keys are unique per queue. This service dedups globally. The caller
//! puts the queue name in the key, or two queues collapse into one effect
//! (PLAN.md F15).

use axum::Router;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use sqlx::migrate::Migrator;

/// The caller sends the effect key here.
pub const IDEM_HEADER: &str = "idempotency-key";
/// The service reports a replay here. `true` means "this work was already done".
pub const REPLAY_HEADER: &str = "idempotent-replay";

/// The schema. Public so a test can bring up the tables without the binary.
pub static MIGRATOR: Migrator = sqlx::migrate!();

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectRequest {
    pub task_id: i64,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectResponse {
    pub effect_id: i64,
    pub task_id: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Count {
    pub count: i64,
}

/// What the Section 6 verifier reads. It counts rows in this database and never
/// reads a log, because a log cannot tell "ran twice" from "logged twice"
/// (PLAN.md F12).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyReport {
    pub effects: i64,
    pub dedup: i64,
    /// S1: this must always be empty.
    pub duplicate_task_ids: Vec<i64>,
}

pub fn app(pool: PgPool) -> Router {
    Router::new()
        .route("/effect", post(post_effect))
        .route("/effects/count", get(get_count))
        .route("/verify", get(get_verify))
        .with_state(pool)
}

async fn post_effect(
    State(pool): State<PgPool>,
    headers: HeaderMap,
    axum::Json(req): axum::Json<EffectRequest>,
) -> Result<Response, ApiError> {
    let key = headers
        .get(IDEM_HEADER)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ApiError(StatusCode::BAD_REQUEST, format!("missing {IDEM_HEADER}")))?
        .to_owned();

    let mut tx = pool.begin().await?;

    let effect_id: i64 =
        sqlx::query_scalar("INSERT INTO effects (task_id, payload) VALUES ($1, $2) RETURNING id")
            .bind(req.task_id)
            .bind(&req.payload)
            .fetch_one(&mut *tx)
            .await?;

    let response = serde_json::to_value(EffectResponse {
        effect_id,
        task_id: req.task_id,
    })
    .expect("two integers always serialise");

    // Bound to a name first. A `match` on the call itself would hold the
    // borrow of `tx` for the whole match, and the replay arm needs `tx` back.
    let inserted =
        sqlx::query("INSERT INTO dedup (idem_key, effect_id, response) VALUES ($1,$2,$3)")
            .bind(&key)
            .bind(effect_id)
            .bind(&response)
            .execute(&mut *tx)
            .await;

    match inserted {
        // The effect row and the dedup row become visible at the same instant.
        Ok(_) => {
            tx.commit().await?;
            Ok((StatusCode::CREATED, axum::Json(response)).into_response())
        }

        // Somebody already did this work. The rollback removes this attempt's
        // effect row, so the count for the task stays at 1.
        //
        // There is no read-then-write race here. A concurrent insert of the
        // same key waits on the index until the first transaction commits, so
        // when this SELECT runs the stored response is committed and visible.
        Err(e) if is_unique_violation(&e) => {
            tx.rollback().await?;
            let stored: Value =
                sqlx::query_scalar("SELECT response FROM dedup WHERE idem_key = $1")
                    .bind(&key)
                    .fetch_one(&pool)
                    .await?;
            Ok((
                StatusCode::OK,
                [(REPLAY_HEADER, "true")],
                axum::Json(stored),
            )
                .into_response())
        }

        Err(e) => Err(e.into()),
    }
}

#[derive(Deserialize)]
struct CountQuery {
    task_id: i64,
}

async fn get_count(
    State(pool): State<PgPool>,
    Query(q): Query<CountQuery>,
) -> Result<axum::Json<Count>, ApiError> {
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM effects WHERE task_id = $1")
        .bind(q.task_id)
        .fetch_one(&pool)
        .await?;
    Ok(axum::Json(Count { count }))
}

async fn get_verify(State(pool): State<PgPool>) -> Result<axum::Json<VerifyReport>, ApiError> {
    let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
        .fetch_one(&pool)
        .await?;
    let dedup: i64 = sqlx::query_scalar("SELECT count(*) FROM dedup")
        .fetch_one(&pool)
        .await?;
    let duplicate_task_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT task_id FROM effects GROUP BY task_id HAVING count(*) > 1 ORDER BY task_id",
    )
    .fetch_all(&pool)
    .await?;
    Ok(axum::Json(VerifyReport {
        effects,
        dedup,
        duplicate_task_ids,
    }))
}

fn is_unique_violation(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(db) if db.is_unique_violation())
}

/// A status and a line of text. There is one client (the worker) and one
/// verifier, and both only need to know if the call worked.
pub struct ApiError(StatusCode, String);

impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        eprintln!("effect-svc: {} {}", self.0, self.1);
        (self.0, self.1).into_response()
    }
}
