//! The handler that calls `effect-svc`, and the key it sends.
//!
//! This is the demo workload the chaos harness measures, and it is also the
//! shape a real handler should copy: do the work behind an idempotency key that
//! names **the work**, never the attempt.
//!
//! The key is `{queue}:{idem_key}`. A task key is unique inside its queue, and
//! the effect store dedups across every queue, so the queue name has to be part
//! of the key or two queues collapse into one effect (PLAN.md F15).

use crate::failpoint;
use crate::types::Task;
use crate::worker::{BoxFuture, HandlerResult};
use serde_json::json;
use std::sync::Arc;

/// The header `effect-svc` reads. Repeated here, and not shared through a
/// dependency, so the queue crate does not have to know the service crate.
const IDEM_HEADER: &str = "idempotency-key";

pub fn effect_key(queue: &str, idem_key: &str) -> String {
    format!("{queue}:{idem_key}")
}

pub struct EffectClient {
    http: reqwest::Client,
    endpoint: String,
}

impl EffectClient {
    /// `base_url` is the service root, for example `http://127.0.0.1:8081`.
    pub fn new(base_url: &str) -> Self {
        Self {
            http: reqwest::Client::new(),
            endpoint: format!("{}/effect", base_url.trim_end_matches('/')),
        }
    }

    /// Do the task's side effect once, whatever number of times it is called.
    ///
    /// The check is on the service side of the request, not on this side. A
    /// "have I done this?" call from here, followed by the effect, is two
    /// round trips with a race between them (PLAN.md F3).
    pub async fn run(&self, task: &Task) -> HandlerResult {
        let key = effect_key(&task.queue, &task.idem_key);
        let body = json!({ "task_id": task.id, "payload": task.payload });

        let send = self
            .http
            .post(&self.endpoint)
            .header(IDEM_HEADER, &key)
            .json(&body)
            .send();

        let response = failpoint::during("mid_effect", send).await?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(format!("effect-svc answered {status}: {body}").into());
        }
        Ok(())
    }
}

/// Build the `effect` handler. Give it to [`crate::Worker::register`].
pub fn handler(client: EffectClient) -> impl Fn(Task) -> BoxFuture + Send + Sync + 'static {
    let client = Arc::new(client);
    move |task| {
        let client = client.clone();
        Box::pin(async move { client.run(&task).await })
    }
}
