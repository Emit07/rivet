//! The invariant verifier (PLAN.md 6.3), which is what makes a chaos run mean
//! something.
//!
//! Every number here is counted from a table. None of it is counted from a log,
//! because a log cannot tell "the effect ran twice" from "the effect was logged
//! twice" (PLAN.md F12). The one exception is the fenced ack count, which no
//! table records: it is the *absence* of a write, and the worker that observed
//! it is usually killed a moment later. The harness counts those lines on the
//! stderr of its own children.

use rivet::{DEAD_HANDLER_ERROR, TaskId};
use sqlx::PgPool;

/// What the harness did, as opposed to what the databases say.
#[derive(Debug, Default, Clone, Copy)]
pub struct Counts {
    pub enqueued: i64,
    pub kills: u64,
    pub aborts: u64,
    pub zombies: u64,
    pub fenced_acks: u64,
}

impl Counts {
    pub fn chaos_events(&self) -> u64 {
        self.kills + self.aborts + self.zombies
    }
}

#[derive(Debug, Default)]
pub struct Report {
    pub counts: Counts,
    pub effects: i64,
    pub done: i64,
    /// S1: a task with more than one effect row. Must always be empty.
    pub duplicate_effects: Vec<TaskId>,
    /// S2: a task the queue calls done with no effect row. Must be empty.
    ///
    /// This is sound because the effect commits strictly before the ack, so by
    /// the time a task is done its effect is already visible.
    pub done_without_effect: Vec<TaskId>,
    /// L1: still pending after the queue was left to settle. Must be 0.
    pub still_pending: i64,
    /// Dead because no worker ever answered, which is what chaos produces.
    pub dead_worker_lost: i64,
    /// Dead because the handler failed every time. The poison tasks.
    pub dead_poison: i64,
}

impl Report {
    /// S3 is not a field. It says a dead task has at most one effect, and S1
    /// already says that about every task, dead ones included. Asserting the
    /// stronger "a dead task has no effect" would be wrong: a task can make its
    /// effect, lose the worker before the ack, and then run out of attempts.
    pub fn ok(&self) -> bool {
        self.failures().is_empty()
    }

    pub fn failures(&self) -> Vec<String> {
        let mut out = Vec::new();
        if !self.duplicate_effects.is_empty() {
            out.push(format!(
                "S1: {} task(s) with more than one effect: {:?}",
                self.duplicate_effects.len(),
                head(&self.duplicate_effects),
            ));
        }
        if !self.done_without_effect.is_empty() {
            out.push(format!(
                "S2: {} task(s) done with no effect: {:?}",
                self.done_without_effect.len(),
                head(&self.done_without_effect),
            ));
        }
        if self.still_pending != 0 {
            out.push(format!(
                "L1: {} task(s) still pending after the drain",
                self.still_pending
            ));
        }
        // The rule from CLAUDE.md. Zero fenced acks means the zombie window was
        // never reached, so nothing here proves F2 and a green run would be
        // saying only that no worker got far enough to be wrong.
        if self.counts.fenced_acks == 0 {
            out.push(
                "F2: no ack was ever fenced, so the zombie window was never reached and \
                 this run proves nothing"
                    .into(),
            );
        }
        out
    }

    pub fn print(&self) {
        let c = self.counts;
        println!();
        println!("tasks enqueued     {:>7}", c.enqueued);
        println!(
            "chaos events       {:>7}   (kill {} / failpoint {} / zombie {})",
            c.chaos_events(),
            c.kills,
            c.aborts,
            c.zombies
        );
        println!("effects written    {:>7}", self.effects);
        println!("tasks done         {:>7}", self.done);
        println!(
            "duplicate effects  {:>7}   <- S1",
            self.duplicate_effects.len()
        );
        println!(
            "done without effect{:>7}   <- S2",
            self.done_without_effect.len()
        );
        println!("tasks still pending{:>7}   <- L1", self.still_pending);
        println!(
            "dead-lettered      {:>7}   ({} worker lost, {} poison)",
            self.dead_worker_lost + self.dead_poison,
            self.dead_worker_lost,
            self.dead_poison
        );
        println!(
            "fenced acks        {:>7}   <- proof F2 fired and was handled",
            c.fenced_acks
        );
        println!();
        match self.failures().as_slice() {
            [] => println!("PASS: every invariant held"),
            failures => {
                for f in failures {
                    println!("FAIL {f}");
                }
            }
        }
    }
}

/// Read both databases and check S1, S2, S3, and L1.
///
/// The workers are stopped before this runs. Reading tables that are still
/// being written would make a green result unrepeatable, and a red one hard to
/// believe.
pub async fn collect(
    queue_db: &PgPool,
    effect_db: &PgPool,
    queue: &str,
    counts: Counts,
) -> Result<Report, sqlx::Error> {
    let duplicate_effects: Vec<TaskId> = sqlx::query_scalar(
        "SELECT task_id FROM effects GROUP BY task_id HAVING count(*) > 1 ORDER BY task_id",
    )
    .fetch_all(effect_db)
    .await?;

    let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
        .fetch_one(effect_db)
        .await?;

    let with_effect: Vec<TaskId> = sqlx::query_scalar("SELECT DISTINCT task_id FROM effects")
        .fetch_all(effect_db)
        .await?;

    // Only the `effect` kind. The poison tasks have no side effect, so S2 does
    // not apply to them.
    let done: Vec<TaskId> = sqlx::query_scalar(
        "SELECT id FROM tasks WHERE queue = $1 AND kind = 'effect' AND state = 'done' ORDER BY id",
    )
    .bind(queue)
    .fetch_all(queue_db)
    .await?;

    // Two databases, so the join happens here. The lists are the size of the
    // run, and a run is thousands of tasks, not millions.
    let with_effect: std::collections::HashSet<TaskId> = with_effect.into_iter().collect();
    let done_without_effect = done
        .iter()
        .copied()
        .filter(|id| !with_effect.contains(id))
        .collect();

    let still_pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tasks WHERE queue = $1 AND state = 'pending'")
            .bind(queue)
            .fetch_one(queue_db)
            .await?;

    // The reason each dead task is dead, from Phase 5.2. Chaos exhausts a task
    // by killing the workers that hold it, and that is expected. A handler that
    // failed every time is a poison task. Counting them apart is what keeps the
    // verifier from reading correct behaviour as a defect.
    let reasons: Vec<Option<String>> =
        sqlx::query_scalar("SELECT last_error FROM tasks WHERE queue = $1 AND state = 'dead'")
            .bind(queue)
            .fetch_all(queue_db)
            .await?;
    let dead_poison = reasons
        .iter()
        .filter(|r| {
            r.as_deref()
                .is_some_and(|s| s.ends_with(DEAD_HANDLER_ERROR))
        })
        .count() as i64;

    Ok(Report {
        counts,
        effects,
        done: done.len() as i64,
        duplicate_effects,
        done_without_effect,
        still_pending,
        dead_worker_lost: reasons.len() as i64 - dead_poison,
        dead_poison,
    })
}

/// The first few ids of a violation. A run with 50000 tasks can break in bulk,
/// and a screen of ids helps nobody.
fn head(ids: &[TaskId]) -> Vec<TaskId> {
    ids.iter().take(10).copied().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clean() -> Report {
        Report {
            counts: Counts {
                enqueued: 100,
                fenced_acks: 3,
                ..Counts::default()
            },
            ..Report::default()
        }
    }

    #[test]
    fn a_clean_run_passes() {
        assert!(clean().ok(), "{:?}", clean().failures());
    }

    /// The rule in CLAUDE.md: a run that never reached the zombie window is not
    /// a pass, however clean the rest of it looks.
    #[test]
    fn no_fenced_ack_fails_the_run() {
        let r = Report {
            counts: Counts {
                fenced_acks: 0,
                ..clean().counts
            },
            ..clean()
        };
        assert!(!r.ok());
        assert!(r.failures()[0].starts_with("F2"));
    }

    #[test]
    fn each_violation_fails_the_run() {
        let s1 = Report {
            duplicate_effects: vec![7],
            ..clean()
        };
        let s2 = Report {
            done_without_effect: vec![9],
            ..clean()
        };
        let l1 = Report {
            still_pending: 1,
            ..clean()
        };
        for (name, r) in [("S1", s1), ("S2", s2), ("L1", l1)] {
            assert!(!r.ok(), "{name} did not fail the run");
            assert!(r.failures()[0].starts_with(name));
        }
    }

    /// S3. A task can legitimately die after its effect landed: the effect
    /// commits, the worker is killed, and the attempts then run out. A verifier
    /// that called this a violation would fail on correct behaviour.
    #[test]
    fn a_dead_task_with_an_effect_is_not_a_violation() {
        let r = Report {
            dead_worker_lost: 4,
            effects: 100,
            ..clean()
        };
        assert!(r.ok());
    }
}
