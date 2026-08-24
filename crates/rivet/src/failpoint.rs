//! Crash points, on purpose, at named places (PLAN.md 4.2).
//!
//! `RIVET_FAILPOINT=after_effect_before_ack:0.3,after_claim:0.05` means "abort
//! at that point, with that probability". Nothing is armed when the variable is
//! absent, which is every run except a chaos run.
//!
//! # Why abort and not exit
//!
//! [`std::process::abort`] raises `SIGABRT`. It does not unwind, it runs no
//! destructor, and it closes no connection in an orderly way. That is what a
//! machine losing power looks like from the outside, and it is the only honest
//! way to test the window between the effect and the ack (PLAN.md W2).
//!
//! # Why a seed
//!
//! A failure that only appears in 1 run of 50 is not a bug report. The sequence
//! comes from `RIVET_FAILPOINT_SEED`, so the same seed and the same workload
//! give the same kills. The default seed is the process id, which is what you
//! want when many workers run at once and you do not want them to die in step.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Points the worker knows. A name that is not in this list is a typo, and the
/// parser says so rather than arming nothing and looking like a passed test.
const POINTS: [&str; 5] = [
    "after_claim",
    "mid_effect",
    "after_effect_before_ack",
    "during_heartbeat",
    "stall_before_ack",
];

/// How long an armed `mid_effect` waits before it aborts. Small, because the
/// request it interrupts is a local one.
const MID_EFFECT_MAX: Duration = Duration::from_millis(3);

/// How long `stall_before_ack` sleeps, if `RIVET_FAILPOINT_STALL_MS` is unset.
/// This has to be longer than the lease or the stall proves nothing, and 2 s is
/// only right for a chaos run with a short lease. The harness always sets it.
const DEFAULT_STALL: Duration = Duration::from_millis(2000);

static ARMED: OnceLock<Vec<(String, f64)>> = OnceLock::new();
static RNG: AtomicU64 = AtomicU64::new(0);

fn armed() -> &'static Vec<(String, f64)> {
    ARMED.get_or_init(|| {
        let seed = std::env::var("RIVET_FAILPOINT_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| u64::from(std::process::id()));
        // 0 is a valid seed for SplitMix64, but it makes two workers with no
        // seed and the same pid impossible to tell apart. Move it off 0.
        RNG.store(seed ^ 0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);

        let spec = std::env::var("RIVET_FAILPOINT").unwrap_or_default();
        let mut points = Vec::new();
        for item in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (name, prob) = item
                .split_once(':')
                .unwrap_or_else(|| panic!("RIVET_FAILPOINT item {item:?} is not name:probability"));
            let prob: f64 = prob
                .parse()
                .unwrap_or_else(|_| panic!("RIVET_FAILPOINT item {item:?} has a bad probability"));
            assert!(
                POINTS.contains(&name),
                "RIVET_FAILPOINT name {name:?} is not one of {POINTS:?}"
            );
            eprintln!("rivet: failpoint {name} armed at p={prob}, seed {seed}");
            points.push((name.to_owned(), prob));
        }
        points
    })
}

/// SplitMix64. Ten lines and a known-good sequence, which is all a failpoint
/// needs. `ponytail:` swap in `rand` if anything here ever needs a real
/// distribution.
fn next_f64() -> f64 {
    let mut z = RNG
        .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
        .wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    // 53 bits is the whole mantissa of an f64, so this covers [0, 1).
    (z >> 11) as f64 / (1u64 << 53) as f64
}

fn hits(point: &str) -> bool {
    armed()
        .iter()
        .any(|(name, prob)| name == point && next_f64() < *prob)
}

fn crash(point: &str) -> ! {
    eprintln!("rivet: failpoint {point} fired, aborting");
    std::process::abort()
}

/// Abort here, if this point is armed and the coin says so.
pub fn fire(point: &str) {
    if hits(point) {
        crash(point);
    }
}

/// Freeze here for longer than the lease, if this point is armed.
///
/// This is the zombie window (PLAN.md F2), and it is the only way to reach it
/// on purpose. A `SIGSTOP` on the whole process cannot do it: the lease guard
/// is frozen too, and when the process resumes the guard sees its local
/// deadline has passed, cancels the handler, and never acks (F13). To make a
/// worker send a stale ack, the pause has to happen after the guard is gone,
/// which means inside the ack window itself.
///
/// While this worker sleeps, its lease runs out, another worker claims the task
/// and finishes it (the effect replays, so there is still only one effect), and
/// the epoch moves. The ack that lands after the sleep must then be refused.
pub async fn stall(point: &str) {
    if !hits(point) {
        return;
    }
    let wait = std::env::var("RIVET_FAILPOINT_STALL_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(DEFAULT_STALL, Duration::from_millis);
    eprintln!("rivet: failpoint {point} fired, sleeping {wait:?}");
    tokio::time::sleep(wait).await;
}

/// Abort **while `f` is still running**, if this point is armed.
///
/// This is the mid-effect window (PLAN.md W1): the request is on the wire and
/// nobody can say if it landed. The recovery path has to hold either way, and
/// it does, because the effect and its dedup row commit together.
///
/// `ponytail:` a local effect-svc can answer before the timer fires, and then
/// this is the same window as `after_effect_before_ack`. Give the service an
/// artificial delay if a run needs to be sure it stopped mid-request.
pub async fn during<F: Future>(point: &str, f: F) -> F::Output {
    if !hits(point) {
        return f.await;
    }
    let wait = MID_EFFECT_MAX.mul_f64(next_f64());
    tokio::select! {
        out = f => out,
        _ = tokio::time::sleep(wait) => crash(point),
    }
}
