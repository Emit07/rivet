//! The worker processes, and the only safe way to signal them (PLAN.md 6.1).
//!
//! # Why a pidfd and not a pid
//!
//! A raw pid is not a stable handle to a process. In failpoint mode a worker
//! aborts itself, and it can be reaped between the moment the harness picks a
//! target and the moment the harness signals it. Linux then reuses that pid, so
//! `kill(pid, SIGKILL)` can land on a process this harness never started. The
//! rule "only signal what I spawned" is not enforced by remembering a number.
//!
//! A pidfd refers to one specific process for as long as the fd is open. Once
//! that process is gone, a signal through the fd fails with `ESRCH` instead of
//! reaching a stranger.
//!
//! The ordering is what makes this airtight: **open the pidfd right after the
//! spawn, before anything can call `wait` or `try_wait`.** A process that has
//! exited but has not been reaped is still a valid pidfd target, so there is no
//! window in which the handle cannot be taken.
//!
//! Every signal in this file goes through [`Worker::signal`]. There is no
//! `kill` by name, no `pkill`, and no use of `std::process::Child::kill`, which
//! takes the pid path.

use rivet::worker::FENCED_ACK_MARKER;
use std::io::{self, BufRead, BufReader};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, ChildStderr, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub const SIGABRT: i32 = 6;
pub const SIGKILL: i32 = 9;
pub const SIGCONT: i32 = 18;
pub const SIGSTOP: i32 = 19;

/// How a worker is started. Every field is the same for every worker except the
/// owner name, the failpoint seed, and whether the abort points are armed.
pub struct Spec {
    /// The `rivet` binary. Beside this one by default, which is right both in
    /// `target/debug` and in the container.
    pub bin: PathBuf,
    pub database_url: String,
    pub effect_url: String,
    pub queue: String,
    pub lease_ttl: Duration,
    pub concurrency: usize,
    pub pool_size: u32,
    pub retry_backoff_secs: u64,
    pub retry_backoff_cap_secs: u64,
    /// The points that make a worker abort. Armed on some workers, or none.
    pub abort_points: String,
    /// The point that makes a worker pause inside the ack window. Armed on
    /// every worker, because it is what proves F2 (see `failpoint::stall`).
    pub stall_points: String,
    pub stall_ms: u64,
    /// One seed for the whole run. Each worker gets `seed ^ slot`, so two
    /// workers do not die in step and the run still repeats.
    pub seed: u64,
}

/// One worker process.
pub struct Worker {
    /// Its number in the run. It never repeats, so a restarted worker is easy
    /// to tell from the one it replaced.
    pub slot: usize,
    /// Whether the abort points are armed on this one.
    pub armed: bool,
    /// When a stopped worker is due to be continued.
    pub resume_at: Option<Instant>,
    child: Child,
    pidfd: OwnedFd,
}

impl Worker {
    /// Send a signal to this exact process, and to nothing else.
    ///
    /// `Ok(false)` means the process is already gone. That is not an error: in
    /// failpoint mode a worker aborts itself at any time.
    pub fn signal(&self, sig: i32) -> io::Result<bool> {
        // SAFETY: a valid fd, a valid signal number, and a null siginfo, which
        // pidfd_send_signal(2) documents as "as if by kill(2)".
        let rc = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.pidfd.as_raw_fd(),
                sig,
                std::ptr::null_mut::<libc::siginfo_t>(),
                0,
            )
        };
        if rc == 0 {
            return Ok(true);
        }
        let e = io::Error::last_os_error();
        match e.raw_os_error() {
            Some(libc::ESRCH) => Ok(false),
            _ => Err(e),
        }
    }
}

/// What one pass of [`Supervisor::reap`] found.
#[derive(Debug, Default, Clone, Copy)]
pub struct Reaped {
    /// Workers that aborted themselves at a failpoint.
    pub aborts: u64,
    /// Workers that died some other way. A worker is not supposed to stop on
    /// its own, so this is printed rather than counted as chaos.
    pub other: u64,
}

pub struct Supervisor {
    spec: Spec,
    workers: Vec<Worker>,
    next_slot: usize,
    /// Acks the store refused, counted from the stderr of every worker this
    /// harness ever started, including the ones that are gone.
    fenced_acks: Arc<AtomicU64>,
}

impl Supervisor {
    pub fn new(spec: Spec) -> Self {
        Self {
            spec,
            workers: Vec::new(),
            next_slot: 0,
            fenced_acks: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn len(&self) -> usize {
        self.workers.len()
    }

    pub fn fenced_acks(&self) -> u64 {
        self.fenced_acks.load(Ordering::Relaxed)
    }

    /// Start one worker. `armed` decides whether the abort points are set.
    pub fn spawn(&mut self, armed: bool) -> io::Result<()> {
        let slot = self.next_slot;
        self.next_slot += 1;
        let s = &self.spec;

        let mut points = s.stall_points.clone();
        if armed && !s.abort_points.is_empty() {
            if !points.is_empty() {
                points.push(',');
            }
            points.push_str(&s.abort_points);
        }

        let mut child = Command::new(&s.bin)
            .arg("worker")
            .args(["--queue", &s.queue])
            .args(["--lease-ttl-secs", &s.lease_ttl.as_secs().to_string()])
            .args(["--concurrency", &s.concurrency.to_string()])
            .args(["--pool-size", &s.pool_size.to_string()])
            .args(["--retry-backoff-secs", &s.retry_backoff_secs.to_string()])
            .args([
                "--retry-backoff-cap-secs",
                &s.retry_backoff_cap_secs.to_string(),
            ])
            .env("DATABASE_URL", &s.database_url)
            .env("RIVET_EFFECT_URL", &s.effect_url)
            .env("RIVET_OWNER", format!("chaos-{slot}"))
            .env("RIVET_FAILPOINT", &points)
            .env("RIVET_FAILPOINT_SEED", (s.seed ^ slot as u64).to_string())
            .env("RIVET_FAILPOINT_STALL_MS", s.stall_ms.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;

        // Before any wait or try_wait. See the module docs: this ordering is
        // the whole safety argument.
        let pidfd = pidfd_open(child.id())?;

        // The pipe has to be drained by somebody. An unread pipe fills up, and
        // then the worker blocks in its next eprintln and stops working.
        let stderr = child.stderr.take().expect("stderr was piped");
        let counter = self.fenced_acks.clone();
        thread::spawn(move || tail(slot, stderr, counter));

        self.workers.push(Worker {
            slot,
            armed,
            resume_at: None,
            child,
            pidfd,
        });
        Ok(())
    }

    /// Kill worker `i` and start a replacement with the same arming.
    pub fn kill_and_replace(&mut self, i: usize) -> io::Result<()> {
        let w = &self.workers[i];
        // SIGKILL and not SIGTERM: a stopped process never handles a SIGTERM,
        // it only queues it. SIGKILL applies to a stopped process at once.
        w.signal(SIGKILL)?;
        let armed = w.armed;
        // Reap it here. A killed child that is never waited on is a zombie, and
        // a long run would collect one per kill.
        self.workers.remove(i).child.wait()?;
        self.spawn(armed)
    }

    /// Freeze worker `i` until `for_`. This is the SIGSTOP zombie of PLAN.md
    /// 6.2: the process is not dead, only absent, which is the case a lease
    /// alone cannot tell from a crash.
    pub fn stop(&mut self, i: usize, for_: Duration) -> io::Result<bool> {
        let w = &mut self.workers[i];
        if w.resume_at.is_some() {
            return Ok(false);
        }
        if !w.signal(SIGSTOP)? {
            return Ok(false);
        }
        w.resume_at = Some(Instant::now() + for_);
        Ok(true)
    }

    /// Continue every worker whose stop has run its time.
    pub fn resume_due(&mut self) -> io::Result<()> {
        let now = Instant::now();
        for w in &mut self.workers {
            if w.resume_at.is_some_and(|t| t <= now) {
                w.resume_at = None;
                w.signal(SIGCONT)?;
            }
        }
        Ok(())
    }

    /// Continue every stopped worker, whatever its deadline. Used when the
    /// chaos stops: a frozen worker would never let the queue drain.
    pub fn resume_all(&mut self) -> io::Result<()> {
        for w in &mut self.workers {
            if w.resume_at.take().is_some() {
                w.signal(SIGCONT)?;
            }
        }
        Ok(())
    }

    /// Reap the workers that died on their own and replace them.
    pub fn reap(&mut self) -> io::Result<Reaped> {
        let mut out = Reaped::default();
        let mut restart = Vec::new();
        let mut i = 0;
        while i < self.workers.len() {
            match self.workers[i].child.try_wait()? {
                None => i += 1,
                Some(status) => {
                    let w = self.workers.remove(i);
                    if status.signal() == Some(SIGABRT) {
                        out.aborts += 1;
                    } else {
                        out.other += 1;
                        eprintln!("chaos: worker {} stopped by itself ({status})", w.slot);
                    }
                    restart.push(w.armed);
                }
            }
        }
        for armed in restart {
            self.spawn(armed)?;
        }
        Ok(out)
    }

    /// Replace every worker with an unarmed one. The drain runs after this, and
    /// a worker that still aborts itself would keep the queue from settling.
    pub fn disarm(&mut self) -> io::Result<()> {
        let n = self.workers.len();
        self.shutdown();
        for _ in 0..n {
            self.spawn(false)?;
        }
        Ok(())
    }

    /// Kill every worker and reap it. Safe to call more than once.
    pub fn shutdown(&mut self) {
        for w in &self.workers {
            let _ = w.signal(SIGKILL);
        }
        for w in &mut self.workers {
            let _ = w.child.wait();
        }
        self.workers.clear();
    }
}

impl Drop for Supervisor {
    /// The backstop. A harness that returns early, panics, or is interrupted
    /// must not leave workers behind: they would keep claiming tasks while the
    /// verifier reads the tables.
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Copy a worker's stderr to ours, and count the fenced acks on the way past.
///
/// The count cannot come from the worker's own counters. A worker that is
/// SIGKILLed reports nothing at exit, and this is the number the run is judged
/// on. Rust's stderr is unbuffered, so the line is already written by the time
/// the process can be killed.
fn tail(slot: usize, out: ChildStderr, fenced_acks: Arc<AtomicU64>) {
    for line in BufReader::new(out).lines().map_while(Result::ok) {
        if line.starts_with(FENCED_ACK_MARKER) {
            fenced_acks.fetch_add(1, Ordering::Relaxed);
        }
        eprintln!("[w{slot}] {line}");
    }
}

fn pidfd_open(pid: u32) -> io::Result<OwnedFd> {
    // SAFETY: pid comes from a Child this harness just spawned, and the call
    // returns either a new fd that we own or -1.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd is fresh from the kernel and nothing else holds it.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::process::Command;

    /// A process that does nothing until it is signalled.
    fn sleeper() -> (Child, OwnedFd) {
        let child = Command::new("sleep")
            .arg("60")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("sleep(1) is on the PATH");
        let fd = pidfd_open(child.id()).expect("the child is alive and unreaped");
        (child, fd)
    }

    fn worker_for(child: Child, pidfd: OwnedFd) -> Worker {
        Worker {
            slot: 0,
            armed: false,
            resume_at: None,
            child,
            pidfd,
        }
    }

    #[test]
    fn signals_go_to_the_process_and_stop_it() {
        let (child, fd) = sleeper();
        let mut w = worker_for(child, fd);
        assert!(w.signal(SIGSTOP).unwrap());
        assert!(w.signal(SIGCONT).unwrap());
        assert!(w.signal(SIGKILL).unwrap());
        let status = w.child.wait().unwrap();
        assert_eq!(status.signal(), Some(SIGKILL));
    }

    /// The point of the pidfd. After the process is gone the handle refers to
    /// nothing, so the signal fails rather than landing on whatever process
    /// picked up that pid next.
    #[test]
    fn a_signal_after_the_process_is_reaped_reaches_nothing() {
        let (child, fd) = sleeper();
        let mut w = worker_for(child, fd);
        w.signal(SIGKILL).unwrap();
        w.child.wait().unwrap();
        assert!(
            !w.signal(SIGKILL).unwrap(),
            "a reaped process must answer ESRCH, not accept a signal"
        );
    }

    /// The ordering rule from the module docs, both halves of it. A process
    /// that has exited but has not been reaped is still a valid target, so
    /// taking the handle straight after the spawn is never too late. Once it is
    /// reaped, the pid means nothing and the kernel says so.
    #[test]
    fn the_handle_survives_the_exit_and_dies_with_the_reap() {
        let mut child = Command::new("sh")
            .args(["-c", "exit 0"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        // EOF on its stdout means the process is at least on its way out, and
        // nothing here has reaped it.
        let mut out = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .unwrap();
        let pid = child.id();
        assert!(
            pidfd_open(pid).is_ok(),
            "an unreaped process must still be a valid target"
        );

        child.wait().unwrap();
        let err = pidfd_open(pid).expect_err("a reaped pid must not open");
        assert_eq!(err.raw_os_error(), Some(libc::ESRCH));
    }
}
