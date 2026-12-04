//! State owners (docs/design/engine-framework.md §4.3, §4.4).
//!
//! An owner is one task that owns a piece of game state (a map, the realm)
//! and runs the jobs sent to it one at a time, so game logic never needs a
//! lock: every job gets `&mut` access to the state. Handles ([`Owner`]) are
//! cheap to clone and send jobs over a bounded queue; a full queue refuses
//! the job instead of letting the backlog grow ([`OwnerError::Full`]).
//!
//! A job can gate a key (usually a player) while something about it is in
//! flight, for example a commit waiting for storage: jobs sent for that key
//! wait, every other job keeps running, and releasing the key runs the
//! waiting jobs in the order they arrived ([`Ctx::gate`], [`Ctx::release`]).
//! A key can also name a shared resource rather than a player: a job that
//! finds the resource gated hands the rest of its work to [`Ctx::after`],
//! which runs it once the resource is released.
//!
//! An owner can also run a frame tick on the engine clock's pacing, keeps
//! counts of what it ran, and warns when one job held the state too long.
//! When the last handle is dropped the task ends and hands the state back.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use engine_clock::pacing::Pacing;
use engine_clock::SharedSimulationClock;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

type Job<S, K> = Box<dyn FnOnce(&mut S, &mut Ctx<S, K>) + Send>;

/// What a job can do besides changing the state.
pub struct Ctx<S, K> {
    gates: HashSet<K>,
    released: Vec<K>,
    after: Vec<(K, Job<S, K>)>,
    tick: u64,
}

impl<S, K: Hash + Eq + Clone> Ctx<S, K> {
    /// Hold jobs sent for `key` until [`Self::release`].
    pub fn gate(&mut self, key: K) {
        self.gates.insert(key);
    }

    /// Stop holding `key`; its waiting jobs run right after this job, in
    /// the order they arrived.
    pub fn release(&mut self, key: &K) {
        if self.gates.remove(key) {
            self.released.push(key.clone());
        }
    }

    pub fn is_gated(&self, key: &K) -> bool {
        self.gates.contains(key)
    }

    /// Run `job` once `key` is not gated: right after this job when it is
    /// free, otherwise when it is released, after the jobs already waiting
    /// for it. A job that needs a gated resource returns without changing
    /// anything and leaves the rest of its work to `job`.
    pub fn after(&mut self, key: K, job: impl FnOnce(&mut S, &mut Ctx<S, K>) + Send + 'static) {
        self.after.push((key, Box::new(job)));
    }

    /// How many frame ticks have run.
    pub fn tick(&self) -> u64 {
        self.tick
    }
}

/// Why a job was not run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerError {
    /// The queue is full: the owner is behind.
    Full,
    /// The owner has stopped.
    Stopped,
}

impl fmt::Display for OwnerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full => write!(f, "the owner's queue is full"),
            Self::Stopped => write!(f, "the owner has stopped"),
        }
    }
}

impl std::error::Error for OwnerError {}

/// Counts an owner keeps of what it ran.
#[derive(Debug, Default)]
pub struct Stats {
    jobs: AtomicU64,
    ticks: AtomicU64,
    slowest_job_micros: AtomicU64,
}

impl Stats {
    pub fn jobs(&self) -> u64 {
        self.jobs.load(Ordering::Relaxed)
    }

    pub fn ticks(&self) -> u64 {
        self.ticks.load(Ordering::Relaxed)
    }

    /// The longest any job or tick held the state.
    pub fn slowest_job(&self) -> Duration {
        Duration::from_micros(self.slowest_job_micros.load(Ordering::Relaxed))
    }
}

/// A frame tick: `run` once per frame of `pacing` on `clock`.
pub struct Tick<S, K> {
    pub clock: SharedSimulationClock,
    pub pacing: Pacing,
    pub run: Box<dyn FnMut(&mut S, &mut Ctx<S, K>) + Send>,
}

/// How an owner runs.
pub struct Options<S, K> {
    /// Jobs that may wait in the queue before sends are refused.
    pub capacity: usize,
    /// A job or tick holding the state longer than this is logged.
    pub slow_job: Duration,
    pub tick: Option<Tick<S, K>>,
    /// Names the owner in logs.
    pub name: String,
}

impl<S, K> Options<S, K> {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            capacity: 1024,
            slow_job: Duration::from_millis(50),
            tick: None,
            name: name.into(),
        }
    }
}

enum Message<S, K> {
    Job(Job<S, K>),
    For(K, Job<S, K>),
}

/// A handle to an owner.
pub struct Owner<S, K = ()> {
    queue: mpsc::Sender<Message<S, K>>,
    stats: Arc<Stats>,
}

impl<S, K> Clone for Owner<S, K> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            stats: Arc::clone(&self.stats),
        }
    }
}

impl<S, K> Owner<S, K>
where
    S: Send + 'static,
    K: Hash + Eq + Clone + Send + 'static,
{
    /// Start the owner task with `state`. The task ends when every handle
    /// is dropped and returns the state.
    pub fn spawn(state: S, options: Options<S, K>) -> (Self, JoinHandle<S>) {
        let (queue, inbox) = mpsc::channel(options.capacity.max(1));
        let stats = Arc::new(Stats::default());
        let task = tokio::spawn(run_owner(state, inbox, options, Arc::clone(&stats)));
        (Self { queue, stats }, task)
    }

    pub fn stats(&self) -> &Stats {
        &self.stats
    }

    /// Queue `job` without waiting for it.
    pub fn post(
        &self,
        job: impl FnOnce(&mut S, &mut Ctx<S, K>) + Send + 'static,
    ) -> Result<(), OwnerError> {
        self.send(Message::Job(Box::new(job)))
    }

    /// Queue `job` for `key`: it waits while `key` is gated.
    pub fn post_for(
        &self,
        key: K,
        job: impl FnOnce(&mut S, &mut Ctx<S, K>) + Send + 'static,
    ) -> Result<(), OwnerError> {
        self.send(Message::For(key, Box::new(job)))
    }

    /// Run `job` and wait for its result.
    pub async fn run<R: Send + 'static>(
        &self,
        job: impl FnOnce(&mut S, &mut Ctx<S, K>) -> R + Send + 'static,
    ) -> Result<R, OwnerError> {
        let (result, answer) = oneshot::channel();
        self.post(move |state, ctx| {
            let _ = result.send(job(state, ctx));
        })?;
        answer.await.map_err(|_| OwnerError::Stopped)
    }

    /// Run `job` for `key` (after `key` is released if it is gated) and
    /// wait for its result.
    pub async fn run_for<R: Send + 'static>(
        &self,
        key: K,
        job: impl FnOnce(&mut S, &mut Ctx<S, K>) -> R + Send + 'static,
    ) -> Result<R, OwnerError> {
        let (result, answer) = oneshot::channel();
        self.post_for(key, move |state, ctx| {
            let _ = result.send(job(state, ctx));
        })?;
        answer.await.map_err(|_| OwnerError::Stopped)
    }

    fn send(&self, message: Message<S, K>) -> Result<(), OwnerError> {
        self.queue.try_send(message).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => OwnerError::Full,
            mpsc::error::TrySendError::Closed(_) => OwnerError::Stopped,
        })
    }
}

/// Jobs waiting behind a gate, outside `Ctx` so it does not depend on the
/// state's type.
struct Waiting<S, K> {
    jobs: HashMap<K, VecDeque<Job<S, K>>>,
}

async fn run_owner<S, K>(
    mut state: S,
    mut inbox: mpsc::Receiver<Message<S, K>>,
    options: Options<S, K>,
    stats: Arc<Stats>,
) -> S
where
    S: Send + 'static,
    K: Hash + Eq + Clone + Send + 'static,
{
    let mut ctx = Ctx {
        gates: HashSet::new(),
        released: Vec::new(),
        after: Vec::new(),
        tick: 0,
    };
    let mut waiting = Waiting::<S, K> {
        jobs: HashMap::new(),
    };
    let Options {
        slow_job,
        mut tick,
        name,
        ..
    } = options;
    let mut deadline = tick.as_ref().map(|tick| tick.clock.now());
    loop {
        let message = match (&tick, deadline) {
            (Some(frame), Some(due)) => {
                tokio::select! {
                    biased;
                    message = inbox.recv() => message,
                    () = frame.clock.sleep_until(due) => {
                        let frame = tick.as_mut().expect("tick is set");
                        let started = Instant::now();
                        (frame.run)(&mut state, &mut ctx);
                        ctx.tick += 1;
                        stats.ticks.fetch_add(1, Ordering::Relaxed);
                        record(&stats, &name, "tick", started, slow_job);
                        let (next, dropped) = frame.pacing.next_deadline(due, frame.clock.now(), true);
                        if dropped > 0 {
                            tracing::warn!(owner = %name, dropped, "owner tick fell behind; dropped frames");
                        }
                        deadline = Some(next);
                        settle_after(&mut state, &mut ctx, &mut waiting, &stats, &name, slow_job);
                        run_released(&mut state, &mut ctx, &mut waiting, &stats, &name, slow_job);
                        continue;
                    }
                }
            }
            _ => inbox.recv().await,
        };
        let Some(message) = message else { break };
        match message {
            Message::Job(job) => run_job(&mut state, &mut ctx, job, &stats, &name, slow_job),
            Message::For(key, job) => {
                if ctx.gates.contains(&key) {
                    waiting.jobs.entry(key).or_default().push_back(job);
                } else {
                    run_job(&mut state, &mut ctx, job, &stats, &name, slow_job);
                }
            }
        }
        settle_after(&mut state, &mut ctx, &mut waiting, &stats, &name, slow_job);
        run_released(&mut state, &mut ctx, &mut waiting, &stats, &name, slow_job);
    }
    state
}

fn run_job<S, K>(
    state: &mut S,
    ctx: &mut Ctx<S, K>,
    job: Job<S, K>,
    stats: &Stats,
    name: &str,
    slow_job: Duration,
) {
    let started = Instant::now();
    job(state, ctx);
    stats.jobs.fetch_add(1, Ordering::Relaxed);
    record(stats, name, "job", started, slow_job);
}

/// Place the follow-ups the last job or tick left with [`Ctx::after`]:
/// behind their key when it is gated, otherwise run now, in order (a
/// follow-up may leave follow-ups of its own).
fn settle_after<S, K: Hash + Eq + Clone>(
    state: &mut S,
    ctx: &mut Ctx<S, K>,
    waiting: &mut Waiting<S, K>,
    stats: &Stats,
    name: &str,
    slow_job: Duration,
) {
    while !ctx.after.is_empty() {
        let parked = std::mem::take(&mut ctx.after);
        for (key, job) in parked {
            if ctx.gates.contains(&key) {
                waiting.jobs.entry(key).or_default().push_back(job);
            } else {
                run_job(state, ctx, job, stats, name, slow_job);
            }
        }
    }
}

/// Run the jobs that waited for keys released by the last job, in order;
/// a released job may gate its key again, which stops the rest.
fn run_released<S, K: Hash + Eq + Clone>(
    state: &mut S,
    ctx: &mut Ctx<S, K>,
    waiting: &mut Waiting<S, K>,
    stats: &Stats,
    name: &str,
    slow_job: Duration,
) {
    while let Some(key) = ctx.released.pop() {
        while !ctx.gates.contains(&key) {
            let Some(job) = waiting.jobs.get_mut(&key).and_then(VecDeque::pop_front) else {
                waiting.jobs.remove(&key);
                break;
            };
            run_job(state, ctx, job, stats, name, slow_job);
            settle_after(state, ctx, waiting, stats, name, slow_job);
        }
    }
}

fn record(stats: &Stats, name: &str, what: &str, started: Instant, slow_job: Duration) {
    let held = started.elapsed();
    stats
        .slowest_job_micros
        .fetch_max(held.as_micros() as u64, Ordering::Relaxed);
    if held > slow_job {
        tracing::warn!(owner = %name, what, held_ms = held.as_millis() as u64, "owner held its state too long");
    }
}

#[cfg(test)]
mod tests;
