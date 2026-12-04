//! State owners (docs/design.md, "Owners, leases and key gates").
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
//!
//! Code that cannot hand its work over as a `'static` job (it borrows the
//! caller's own state) takes a [`Lease`] instead: exclusive access to the
//! state, queued fairly with the jobs, released when the lease drops.
//! [`Owner::lease_for`] waits while a key is gated, like [`Owner::run_for`].
//! A passive owner ([`Owner::passive`]) has no task: it only grants leases
//! until [`Owner::start`] gives it one (state that is shared before the
//! runtime that drives it exists).

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use engine_clock::pacing::Pacing;
use engine_clock::SharedSimulationClock;
use tokio::sync::{mpsc, oneshot, Mutex, MutexGuard, Notify};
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
    leases: AtomicU64,
    slowest_job_micros: AtomicU64,
    /// Since the last [`Stats::take_peaks`].
    peak_hold_micros: AtomicU64,
    peak_wait_micros: AtomicU64,
}

/// The longest hold of the state and the longest wait for it (by a lease
/// or the tick) over a period, from [`Stats::take_peaks`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Peaks {
    pub hold: Duration,
    pub wait: Duration,
}

impl Stats {
    pub fn jobs(&self) -> u64 {
        self.jobs.load(Ordering::Relaxed)
    }

    pub fn ticks(&self) -> u64 {
        self.ticks.load(Ordering::Relaxed)
    }

    pub fn leases(&self) -> u64 {
        self.leases.load(Ordering::Relaxed)
    }

    /// The longest any job or tick held the state.
    pub fn slowest_job(&self) -> Duration {
        Duration::from_micros(self.slowest_job_micros.load(Ordering::Relaxed))
    }

    /// The longest hold (job, tick or lease) and the longest wait for the
    /// state since the last call, which starts a new period.
    pub fn take_peaks(&self) -> Peaks {
        Peaks {
            hold: Duration::from_micros(self.peak_hold_micros.swap(0, Ordering::Relaxed)),
            wait: Duration::from_micros(self.peak_wait_micros.swap(0, Ordering::Relaxed)),
        }
    }

    fn waited(&self, asked: Instant) {
        self.peak_wait_micros
            .fetch_max(asked.elapsed().as_micros() as u64, Ordering::Relaxed);
    }
}

/// A frame tick: `run` once per frame of `pacing` on `clock`.
pub struct Tick<S, K> {
    pub clock: SharedSimulationClock,
    pub pacing: Pacing,
    /// Run every frame of a backlog instead of dropping the frames beyond
    /// the pacing's tolerance: for a controlled clock that jumps ahead,
    /// where each frame of the jump is expected to run.
    pub replay: bool,
    pub run: TickFn<S, K>,
}

/// What a [`Tick`] runs every frame.
pub type TickFn<S, K> = Box<dyn FnMut(&mut S, &mut Ctx<S, K>, Frame) + Send>;

/// The frame a tick runs for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame {
    /// When this frame was due on the tick's clock.
    pub due: Instant,
    /// When the next frame is due.
    pub next: Instant,
    /// Frames dropped after this one because the owner fell behind.
    pub dropped: u64,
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
    /// Game code run on the state after every job, tick and lease.
    pub after_each: Option<fn(&mut S)>,
}

impl<S, K> Options<S, K> {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            capacity: 1024,
            slow_job: Duration::from_millis(50),
            tick: None,
            name: name.into(),
            after_each: None,
        }
    }
}

enum Message<S, K> {
    Job(Job<S, K>),
    For(K, Job<S, K>),
    /// A lease released a key or left follow-ups: run what waits for them.
    Wake,
}

/// The state and its context, shared by the task and the leases.
struct Slot<S, K> {
    state: S,
    ctx: Ctx<S, K>,
}

struct Shared<S, K> {
    slot: Mutex<Slot<S, K>>,
    /// Woken whenever a key is released, for [`Owner::lease_for`].
    released: Notify,
    /// No task runs jobs (yet).
    passive: AtomicBool,
    /// A passive owner's queue, until [`Owner::start`] hands it to a task.
    inbox: std::sync::Mutex<Option<mpsc::Receiver<Message<S, K>>>>,
    /// Game code run on the state after every job, tick and lease.
    after_each: Option<fn(&mut S)>,
}

impl<S, K> Shared<S, K> {
    fn new(
        state: S,
        inbox: Option<mpsc::Receiver<Message<S, K>>>,
        after_each: Option<fn(&mut S)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            slot: Mutex::new(Slot {
                state,
                ctx: Ctx {
                    gates: HashSet::new(),
                    released: Vec::new(),
                    after: Vec::new(),
                    tick: 0,
                },
            }),
            released: Notify::new(),
            passive: AtomicBool::new(inbox.is_some()),
            inbox: std::sync::Mutex::new(inbox),
            after_each,
        })
    }
}

/// Exclusive access to an owner's state (see the module docs). Released
/// when dropped.
pub struct Lease<'a, S, K> {
    guard: MutexGuard<'a, Slot<S, K>>,
    owner: &'a Owner<S, K>,
    taken: Instant,
}

impl<S, K> Lease<'_, S, K> {
    /// The owner's context: gate or release keys while holding the lease.
    pub fn ctx(&mut self) -> &mut Ctx<S, K> {
        &mut self.guard.ctx
    }
}

impl<S, K> std::ops::Deref for Lease<'_, S, K> {
    type Target = S;
    fn deref(&self) -> &S {
        &self.guard.state
    }
}

impl<S, K> std::ops::DerefMut for Lease<'_, S, K> {
    fn deref_mut(&mut self) -> &mut S {
        &mut self.guard.state
    }
}

impl<S, K> Drop for Lease<'_, S, K> {
    fn drop(&mut self) {
        let owner = self.owner;
        if let Some(after) = owner.shared.after_each {
            after(&mut self.guard.state);
        }
        owner.stats.leases.fetch_add(1, Ordering::Relaxed);
        record(
            &owner.stats,
            &owner.name,
            "lease",
            self.taken,
            owner.slow_job,
        );
        let ctx = &mut self.guard.ctx;
        if ctx.released.is_empty() && ctx.after.is_empty() {
            return;
        }
        if owner.shared.passive.load(Ordering::Acquire) {
            // Nothing waits in a passive owner's queue; follow-ups need a task.
            ctx.released.clear();
            ctx.after.clear();
        } else {
            let _ = owner.queue.try_send(Message::Wake);
        }
        owner.shared.released.notify_waiters();
    }
}

/// A handle to an owner.
pub struct Owner<S, K = ()> {
    queue: mpsc::Sender<Message<S, K>>,
    stats: Arc<Stats>,
    shared: Arc<Shared<S, K>>,
    name: Arc<str>,
    slow_job: Duration,
}

impl<S, K> Clone for Owner<S, K> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            stats: Arc::clone(&self.stats),
            shared: Arc::clone(&self.shared),
            name: Arc::clone(&self.name),
            slow_job: self.slow_job,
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
        let shared = Shared::new(state, None, options.after_each);
        let (name, slow_job) = (Arc::from(options.name.as_str()), options.slow_job);
        let first_frame = options.tick.as_ref().map(|tick| tick.clock.now());
        let task = tokio::spawn(run_owner(
            Arc::clone(&shared),
            inbox,
            options,
            first_frame,
            Arc::clone(&stats),
        ));
        (
            Self {
                queue,
                stats,
                shared,
                name,
                slow_job,
            },
            task,
        )
    }

    /// An owner without a task: it grants leases, and refuses jobs
    /// ([`OwnerError::Stopped`]) until [`Self::start`]. It needs no runtime
    /// to be created.
    pub fn passive(state: S, name: &str) -> Self {
        Self::passive_with(state, name, None)
    }

    /// [`Self::passive`] with `after_each` run on the state after every job,
    /// tick and lease, while the owner still holds it (for example to deliver
    /// what that work queued).
    pub fn passive_with(state: S, name: &str, after_each: Option<fn(&mut S)>) -> Self {
        let defaults = Options::<S, K>::named(name);
        let (queue, inbox) = mpsc::channel(defaults.capacity);
        Self {
            queue,
            stats: Arc::new(Stats::default()),
            shared: Shared::new(state, Some(inbox), after_each),
            name: Arc::from(name),
            slow_job: defaults.slow_job,
        }
    }

    /// Give a passive owner its task, with `tick` if it runs frames: from
    /// now on it runs jobs like a spawned owner, and leases keep working.
    /// Every handle, including those cloned before, reaches the task. The
    /// task ends when every handle is dropped. Refused
    /// ([`OwnerError::Stopped`]) when the owner already has a task.
    pub fn start(&self, tick: Option<Tick<S, K>>) -> Result<JoinHandle<S>, OwnerError> {
        let inbox = self
            .shared
            .inbox
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .ok_or(OwnerError::Stopped)?;
        let options = Options {
            capacity: 0,
            slow_job: self.slow_job,
            tick,
            name: self.name.to_string(),
            after_each: None,
        };
        let first_frame = options.tick.as_ref().map(|tick| tick.clock.now());
        let task = tokio::spawn(run_owner(
            Arc::clone(&self.shared),
            inbox,
            options,
            first_frame,
            Arc::clone(&self.stats),
        ));
        self.shared.passive.store(false, Ordering::Release);
        Ok(task)
    }

    /// Wait for exclusive access to the state.
    pub async fn lease(&self) -> Lease<'_, S, K> {
        let asked = Instant::now();
        let guard = self.shared.slot.lock().await;
        self.stats.waited(asked);
        self.leased(guard)
    }

    /// Wait for exclusive access while `key` is not gated.
    pub async fn lease_for(&self, key: &K) -> Lease<'_, S, K> {
        loop {
            let released = self.shared.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            let asked = Instant::now();
            let guard = self.shared.slot.lock().await;
            self.stats.waited(asked);
            if !guard.ctx.gates.contains(key) {
                return self.leased(guard);
            }
            drop(guard);
            released.await;
        }
    }

    /// Exclusive access now, if nobody holds the state.
    pub fn try_lease(&self) -> Option<Lease<'_, S, K>> {
        self.shared
            .slot
            .try_lock()
            .ok()
            .map(|guard| self.leased(guard))
    }

    /// Exclusive access from synchronous code outside the runtime.
    pub fn blocking_lease(&self) -> Lease<'_, S, K> {
        let asked = Instant::now();
        let guard = self.shared.slot.blocking_lock();
        self.stats.waited(asked);
        self.leased(guard)
    }

    fn leased<'a>(&'a self, guard: MutexGuard<'a, Slot<S, K>>) -> Lease<'a, S, K> {
        Lease {
            guard,
            owner: self,
            taken: Instant::now(),
        }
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
        if self.shared.passive.load(Ordering::Acquire) {
            return Err(OwnerError::Stopped);
        }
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
    shared: Arc<Shared<S, K>>,
    mut inbox: mpsc::Receiver<Message<S, K>>,
    options: Options<S, K>,
    // Frame 0 is due when the owner is spawned or started.
    first_frame: Option<Instant>,
    stats: Arc<Stats>,
) -> S
where
    S: Send + 'static,
    K: Hash + Eq + Clone + Send + 'static,
{
    let mut waiting = Waiting::<S, K> {
        jobs: HashMap::new(),
    };
    let Options {
        slow_job,
        mut tick,
        name,
        ..
    } = options;
    let mut deadline = first_frame;
    loop {
        let message = match (&tick, deadline) {
            (Some(frame), Some(due)) => {
                tokio::select! {
                    biased;
                    message = inbox.recv() => message,
                    () = frame.clock.sleep_until(due) => {
                        let frame = tick.as_mut().expect("tick is set");
                        let asked = Instant::now();
                        let mut guard = shared.slot.lock().await;
                        stats.waited(asked);
                        let Slot { state, ctx } = &mut *guard;
                        let (next, dropped) =
                            frame.pacing.next_deadline(due, frame.clock.now(), !frame.replay);
                        if dropped > 0 {
                            tracing::warn!(owner = %name, dropped, "owner tick fell behind; dropped frames");
                        }
                        let started = Instant::now();
                        (frame.run)(state, ctx, Frame { due, next, dropped });
                        if let Some(after) = shared.after_each {
                            after(state);
                        }
                        ctx.tick += 1;
                        stats.ticks.fetch_add(1, Ordering::Relaxed);
                        record(&stats, &name, "tick", started, slow_job);
                        deadline = Some(next);
                        settle(state, ctx, &mut waiting, &stats, &name, slow_job, &shared.released);
                        continue;
                    }
                }
            }
            _ => inbox.recv().await,
        };
        let Some(message) = message else { break };
        let mut guard = shared.slot.lock().await;
        let Slot { state, ctx } = &mut *guard;
        match message {
            Message::Job(job) => run_job(state, ctx, job, &stats, &name, slow_job),
            Message::For(key, job) => {
                if ctx.gates.contains(&key) {
                    waiting.jobs.entry(key).or_default().push_back(job);
                } else {
                    run_job(state, ctx, job, &stats, &name, slow_job);
                }
            }
            Message::Wake => {}
        }
        if let Some(after) = shared.after_each {
            after(state);
        }
        settle(
            state,
            ctx,
            &mut waiting,
            &stats,
            &name,
            slow_job,
            &shared.released,
        );
    }
    drop(inbox);
    match Arc::try_unwrap(shared) {
        Ok(shared) => shared.slot.into_inner().state,
        Err(_) => unreachable!("every handle is gone when the queue closes"),
    }
}

/// After a job, tick or lease: place follow-ups, run what released keys
/// let through, and wake leases waiting for a released key.
fn settle<S, K: Hash + Eq + Clone>(
    state: &mut S,
    ctx: &mut Ctx<S, K>,
    waiting: &mut Waiting<S, K>,
    stats: &Stats,
    name: &str,
    slow_job: Duration,
    released: &Notify,
) {
    settle_after(state, ctx, waiting, stats, name, slow_job);
    let any_released = !ctx.released.is_empty();
    run_released(state, ctx, waiting, stats, name, slow_job);
    if any_released {
        released.notify_waiters();
    }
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
    stats
        .peak_hold_micros
        .fetch_max(held.as_micros() as u64, Ordering::Relaxed);
    if held > slow_job {
        tracing::warn!(owner = %name, what, held_ms = held.as_millis() as u64, "owner held its state too long");
    }
}

#[cfg(test)]
mod tests;
