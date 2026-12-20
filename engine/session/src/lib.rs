//! Engine session driver: the event loop of one connected player.
//!
//! A game implements [`SessionHandler`] for its connected-player state; the
//! engine owns the loop that waits for the next thing to happen and calls
//! the matching handler method. Sources are polled in a fixed priority
//! order (a biased select), the same order every game gets:
//!
//! 1. the takeover signal (a newer login, a server restart);
//! 2. the next inbound frame from the client, which also resets the idle
//!    timer;
//! 3. the next event from the session's own mailbox;
//! 4. the next event of the map the player is on;
//! 5. the game's timers, in the order [`SessionHandler::timers`] lists them;
//! 6. the inbound idle limit;
//! 7. the transport heartbeat (wall clock, once per second).
//!
//! The order alone would let a steady stream of events hold back the timers
//! and the heartbeat for good, so it is bounded: after [`MAX_BUSY_TURNS`]
//! frames and events in a row, the heartbeat and the timers that are due go
//! first (at most [`MAX_TIMER_TURNS`] timers, then events again).
//!
//! Exactly one source is handled per turn; [`SessionHandler::before_event`]
//! runs before every wait. Handlers never touch the connection: they queue
//! typed messages in an [`Outbox`], which the driver encodes ([`Encode`])
//! and delivers to the client, in order, after each call returns. The loop ends when a handler returns
//! [`Flow::Leave`] (or the client's frame stream ends) with `Ok(())`, and
//! with the error when `before_event` fails.

pub mod commands;
pub mod guard;
pub mod lobby;
pub mod online;
pub mod shutdown;
pub mod takeover;

use std::future::Future;
use std::time::{Duration, Instant};

use anyhow::Result;
use engine_clock::SimulationClock;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::{broadcast, mpsc};

/// How many frames and events in a row may go ahead of a due timer or
/// heartbeat.
pub const MAX_BUSY_TURNS: u32 = 8;

/// How many due timers in a row may then go ahead of frames and events.
pub const MAX_TIMER_TURNS: u32 = 8;

const HEARTBEAT_PERIOD: Duration = Duration::from_secs(1);

/// What the loop does after a handler returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Leave,
}

/// Which clock a timer deadline is measured on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerClock {
    /// The game's simulation clock (controllable in tests).
    Simulation,
    /// Wall-clock time.
    Wall,
}

/// One game timer: when it is due, on which clock. `at: None` never fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timer {
    pub clock: TimerClock,
    pub at: Option<Instant>,
}

impl Timer {
    pub fn simulation(at: Option<Instant>) -> Self {
        Self {
            clock: TimerClock::Simulation,
            at,
        }
    }

    pub fn wall(at: Option<Instant>) -> Self {
        Self {
            clock: TimerClock::Wall,
            at,
        }
    }

    fn due(&self, clock: &dyn SimulationClock) -> bool {
        match (self.clock, self.at) {
            (_, None) => false,
            (TimerClock::Simulation, Some(at)) => clock.now() >= at,
            (TimerClock::Wall, Some(at)) => Instant::now() >= at,
        }
    }
}

/// A message the driver can put on the wire. Each message becomes one
/// frame: one `write` on the transport, which sends it as one message and
/// may transform it (for example to localize it).
pub trait Encode: Send {
    fn encode(self) -> Vec<u8>;
}

/// Raw bytes are already a frame.
impl Encode for Vec<u8> {
    fn encode(self) -> Vec<u8> {
        self
    }
}

/// The messages a handler queued for its client during one call. The
/// driver encodes and delivers them one by one, in order, after the call
/// returns; handlers never touch the connection.
#[derive(Debug)]
pub struct Outbox<M> {
    messages: Vec<M>,
}

impl<M> Default for Outbox<M> {
    fn default() -> Self {
        Self {
            messages: Vec::new(),
        }
    }
}

impl<M> Outbox<M> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue one message for the client.
    pub fn push(&mut self, message: M) {
        self.messages.push(message);
    }

    /// Queue every message of `other`, in order, leaving it empty.
    pub fn append(&mut self, other: &mut Outbox<M>) {
        self.messages.append(&mut other.messages);
    }

    /// The messages queued so far, oldest first.
    pub fn messages(&self) -> &[M] {
        &self.messages
    }

    pub fn len(&self) -> usize {
        self.messages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    /// Drop every queued message.
    pub fn clear(&mut self) {
        self.messages.clear();
    }

    /// Take every queued message, oldest first, leaving the outbox empty.
    pub fn take(&mut self) -> Vec<M> {
        std::mem::take(&mut self.messages)
    }

    pub fn into_messages(self) -> Vec<M> {
        self.messages
    }
}

impl<M: Encode> Outbox<M> {
    /// Encode every queued message and write it to `writer`, one
    /// `write_all` per message.
    pub async fn deliver<W: AsyncWrite + Unpin>(&mut self, writer: &mut W) -> std::io::Result<()> {
        for message in self.messages.drain(..) {
            writer.write_all(&message.encode()).await?;
        }
        Ok(())
    }
}

/// What a handler call may use: the [`Outbox`] for messages to the client
/// and the source of the current map's events
/// ([`SessionHandler::MapEvents`]), which a handler replaces when the
/// player changes map.
pub struct Io<'a, Out, Map> {
    pub send: &'a mut Outbox<Out>,
    pub map_events: &'a mut Option<Map>,
}

/// The [`Io`] of a [`SessionHandler`].
pub type HandlerIo<'a, H> =
    Io<'a, <H as SessionHandler>::Message, <H as SessionHandler>::MapEvents>;

/// Inbound client frames. `None` or an error ends the session.
pub trait FrameSource: Send {
    fn next_frame(
        &mut self,
    ) -> impl Future<Output = Option<std::result::Result<Vec<u8>, String>>> + Send;
}

/// Frames decoded by a reader task (a stream transport).
impl FrameSource for mpsc::Receiver<std::result::Result<Vec<u8>, String>> {
    async fn next_frame(&mut self) -> Option<std::result::Result<Vec<u8>, String>> {
        self.recv().await
    }
}

/// One message per frame (a message transport such as a WebSocket).
impl FrameSource for mpsc::UnboundedReceiver<Vec<u8>> {
    async fn next_frame(&mut self) -> Option<std::result::Result<Vec<u8>, String>> {
        self.recv().await.map(Ok)
    }
}

/// A session's own mailbox (events addressed to this player), or the
/// events of the map it is on. `None` means the source is closed.
pub trait EventSource: Send {
    type Event: Send;
    fn recv(&mut self) -> impl Future<Output = Option<Self::Event>> + Send;
}

/// A tokio broadcast channel as a map's event source, for a game that
/// publishes map events to every subscriber. A subscriber that fell behind
/// skips what it lost (logged) and goes on with the next event.
impl<T: Clone + Send> EventSource for broadcast::Receiver<T> {
    type Event = T;

    async fn recv(&mut self) -> Option<T> {
        loop {
            match broadcast::Receiver::recv(self).await {
                Ok(event) => return Some(event),
                Err(broadcast::error::RecvError::Lagged(lost)) => {
                    tracing::warn!(lost, "map events lost by a slow session");
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

/// A source that never yields: for a game that sends everything to the
/// player's own mailbox and has no map channel.
pub struct NoEvents<T>(std::marker::PhantomData<fn() -> T>);

impl<T: Send> EventSource for NoEvents<T> {
    type Event = T;

    async fn recv(&mut self) -> Option<T> {
        std::future::pending().await
    }
}

/// A one-shot style notification such as "a newer login took over".
pub trait Signal: Sync {
    fn wait(&self) -> impl Future<Output = ()> + Send + '_;
}

/// The game's side of one connected player.
pub trait SessionHandler: Send {
    /// What the handlers queue for the client; the driver encodes it.
    type Message: Encode;
    type MapEvent: Send + 'static;
    /// Where the current map's events come from (a broadcast subscription,
    /// or [`NoEvents`] when everything goes to the player's mailbox).
    type MapEvents: EventSource<Event = Self::MapEvent>;
    type Event: Send;

    /// Runs before every wait.
    fn before_event(
        &mut self,
        io: &mut HandlerIo<'_, Self>,
    ) -> impl Future<Output = Result<()>> + Send;
    /// The game's timers in priority order; [`Self::on_timer`] receives the
    /// index of the one that fired.
    fn timers(&mut self) -> impl Future<Output = Vec<Timer>> + Send;
    fn on_takeover(&mut self, io: &mut HandlerIo<'_, Self>) -> impl Future<Output = Flow> + Send;
    fn on_frame(
        &mut self,
        io: &mut HandlerIo<'_, Self>,
        frame: Vec<u8>,
    ) -> impl Future<Output = Flow> + Send;
    fn on_event(
        &mut self,
        io: &mut HandlerIo<'_, Self>,
        event: Self::Event,
    ) -> impl Future<Output = Flow> + Send;
    fn on_map_event(
        &mut self,
        io: &mut HandlerIo<'_, Self>,
        event: Self::MapEvent,
    ) -> impl Future<Output = Flow> + Send;
    fn on_timer(
        &mut self,
        io: &mut HandlerIo<'_, Self>,
        index: usize,
    ) -> impl Future<Output = Flow> + Send;
    /// The client sent nothing for the idle limit; the loop then ends.
    fn on_idle(&mut self, idle: Duration);
    fn on_heartbeat(
        &mut self,
        io: &mut HandlerIo<'_, Self>,
        sequence: u32,
    ) -> impl Future<Output = Flow> + Send;
}

/// Everything the loop waits on besides the handler's own timers.
pub struct Sources<'a, F, E, T> {
    /// Frames from the client; `None` or an error ends the session.
    pub frames: &'a mut F,
    pub events: &'a mut E,
    pub takeover: &'a T,
    pub clock: &'a dyn SimulationClock,
    /// The client must send something at least this often.
    pub idle: Duration,
}

/// Run one connected player's loop until a handler leaves. Messages the
/// handlers queue are encoded and written to `send` after each call; a failed write
/// ends the loop (with the error if it happened after `before_event`).
pub async fn drive<W, H, F, E, T>(
    handler: &mut H,
    send: &mut W,
    map_events: &mut Option<H::MapEvents>,
    sources: Sources<'_, F, E, T>,
) -> Result<()>
where
    W: AsyncWrite + Unpin + Send,
    H: SessionHandler,
    F: FrameSource,
    E: EventSource<Event = H::Event>,
    T: Signal,
{
    let Sources {
        frames,
        events,
        takeover,
        clock,
        idle,
    } = sources;
    let mut heartbeat_sequence: u32 = 0;
    let mut heartbeat = tokio::time::interval(HEARTBEAT_PERIOD);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_heartbeat = tokio::time::Instant::now();
    let mut busy_turns: u32 = 0;
    let mut timer_turns: u32 = 0;
    let mut last_inbound = tokio::time::Instant::now();
    let mut outbox = Outbox::new();
    loop {
        let mut io = Io {
            send: &mut outbox,
            map_events: &mut *map_events,
        };
        let prepared = handler.before_event(&mut io).await;
        io.send.deliver(send).await?;
        prepared?;
        let timers = handler.timers().await;
        let simulation_at = earliest(&timers, TimerClock::Simulation);
        let wall_at = earliest(&timers, TimerClock::Wall);
        enum Woke<E, M> {
            Takeover,
            Frame(Option<std::result::Result<Vec<u8>, String>>),
            Event(E),
            Map(M),
            Timer,
            Idle,
            Heartbeat,
        }
        // Frames and events had their share: what is due goes first.
        let heartbeat_due = last_heartbeat.elapsed() >= HEARTBEAT_PERIOD;
        let timer_due = timers.iter().any(|timer| timer.due(clock));
        if timer_turns >= MAX_TIMER_TURNS || !(heartbeat_due || timer_due) {
            busy_turns = 0;
            timer_turns = 0;
        }
        let overdue = busy_turns >= MAX_BUSY_TURNS;
        let woke = tokio::select! {
            biased;
            _ = takeover.wait() => Woke::Takeover,
            _ = std::future::ready(()), if overdue && heartbeat_due => {
                heartbeat.reset();
                Woke::Heartbeat
            }
            _ = std::future::ready(()), if overdue && timer_due => {
                timer_turns += 1;
                Woke::Timer
            }
            frame = frames.next_frame() => Woke::Frame(frame),
            Some(event) = events.recv() => Woke::Event(event),
            Some(event) = async {
                match io.map_events.as_mut() {
                    Some(source) => source.recv().await,
                    None => None,
                }
            } => Woke::Map(event),
            _ = wait_for_timers(clock, simulation_at, wall_at) => Woke::Timer,
            _ = tokio::time::sleep_until(last_inbound + idle) => Woke::Idle,
            _ = heartbeat.tick() => Woke::Heartbeat,
        };
        if matches!(woke, Woke::Frame(_) | Woke::Event(_) | Woke::Map(_)) {
            busy_turns += 1;
        }
        let flow = match woke {
            Woke::Takeover => handler.on_takeover(&mut io).await,
            Woke::Frame(frame) => {
                last_inbound = tokio::time::Instant::now();
                match frame {
                    None | Some(Err(_)) => Flow::Leave,
                    Some(Ok(frame)) => handler.on_frame(&mut io, frame).await,
                }
            }
            Woke::Event(event) => handler.on_event(&mut io, event).await,
            Woke::Map(event) => handler.on_map_event(&mut io, event).await,
            Woke::Timer => match timers.iter().position(|timer| timer.due(clock)) {
                Some(index) => handler.on_timer(&mut io, index).await,
                None => Flow::Continue,
            },
            Woke::Idle => {
                handler.on_idle(idle);
                Flow::Leave
            }
            Woke::Heartbeat => {
                last_heartbeat = tokio::time::Instant::now();
                heartbeat_sequence = heartbeat_sequence.wrapping_add(1);
                handler.on_heartbeat(&mut io, heartbeat_sequence).await
            }
        };
        if let Err(error) = io.send.deliver(send).await {
            tracing::warn!("session write failed: {error}");
            return Ok(());
        }
        if flow == Flow::Leave {
            return Ok(());
        }
    }
}

fn earliest(timers: &[Timer], clock: TimerClock) -> Option<Instant> {
    timers
        .iter()
        .filter(|timer| timer.clock == clock)
        .filter_map(|timer| timer.at)
        .min()
}

async fn wait_for_timers(
    clock: &dyn SimulationClock,
    simulation_at: Option<Instant>,
    wall_at: Option<Instant>,
) {
    let simulation = async {
        match simulation_at {
            Some(at) => clock.sleep_until(at).await,
            None => std::future::pending::<()>().await,
        }
    };
    let wall = async {
        match wall_at {
            Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        biased;
        _ = simulation => {}
        _ = wall => {}
    }
}

#[cfg(test)]
mod tests;
