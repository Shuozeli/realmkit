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
//! Exactly one source is handled per turn; [`SessionHandler::before_event`]
//! runs before every wait. The loop ends when a handler returns
//! [`Flow::Leave`] (or the client's frame stream ends) with `Ok(())`, and
//! with the error when `before_event` fails.

use std::future::Future;
use std::time::{Duration, Instant};

use anyhow::Result;
use engine_clock::SimulationClock;
use tokio::sync::{broadcast, mpsc};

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

/// The connection resources a handler call may use: the writer to the
/// client and the subscription to the current map's events, which a
/// handler replaces when the player changes map.
pub struct Io<'a, W, M> {
    pub send: &'a mut W,
    pub map_events: &'a mut Option<broadcast::Receiver<M>>,
}

/// A session's own mailbox (events addressed to this player).
pub trait EventSource: Send {
    type Event: Send;
    fn recv(&mut self) -> impl Future<Output = Option<Self::Event>> + Send;
}

/// A one-shot style notification such as "a newer login took over".
pub trait Signal: Sync {
    fn wait(&self) -> impl Future<Output = ()> + Send + '_;
}

/// The game's side of one connected player.
pub trait SessionHandler<W: Send>: Send {
    type MapEvent: Clone + Send + 'static;
    type Event: Send;

    /// Runs before every wait.
    fn before_event(
        &mut self,
        io: &mut Io<'_, W, Self::MapEvent>,
    ) -> impl Future<Output = Result<()>> + Send;
    /// The game's timers in priority order; [`Self::on_timer`] receives the
    /// index of the one that fired.
    fn timers(&mut self) -> impl Future<Output = Vec<Timer>> + Send;
    fn on_takeover(
        &mut self,
        io: &mut Io<'_, W, Self::MapEvent>,
    ) -> impl Future<Output = Flow> + Send;
    fn on_frame(
        &mut self,
        io: &mut Io<'_, W, Self::MapEvent>,
        frame: Vec<u8>,
    ) -> impl Future<Output = Flow> + Send;
    fn on_event(
        &mut self,
        io: &mut Io<'_, W, Self::MapEvent>,
        event: Self::Event,
    ) -> impl Future<Output = Flow> + Send;
    fn on_map_event(
        &mut self,
        io: &mut Io<'_, W, Self::MapEvent>,
        event: Self::MapEvent,
    ) -> impl Future<Output = Flow> + Send;
    fn on_timer(
        &mut self,
        io: &mut Io<'_, W, Self::MapEvent>,
        index: usize,
    ) -> impl Future<Output = Flow> + Send;
    /// The client sent nothing for the idle limit; the loop then ends.
    fn on_idle(&mut self, idle: Duration);
    fn on_heartbeat(
        &mut self,
        io: &mut Io<'_, W, Self::MapEvent>,
        sequence: u32,
    ) -> impl Future<Output = Flow> + Send;
}

/// Everything the loop waits on besides the handler's own timers.
pub struct Sources<'a, E, T> {
    /// Decoded-length frames from the client; `None` or an error ends the
    /// session.
    pub frames: &'a mut mpsc::Receiver<std::result::Result<Vec<u8>, String>>,
    pub events: &'a mut E,
    pub takeover: &'a T,
    pub clock: &'a dyn SimulationClock,
    /// The client must send something at least this often.
    pub idle: Duration,
}

/// Run one connected player's loop until a handler leaves.
pub async fn drive<W, H, E, T>(
    handler: &mut H,
    send: &mut W,
    map_events: &mut Option<broadcast::Receiver<H::MapEvent>>,
    sources: Sources<'_, E, T>,
) -> Result<()>
where
    W: Send,
    H: SessionHandler<W>,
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
    let mut heartbeat = tokio::time::interval(Duration::from_secs(1));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_inbound = tokio::time::Instant::now();
    loop {
        let mut io = Io {
            send: &mut *send,
            map_events: &mut *map_events,
        };
        handler.before_event(&mut io).await?;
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
        let woke = tokio::select! {
            biased;
            _ = takeover.wait() => Woke::Takeover,
            frame = frames.recv() => Woke::Frame(frame),
            Some(event) = events.recv() => Woke::Event(event),
            Some(Ok(event)) = async {
                match io.map_events.as_mut() {
                    Some(rx) => Some(rx.recv().await),
                    None => None,
                }
            } => Woke::Map(event),
            _ = wait_for_timers(clock, simulation_at, wall_at) => Woke::Timer,
            _ = tokio::time::sleep_until(last_inbound + idle) => Woke::Idle,
            _ = heartbeat.tick() => Woke::Heartbeat,
        };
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
                heartbeat_sequence = heartbeat_sequence.wrapping_add(1);
                handler.on_heartbeat(&mut io, heartbeat_sequence).await
            }
        };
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
