//! Engine clock: a deterministic, controllable simulation clock and the
//! fixed-frame pacing of the world tick.

pub mod pacing;

use anyhow::{bail, Result};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::watch;

pub type ClockSleep<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
pub type SharedSimulationClock = Arc<dyn SimulationClock>;

/// The only time source simulation schedulers are allowed to depend on.
pub trait SimulationClock: Send + Sync {
    fn now(&self) -> Instant;
    fn unix_time_ms(&self) -> u64;
    fn is_paused(&self) -> bool;
    fn pause(&self) -> Result<()>;
    fn resume(&self) -> Result<()>;
    fn advance(&self, delta: Duration) -> Result<()>;
    fn set_unix_time_ms(&self, unix_ms: u64) -> Result<()>;
    fn sleep_until(&self, deadline: Instant) -> ClockSleep<'_>;
}

#[derive(Debug, Default)]
pub struct SystemSimulationClock;

impl SimulationClock for SystemSimulationClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn unix_time_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    fn is_paused(&self) -> bool {
        false
    }

    fn pause(&self) -> Result<()> {
        bail!("the production simulation clock cannot be paused")
    }

    fn resume(&self) -> Result<()> {
        bail!("the production simulation clock cannot be resumed")
    }

    fn advance(&self, _delta: Duration) -> Result<()> {
        bail!("the production simulation clock cannot be advanced")
    }

    fn set_unix_time_ms(&self, _unix_ms: u64) -> Result<()> {
        bail!("the production simulation clock calendar cannot be changed")
    }

    fn sleep_until(&self, deadline: Instant) -> ClockSleep<'_> {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(
            deadline,
        )))
    }
}

#[derive(Debug)]
struct ControlledState {
    logical_elapsed: Duration,
    running_since: Instant,
    paused: bool,
}

/// A monotonic clock whose logical elapsed time excludes paused wall time.
#[derive(Debug)]
pub struct ControlledSimulationClock {
    epoch: Instant,
    unix_epoch_ms: AtomicU64,
    state: Mutex<ControlledState>,
    changed: watch::Sender<u64>,
}

impl ControlledSimulationClock {
    pub fn new() -> Self {
        let unix_epoch_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        Self::at_unix_ms(unix_epoch_ms)
    }

    pub fn at_unix_ms(unix_epoch_ms: u64) -> Self {
        Self::with_initial_state(unix_epoch_ms, false)
    }

    /// Freeze before any scheduler or listener can observe a running clock.
    pub fn at_unix_ms_paused(unix_epoch_ms: u64) -> Self {
        Self::with_initial_state(unix_epoch_ms, true)
    }

    fn with_initial_state(unix_epoch_ms: u64, paused: bool) -> Self {
        let now = Instant::now();
        let (changed, _) = watch::channel(0);
        Self {
            epoch: now,
            unix_epoch_ms: AtomicU64::new(unix_epoch_ms),
            state: Mutex::new(ControlledState {
                logical_elapsed: Duration::ZERO,
                running_since: now,
                paused,
            }),
            changed,
        }
    }

    fn publish_change(&self) {
        self.changed.send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }

    fn elapsed_locked(state: &ControlledState) -> Duration {
        state.logical_elapsed
            + if state.paused {
                Duration::ZERO
            } else {
                state.running_since.elapsed()
            }
    }
}

impl Default for ControlledSimulationClock {
    fn default() -> Self {
        Self::new()
    }
}

impl SimulationClock for ControlledSimulationClock {
    fn now(&self) -> Instant {
        let state = self.state.lock().expect("simulation clock poisoned");
        self.epoch + Self::elapsed_locked(&state)
    }

    fn unix_time_ms(&self) -> u64 {
        let state = self.state.lock().expect("simulation clock poisoned");
        self.unix_epoch_ms.load(Ordering::Relaxed).saturating_add(
            Self::elapsed_locked(&state)
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
        )
    }

    fn is_paused(&self) -> bool {
        self.state.lock().expect("simulation clock poisoned").paused
    }

    fn pause(&self) -> Result<()> {
        let mut state = self.state.lock().expect("simulation clock poisoned");
        if !state.paused {
            let elapsed = state.running_since.elapsed();
            state.logical_elapsed += elapsed;
            state.paused = true;
            drop(state);
            self.publish_change();
        }
        Ok(())
    }

    fn resume(&self) -> Result<()> {
        let mut state = self.state.lock().expect("simulation clock poisoned");
        if state.paused {
            state.running_since = Instant::now();
            state.paused = false;
            drop(state);
            self.publish_change();
        }
        Ok(())
    }

    fn advance(&self, delta: Duration) -> Result<()> {
        let mut state = self.state.lock().expect("simulation clock poisoned");
        if !state.paused {
            bail!("simulation clock must be paused before advancing")
        }
        state.logical_elapsed = state.logical_elapsed.saturating_add(delta);
        drop(state);
        self.publish_change();
        Ok(())
    }

    fn set_unix_time_ms(&self, unix_ms: u64) -> Result<()> {
        let state = self.state.lock().expect("simulation clock poisoned");
        if !state.paused {
            bail!("simulation clock must be paused before changing calendar time")
        }
        let elapsed_ms = Self::elapsed_locked(&state)
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        self.unix_epoch_ms
            .store(unix_ms.saturating_sub(elapsed_ms), Ordering::Relaxed);
        Ok(())
    }

    fn sleep_until(&self, deadline: Instant) -> ClockSleep<'_> {
        let mut changed = self.changed.subscribe();
        Box::pin(async move {
            loop {
                let now = self.now();
                if now >= deadline {
                    return;
                }
                if self.is_paused() {
                    if changed.changed().await.is_err() {
                        return;
                    }
                } else {
                    tokio::select! {
                        _ = tokio::time::sleep(deadline.duration_since(now)) => return,
                        result = changed.changed() => {
                            if result.is_err() {
                                return;
                            }
                        }
                    }
                }
            }
        })
    }
}

pub fn system_clock() -> SharedSimulationClock {
    Arc::new(SystemSimulationClock)
}

pub fn controlled_clock() -> SharedSimulationClock {
    Arc::new(ControlledSimulationClock::new())
}

pub fn controlled_clock_at(unix_epoch_ms: u64) -> SharedSimulationClock {
    Arc::new(ControlledSimulationClock::at_unix_ms(unix_epoch_ms))
}

pub fn controlled_clock_start_paused(unix_epoch_ms: Option<u64>) -> SharedSimulationClock {
    let unix_epoch_ms = unix_epoch_ms.unwrap_or_else(|| SystemSimulationClock.unix_time_ms());
    Arc::new(ControlledSimulationClock::at_unix_ms_paused(unix_epoch_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_paused_has_an_exact_epoch_without_running_wall_time() {
        // Arrange
        let clock = ControlledSimulationClock::at_unix_ms_paused(1_000_000);
        let before = clock.now();

        // Act
        std::thread::sleep(Duration::from_millis(5));

        // Assert
        assert!(clock.is_paused());
        assert_eq!(clock.now(), before);
        assert_eq!(clock.unix_time_ms(), 1_000_000);
    }

    #[test]
    fn paused_wall_time_does_not_advance_logical_time() {
        let clock = ControlledSimulationClock::new();
        clock.pause().unwrap();
        let before = clock.now();
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(clock.now(), before);
    }

    #[test]
    fn controlled_epoch_is_injected_exactly() {
        let clock = ControlledSimulationClock::at_unix_ms(1_787_356_800_000);
        assert!(clock.unix_time_ms().abs_diff(1_787_356_800_000) < 10);
    }

    #[test]
    fn paused_clock_advances_exactly_and_resume_has_no_catch_up() {
        let clock = ControlledSimulationClock::new();
        clock.pause().unwrap();
        let before = clock.now();
        let unix_before = clock.unix_time_ms();
        clock.advance(Duration::from_millis(125)).unwrap();
        assert_eq!(
            clock.now().duration_since(before),
            Duration::from_millis(125)
        );
        assert_eq!(clock.unix_time_ms(), unix_before + 125);
        clock.resume().unwrap();
        assert!(clock.now().duration_since(before) < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn advancing_wakes_a_paused_deadline() {
        let clock = Arc::new(ControlledSimulationClock::new());
        clock.pause().unwrap();
        let deadline = clock.now() + Duration::from_millis(100);
        let waiter = {
            let clock = Arc::clone(&clock);
            tokio::spawn(async move { clock.sleep_until(deadline).await })
        };
        tokio::task::yield_now().await;
        clock.advance(Duration::from_millis(99)).unwrap();
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        clock.advance(Duration::from_millis(1)).unwrap();
        waiter.await.unwrap();
    }

    #[test]
    fn changing_calendar_time_does_not_advance_monotonic_simulation_time() {
        // Arrange
        let clock = ControlledSimulationClock::at_unix_ms(1_000_000);
        clock.pause().unwrap();
        clock.advance(Duration::from_millis(125)).unwrap();
        let monotonic_before = clock.now();

        // Act
        clock.set_unix_time_ms(2_000_000).unwrap();

        // Assert
        assert_eq!(clock.unix_time_ms(), 2_000_000);
        assert_eq!(clock.now(), monotonic_before);
    }
}
