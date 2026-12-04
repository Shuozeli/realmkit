//! Fixed-frame pacing of a world tick loop.
//!
//! A tick loop sleeps to a fixed frame deadline. After a stall (a page-in on
//! a swapping host, a slow save holding a lock) the deadline lies in the
//! past and `sleep_until` returns at once, so a loop that only adds one frame
//! replays every missed frame back to back: at 25 Hz a 10 s stall becomes 250
//! passes, each taking the world lock, which stretches the freeze instead of
//! ending it, and a host that is slower than the frame rate on average falls
//! further behind for the rest of its uptime.
//!
//! On the system clock the loop therefore resumes from "now" once it is more
//! than [`Pacing::max_backlog`] late. A controlled debug clock keeps the
//! exact catch-up: advancing it by `d` must run exactly `d / frame` frames.
//!
//! Each game picks its own frame length and tolerated lateness.

use std::time::{Duration, Instant};

/// A game's frame schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pacing {
    frame: Duration,
    max_backlog: Duration,
}

impl Pacing {
    /// Frames of `frame` length; once the loop is more than `max_backlog`
    /// behind, missed frames are dropped. Panics on a zero `frame`.
    pub const fn new(frame: Duration, max_backlog: Duration) -> Self {
        assert!(!frame.is_zero(), "a frame must last longer than zero");
        Self { frame, max_backlog }
    }

    pub const fn frame(self) -> Duration {
        self.frame
    }

    /// Lateness tolerated before missed frames are dropped.
    pub const fn max_backlog(self) -> Duration {
        self.max_backlog
    }

    /// The next frame deadline after the frame due at `deadline` ran at
    /// `now`, and how many frames were dropped to get there.
    pub fn next_deadline(
        self,
        deadline: Instant,
        now: Instant,
        shed_backlog: bool,
    ) -> (Instant, u64) {
        let next = deadline + self.frame;
        if !shed_backlog || now <= next + self.max_backlog {
            return (next, 0);
        }
        let late = now.duration_since(next);
        let dropped = (late.as_nanos() / self.frame.as_nanos()) as u64;
        (now + self.frame, dropped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 20 Hz, so nothing here depends on one game's 40 ms frame.
    const PACING: Pacing = Pacing::new(Duration::from_millis(50), Duration::from_secs(1));

    /// Frames the loop runs before it is back on schedule after `stall`.
    fn frames_to_recover(stall: Duration, shed_backlog: bool) -> u64 {
        let start = Instant::now();
        let now = start + stall;
        let mut deadline = start;
        let mut frames = 0;
        // Each catch-up frame is instantaneous, as when sleep_until returns
        // immediately for a past deadline.
        while deadline <= now {
            frames += 1;
            deadline = PACING.next_deadline(deadline, now, shed_backlog).0;
        }
        frames
    }

    #[test]
    fn a_ten_second_stall_does_not_replay_every_frame() {
        // Arrange
        let stall = Duration::from_secs(10);

        // Act
        let frames = frames_to_recover(stall, true);

        // Assert
        assert_eq!(frames, 1);
    }

    #[test]
    fn the_controlled_debug_clock_still_runs_every_frame() {
        // Arrange
        let stall = Duration::from_secs(10);

        // Act
        let frames = frames_to_recover(stall, false);

        // Assert: 10 s / 50 ms frames, plus the one due at the start.
        assert_eq!(frames, 201);
    }

    #[test]
    fn ordinary_jitter_keeps_the_fixed_schedule() {
        // Arrange
        let start = Instant::now();

        // Act: the frame ran 300 ms late, inside the tolerance.
        let (next, dropped) = PACING.next_deadline(start, start + Duration::from_millis(300), true);

        // Assert
        assert_eq!((next, dropped), (start + PACING.frame(), 0));
    }

    #[test]
    fn dropped_frames_are_reported() {
        // Arrange
        let start = Instant::now();

        // Act
        let (next, dropped) = PACING.next_deadline(start, start + Duration::from_secs(5), true);

        // Assert
        assert_eq!(dropped, (5_000 - 50) / 50);
        assert_eq!(next, start + Duration::from_secs(5) + PACING.frame());
    }

    #[test]
    fn the_tolerated_lateness_is_the_game_s_choice() {
        // Arrange: no tolerance at all.
        let strict = Pacing::new(Duration::from_millis(50), Duration::ZERO);
        let start = Instant::now();

        // Act: one frame and 10 ms late.
        let (_, dropped) = strict.next_deadline(start, start + Duration::from_millis(110), true);

        // Assert
        assert_eq!(dropped, 1);
    }
}
