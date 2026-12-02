//! 25 Hz world frame pacing.
//!
//! `tick_loop` sleeps to a fixed 40 ms deadline. After a stall (a page-in on
//! a swapping host, a slow save holding the world lock) the deadline lies in
//! the past and `sleep_until` returns at once, so a loop that only adds 40 ms
//! replays every missed frame back to back: a 10 s stall becomes 250 movement
//! passes and 10 AI passes, each taking the world lock, which stretches the
//! freeze instead of ending it, and a host that is slower than 25 Hz on
//! average falls further behind for the rest of its uptime.
//!
//! On the system clock the loop therefore resumes from "now" once it is more
//! than `MAX_BACKLOG` late, like the source server's frame loop, which never
//! replayed lost frames. The controlled debug clock keeps the exact catch-up:
//! `advance(ms)` must run exactly `ms / 40` frames.

use std::time::{Duration, Instant};

pub const FRAME: Duration = Duration::from_millis(40);
/// Lateness tolerated before missed frames are dropped.
pub const MAX_BACKLOG: Duration = Duration::from_secs(1);

/// The next frame deadline after the frame due at `deadline` ran at `now`,
/// and how many frames were dropped to get there.
pub fn next_deadline(deadline: Instant, now: Instant, shed_backlog: bool) -> (Instant, u64) {
    let next = deadline + FRAME;
    if !shed_backlog || now <= next + MAX_BACKLOG {
        return (next, 0);
    }
    let late = now.duration_since(next);
    let dropped = (late.as_millis() / FRAME.as_millis()) as u64;
    (now + FRAME, dropped)
}

#[cfg(test)]
mod tests {
    use super::*;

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
            deadline = next_deadline(deadline, now, shed_backlog).0;
        }
        frames
    }

    #[test]
    fn a_ten_second_stall_does_not_replay_250_frames() {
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

        // Assert: 10 s / 40 ms frames, plus the one due at the start.
        assert_eq!(frames, 251);
    }

    #[test]
    fn ordinary_jitter_keeps_the_fixed_schedule() {
        // Arrange
        let start = Instant::now();

        // Act: the frame ran 300 ms late, inside the tolerance.
        let (next, dropped) = next_deadline(start, start + Duration::from_millis(300), true);

        // Assert
        assert_eq!((next, dropped), (start + FRAME, 0));
    }

    #[test]
    fn dropped_frames_are_reported() {
        // Arrange
        let start = Instant::now();

        // Act
        let (next, dropped) = next_deadline(start, start + Duration::from_secs(5), true);

        // Assert
        assert_eq!(dropped, (5_000 - 40) / 40);
        assert_eq!(next, start + Duration::from_secs(5) + FRAME);
    }
}
