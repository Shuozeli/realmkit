//! When to try again after a connection drops.

use std::time::Duration;

/// Exponential backoff: the first wait, doubled after each failed attempt,
/// never longer than the maximum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backoff {
    pub first: Duration,
    pub max: Duration,
}

impl Backoff {
    pub const fn new(first: Duration, max: Duration) -> Self {
        Self { first, max }
    }

    /// The wait before attempt number `attempt` (0-based).
    pub fn delay(&self, attempt: u32) -> Duration {
        let factor = 1u32 << attempt.min(31);
        self.first.saturating_mul(factor).min(self.max)
    }
}

/// One reconnect: how many attempts failed and how long to wait before the
/// next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reconnect {
    backoff: Backoff,
    attempts: Option<u32>,
}

impl Reconnect {
    pub const fn new(backoff: Backoff) -> Self {
        Self {
            backoff,
            attempts: None,
        }
    }

    /// Whether a reconnect is under way.
    pub fn active(&self) -> bool {
        self.attempts.is_some()
    }

    /// How many attempts of the current reconnect have failed.
    pub fn failed_attempts(&self) -> u32 {
        self.attempts.unwrap_or(0)
    }

    /// The connection dropped, or an attempt failed: the wait before the
    /// next attempt.
    pub fn next_wait(&mut self) -> Duration {
        let attempt = self.attempts.map_or(0, |attempts| attempts + 1);
        self.attempts = Some(attempt);
        self.backoff.delay(attempt)
    }

    /// Back in: the next drop starts from the first wait again.
    pub fn succeeded(&mut self) {
        self.attempts = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BACKOFF: Backoff = Backoff::new(Duration::from_millis(500), Duration::from_secs(10));

    #[test]
    fn the_wait_doubles_up_to_the_maximum() {
        // Arrange / Act
        let waits: Vec<_> = (0..7).map(|attempt| BACKOFF.delay(attempt)).collect();

        // Assert
        assert_eq!(
            waits,
            [500, 1_000, 2_000, 4_000, 8_000, 10_000, 10_000].map(Duration::from_millis)
        );
    }

    #[test]
    fn a_huge_attempt_number_stays_at_the_maximum() {
        // Arrange / Act / Assert
        assert_eq!(BACKOFF.delay(u32::MAX), BACKOFF.max);
    }

    #[test]
    fn a_reconnect_counts_its_failures_and_resets_on_success() {
        // Arrange
        let mut reconnect = Reconnect::new(BACKOFF);

        // Act
        let first = reconnect.next_wait();
        let second = reconnect.next_wait();
        let during = (reconnect.active(), reconnect.failed_attempts());
        reconnect.succeeded();
        let after = reconnect.next_wait();

        // Assert
        assert_eq!((first, second), (BACKOFF.first, BACKOFF.first * 2));
        assert_eq!(during, (true, 1));
        assert_eq!(after, BACKOFF.first);
    }
}
