//! Classify why a WebSocket session ended.
//!
//! A healthy server ends sessions all the time: health probes open a socket
//! and hang up before logging in, players press 退出, and silent links hit
//! the 300 s idle timeout. Those are logged at info level. Everything else
//! (malformed frames, storage failures, handler bugs) stays at WARN.

use std::fmt;

/// The client sent `C2sMsg::Quit`.
#[derive(Debug)]
pub struct ClientQuit;

impl fmt::Display for ClientQuit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("client quit")
    }
}

impl std::error::Error for ClientQuit {}

/// A takeover forced this session to drop its pending work and save.
#[derive(Debug)]
pub struct ForcedRelease;

impl fmt::Display for ForcedRelease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("forced release after a takeover")
    }
}

impl std::error::Error for ForcedRelease {}

/// No frame arrived within the inbound idle timeout.
#[derive(Debug)]
pub struct InboundIdle {
    pub seconds: u64,
}

impl fmt::Display for InboundIdle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "no frame for {} s; closing", self.seconds)
    }
}

impl std::error::Error for InboundIdle {}

/// Whether `error` is a routine close: the peer hung up, quit, or idled out.
pub fn is_expected_close(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.is::<ClientQuit>()
            || cause.is::<InboundIdle>()
            || cause.downcast_ref::<std::io::Error>().is_some_and(|io| {
                matches!(
                    io.kind(),
                    std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                )
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peer_hang_up_is_an_expected_close() {
        // Arrange
        let error = anyhow::Error::new(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "channel closed",
        ));

        // Act
        let expected = is_expected_close(&error);

        // Assert
        assert!(expected);
    }

    #[test]
    fn a_quit_wrapped_in_context_is_an_expected_close() {
        // Arrange
        let error = anyhow::Error::new(ClientQuit).context("handler");

        // Act
        let expected = is_expected_close(&error);

        // Assert
        assert!(expected);
    }

    #[test]
    fn an_idle_timeout_is_an_expected_close() {
        // Arrange
        let error = anyhow::Error::new(InboundIdle { seconds: 300 });

        // Act
        let expected = is_expected_close(&error);

        // Assert
        assert!(expected);
    }

    #[test]
    fn a_malformed_frame_is_not_an_expected_close() {
        // Arrange
        let error = anyhow::anyhow!("frame too large: 99999999");

        // Act
        let expected = is_expected_close(&error);

        // Assert
        assert!(!expected);
    }
}
