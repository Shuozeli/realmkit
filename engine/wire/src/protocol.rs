//! One connection's wire protocol (`rk1`), the same logic at both ends.
//!
//! Every connection speaks the single compact binary protocol [`SUBPROTOCOL`]
//! (`"rk1"`): 5-byte framing header (`[len: u32 LE][flags|tag: u8][payload]`)
//! with automatic per-frame LZ4 compression for large payloads. There is no
//! legacy plain-frame fallback.

use crate::envelope::{self, Envelope};

/// The WebSocket subprotocol for realmkit's compact binary framing.
pub const SUBPROTOCOL: &str = "rk1";

/// The wire protocol of one connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Protocol {
    /// Every frame uses the `rk1` compact binary envelope.
    #[default]
    Engine,
}

/// What an inbound frame means for the connection.
#[derive(Debug, PartialEq, Eq)]
pub enum Incoming {
    /// Hand this game frame to the game.
    Game(Vec<u8>),
    /// Send this engine frame back as it is (the answer to a ping).
    Answer(Vec<u8>),
    /// An engine message the connection does not act on.
    Ignore,
    /// The peer sent something that is not a valid `rk1` frame: close the link.
    Malformed,
}

impl Protocol {
    /// Server-side protocol after WebSocket upgrade.
    pub fn on_upgrade(_selected: Option<&[u8]>) -> Self {
        Self::Engine
    }

    /// Client-side protocol after WebSocket handshake.
    pub fn from_handshake(_selected: Option<&[u8]>) -> Self {
        Self::Engine
    }

    pub const fn is_engine(&self) -> bool {
        true
    }

    /// Classify and unwrap an inbound `rk1` frame.
    pub fn incoming(&mut self, frame: &[u8]) -> Incoming {
        match envelope::open(frame) {
            Some(Envelope::Game(game)) => Incoming::Game(game),
            Some(Envelope::Ping(nonce)) => Incoming::Answer(envelope::seal(&Envelope::Pong(nonce))),
            Some(Envelope::Pong(_)) => Incoming::Ignore,
            None => Incoming::Malformed,
        }
    }

    /// Wrap an outbound game frame in `rk1`.
    pub fn outgoing(&self, frame: Vec<u8>) -> Vec<u8> {
        envelope::wrap_game(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn game_frames_and_pings_round_trip() {
        let mut server = Protocol::on_upgrade(Some(SUBPROTOCOL.as_bytes()));
        let client = Protocol::from_handshake(Some(SUBPROTOCOL.as_bytes()));
        assert!(server.is_engine());
        assert!(client.is_engine());

        let wire = client.outgoing(vec![5, 6, 7]);
        assert_eq!(server.incoming(&wire), Incoming::Game(vec![5, 6, 7]));

        let ping = envelope::seal(&Envelope::Ping(42));
        assert_eq!(
            server.incoming(&ping),
            Incoming::Answer(envelope::seal(&Envelope::Pong(42)))
        );
        assert_eq!(
            server.incoming(&envelope::seal(&Envelope::Pong(42))),
            Incoming::Ignore
        );
    }

    #[test]
    fn malformed_frames_are_rejected() {
        let mut server = Protocol::default();
        assert_eq!(
            server.incoming(&[8, 0, 0, 0, 0xFF, 1, 2, 3]),
            Incoming::Malformed
        );
    }
}
