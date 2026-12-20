//! One connection's wire protocol, the same logic at both ends.
//!
//! A client that speaks the engine envelope ([`crate::envelope`]) offers the
//! WebSocket subprotocol [`SUBPROTOCOL`] when it opens the socket. A server
//! that knows the envelope agrees to it; an older server ignores the offer,
//! and the client then keeps the plain protocol, so a new client still works
//! against an old server. A server also recognises an envelope client that
//! did not negotiate by its first frame, and keeps every other client on the
//! plain protocol.

use crate::envelope::{self, Envelope};

/// The WebSocket subprotocol that selects the `eng1` FlatBuffers envelope.
pub const SUBPROTOCOL: &str = "eng1";

/// The WebSocket subprotocol that selects the compact `eng2` binary framing
/// (5-byte header: 4-byte LE length + 1-byte tag, zero FlatBuffers wrapper).
pub const SUBPROTOCOL_V2: &str = "eng2";

/// All supported engine subprotocols in server preference order (`eng2` first).
pub const SUBPROTOCOLS: &[&str] = &[SUBPROTOCOL_V2, SUBPROTOCOL];

/// The wire protocol of one connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// No frame from the client yet (server side only).
    Undecided,
    /// The game's own frames, as they are.
    Plain,
    /// Every frame inside the `eng1` FlatBuffers envelope.
    Engine,
    /// Every frame inside the compact `eng2` 5-byte binary envelope.
    EngineV2,
}

/// Plain: a client speaks the envelope only once its handshake says so
/// ([`Protocol::from_handshake`]); a server starts from
/// [`Protocol::on_upgrade`].
impl Default for Protocol {
    fn default() -> Self {
        Self::Plain
    }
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
    /// The peer speaks the envelope but sent something that is not an
    /// engine frame: the link closes.
    Malformed,
}

impl Protocol {
    /// A server's protocol for a connection whose upgrade agreed on
    /// `selected` (the subprotocol it answered with, if any): the envelope
    /// when [`SUBPROTOCOL`] was agreed, otherwise decided by the client's
    /// first frame.
    pub fn on_upgrade(selected: Option<&[u8]>) -> Self {
        if selected == Some(SUBPROTOCOL_V2.as_bytes()) {
            Self::EngineV2
        } else if selected == Some(SUBPROTOCOL.as_bytes()) {
            Self::Engine
        } else {
            Self::Undecided
        }
    }

    /// A client's protocol once its socket opened with `selected` (the
    /// subprotocol the server answered with, if any): the engine protocol only
    /// when the server agreed to `eng2` or `eng1`.
    pub fn from_handshake(selected: Option<&[u8]>) -> Self {
        if selected == Some(SUBPROTOCOL_V2.as_bytes()) {
            Self::EngineV2
        } else if selected == Some(SUBPROTOCOL.as_bytes()) {
            Self::Engine
        } else {
            Self::Plain
        }
    }

    pub fn is_engine(&self) -> bool {
        matches!(self, Self::Engine | Self::EngineV2)
    }

    /// Classify an inbound frame. On a server that has not decided yet, the
    /// client's first frame decides the protocol for the rest of the
    /// connection.
    pub fn incoming(&mut self, frame: &[u8]) -> Incoming {
        if *self == Self::Undecided {
            *self = if envelope::is_engine_frame(frame) {
                Self::Engine
            } else {
                Self::Plain
            };
        }
        match self {
            Self::Plain | Self::Undecided => Incoming::Game(frame.to_vec()),
            Self::Engine => match envelope::open(frame) {
                Some(Envelope::Game(game)) => Incoming::Game(game),
                Some(Envelope::Ping(nonce)) => {
                    Incoming::Answer(envelope::seal(&Envelope::Pong(nonce)))
                }
                Some(Envelope::Pong(_)) => Incoming::Ignore,
                None => Incoming::Malformed,
            },
            Self::EngineV2 => match envelope::open_v2(frame) {
                Some(Envelope::Game(game)) => Incoming::Game(game),
                Some(Envelope::Ping(nonce)) => {
                    Incoming::Answer(envelope::seal_v2(&Envelope::Pong(nonce)))
                }
                Some(Envelope::Pong(_)) => Incoming::Ignore,
                None => Incoming::Malformed,
            },
        }
    }

    /// An outbound game frame as this connection sends it. Before a server
    /// has heard the client's first frame it goes out plain: the games here
    /// only speak after the client has.
    pub fn outgoing(&self, frame: Vec<u8>) -> Vec<u8> {
        match self {
            Self::Engine => envelope::wrap_game(frame),
            Self::EngineV2 => envelope::wrap_game_v2(&frame),
            Self::Plain | Self::Undecided => frame,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAIN: [u8; 12] = [8, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0];

    #[test]
    fn a_plain_first_frame_keeps_the_connection_plain() {
        // Arrange
        let mut protocol = Protocol::Undecided;

        // Act
        let incoming = protocol.incoming(&PLAIN);
        let outgoing = protocol.outgoing(vec![1, 2, 3]);

        // Assert
        assert_eq!(incoming, Incoming::Game(PLAIN.to_vec()));
        assert_eq!(protocol, Protocol::Plain);
        assert_eq!(outgoing, [1, 2, 3]);
    }

    #[test]
    fn eng2_subprotocol_uses_compact_five_byte_framing_and_answers_pings() {
        let mut server = Protocol::on_upgrade(Some(SUBPROTOCOL_V2.as_bytes()));
        let client = Protocol::from_handshake(Some(SUBPROTOCOL_V2.as_bytes()));
        assert_eq!(server, Protocol::EngineV2);
        assert_eq!(client, Protocol::EngineV2);
        assert!(server.is_engine());

        let wire = client.outgoing(vec![10, 20, 30]);
        assert_eq!(wire.len(), 3 + envelope::V2_HEADER_LEN);
        assert_eq!(server.incoming(&wire), Incoming::Game(vec![10, 20, 30]));

        let ping = envelope::seal_v2(&Envelope::Ping(77));
        assert_eq!(
            server.incoming(&ping),
            Incoming::Answer(envelope::seal_v2(&Envelope::Pong(77)))
        );
    }

    #[test]
    fn an_engine_client_gets_game_frames_unwrapped_and_wrapped() {
        // Arrange
        let mut protocol = Protocol::Undecided;
        let sealed = envelope::wrap_game(vec![5, 6, 7]);

        // Act
        let incoming = protocol.incoming(&sealed);
        let outgoing = protocol.outgoing(vec![1, 2, 3]);

        // Assert
        assert_eq!(incoming, Incoming::Game(vec![5, 6, 7]));
        assert_eq!(protocol, Protocol::Engine);
        assert_eq!(
            envelope::open(&outgoing),
            Some(Envelope::Game(vec![1, 2, 3]))
        );
    }

    #[test]
    fn the_engine_answers_an_engine_ping_itself() {
        // Arrange
        let mut protocol = Protocol::Engine;

        // Act
        let incoming = protocol.incoming(&envelope::seal(&Envelope::Ping(42)));

        // Assert
        let Incoming::Answer(reply) = incoming else {
            panic!("{incoming:?}");
        };
        assert_eq!(envelope::open(&reply), Some(Envelope::Pong(42)));
    }

    #[test]
    fn a_plain_frame_on_an_engine_connection_is_malformed() {
        // Arrange
        let mut protocol = Protocol::Engine;

        // Act
        let incoming = protocol.incoming(&PLAIN);

        // Assert
        assert_eq!(incoming, Incoming::Malformed);
    }

    #[test]
    fn an_agreed_subprotocol_selects_the_envelope_at_both_ends() {
        // Arrange
        let agreed = Some(SUBPROTOCOL.as_bytes());

        // Act
        let server = Protocol::on_upgrade(agreed);
        let client = Protocol::from_handshake(agreed);

        // Assert
        assert_eq!((server, client), (Protocol::Engine, Protocol::Engine));
    }

    #[test]
    fn without_the_subprotocol_a_client_stays_plain_and_a_server_waits() {
        // Arrange
        let other = Some(&b"other"[..]);

        // Act
        let servers = (Protocol::on_upgrade(None), Protocol::on_upgrade(other));
        let clients = (
            Protocol::from_handshake(None),
            Protocol::from_handshake(other),
        );

        // Assert
        assert_eq!(servers, (Protocol::Undecided, Protocol::Undecided));
        assert_eq!(clients, (Protocol::Plain, Protocol::Plain));
    }
}
