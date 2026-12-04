//! A client's end of the engine's link.
//!
//! The server's connection pump writes size-prefixed frames and splits a
//! large one across several WebSocket messages, so a client reassembles the
//! stream before it can read a frame. When the connection speaks the engine
//! envelope ([`crate::envelope`]), every frame is an engine frame: a game
//! write to hand to the game, or an engine message (a ping) the link answers
//! itself. [`ClientLink`] does all of this for native and WASM clients, so a
//! game client only sees the writes of its game.

use crate::envelope::MAX_OVERHEAD;
use crate::protocol::{Incoming, Protocol};

/// What one WebSocket message from the server delivered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Received {
    /// One write of the game, as the game encoded it (it may hold several
    /// of the game's own frames).
    Game(Vec<u8>),
    /// Send this back to the server as it is (the answer to a ping).
    Reply(Vec<u8>),
}

/// Why the stream cannot go on: the link must close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkError {
    /// A frame announced an empty body.
    Empty,
    /// A frame announced more than the client accepts.
    Oversized(usize),
    /// An engine connection sent something that is not an engine frame.
    Malformed,
}

impl std::fmt::Display for LinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "empty frame"),
            Self::Oversized(length) => write!(f, "frame of {length} bytes is too large"),
            Self::Malformed => write!(f, "malformed engine frame"),
        }
    }
}

impl std::error::Error for LinkError {}

/// One connection's inbound stream and protocol, on the client.
#[derive(Debug, Clone)]
pub struct ClientLink {
    protocol: Protocol,
    pending: Vec<u8>,
    max_body: usize,
}

impl ClientLink {
    /// A link for a connection speaking `protocol` (see
    /// [`Protocol::from_handshake`]) that accepts game frames with bodies up
    /// to `max_body` bytes (the envelope's few bytes are allowed on top).
    pub fn new(protocol: Protocol, max_body: usize) -> Self {
        Self {
            protocol,
            pending: Vec::new(),
            max_body,
        }
    }

    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    /// Bytes of a frame that has not fully arrived yet.
    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// One WebSocket message from the server: what it completed, in order.
    /// On an error the stream cannot be resynchronised; the pending bytes
    /// are dropped and the client must close the link.
    pub fn receive(&mut self, message: &[u8]) -> Result<Vec<Received>, LinkError> {
        self.pending.extend_from_slice(message);
        let limit = self.max_body.saturating_add(MAX_OVERHEAD);
        let mut received = Vec::new();
        let mut start = 0;
        let result = loop {
            let Some(prefix) = self.pending.get(start..start + 4) else {
                break Ok(());
            };
            let length = u32::from_le_bytes(prefix.try_into().expect("four bytes")) as usize;
            if length == 0 {
                break Err(LinkError::Empty);
            }
            if length > limit {
                break Err(LinkError::Oversized(length));
            }
            let end = start + 4 + length;
            let Some(frame) = self.pending.get(start..end) else {
                break Ok(());
            };
            match self.protocol.incoming(frame) {
                Incoming::Game(write) => received.push(Received::Game(write)),
                Incoming::Answer(reply) => received.push(Received::Reply(reply)),
                Incoming::Ignore => {}
                Incoming::Malformed => break Err(LinkError::Malformed),
            }
            start = end;
        };
        match result {
            Ok(()) => {
                self.pending.drain(..start);
                Ok(received)
            }
            Err(error) => {
                self.pending.clear();
                Err(error)
            }
        }
    }

    /// One game frame as this connection sends it.
    pub fn send(&self, frame: Vec<u8>) -> Vec<u8> {
        self.protocol.outgoing(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::{open, seal, wrap_game, Envelope};

    fn frame(body: &[u8]) -> Vec<u8> {
        let mut frame = (body.len() as u32).to_le_bytes().to_vec();
        frame.extend_from_slice(body);
        frame
    }

    #[test]
    fn a_plain_frame_split_across_messages_is_delivered_whole() {
        // Arrange
        let mut link = ClientLink::new(Protocol::Plain, 64);
        let game = frame(b"binary-only");

        // Act
        let first = link.receive(&game[..2]).unwrap();
        let second = link.receive(&game[2..7]).unwrap();
        let last = link.receive(&game[7..]).unwrap();

        // Assert
        assert!(first.is_empty() && second.is_empty());
        assert_eq!(last, [Received::Game(game)]);
        assert_eq!(link.pending(), 0);
    }

    #[test]
    fn coalesced_frames_come_out_in_order_and_a_partial_tail_waits() {
        // Arrange
        let mut link = ClientLink::new(Protocol::Plain, 64);
        let (a, b, c) = (frame(b"a"), frame(b"bc"), frame(b"def"));
        let message = [a.as_slice(), b.as_slice(), &c[..5]].concat();

        // Act
        let complete = link.receive(&message).unwrap();
        let tail = link.receive(&c[5..]).unwrap();

        // Assert
        assert_eq!(complete, [Received::Game(a), Received::Game(b)]);
        assert_eq!(tail, [Received::Game(c)]);
    }

    #[test]
    fn engine_frames_are_unwrapped_and_pings_answered() {
        // Arrange
        let mut link = ClientLink::new(Protocol::Engine, 64);
        let write = [frame(b"one"), frame(b"two")].concat();
        let message = [wrap_game(write.clone()), seal(&Envelope::Ping(9))].concat();

        // Act
        let received = link.receive(&message).unwrap();

        // Assert
        assert_eq!(received[0], Received::Game(write));
        let Received::Reply(reply) = &received[1] else {
            panic!("{received:?}");
        };
        assert_eq!(open(reply), Some(Envelope::Pong(9)));
    }

    #[test]
    fn outgoing_frames_are_wrapped_only_on_an_engine_link() {
        // Arrange
        let game = frame(b"login");

        // Act
        let plain = ClientLink::new(Protocol::Plain, 64).send(game.clone());
        let engine = ClientLink::new(Protocol::Engine, 64).send(game.clone());

        // Assert
        assert_eq!(plain, game);
        assert_eq!(open(&engine), Some(Envelope::Game(game)));
    }

    #[test]
    fn a_broken_stream_fails_closed_and_drops_what_was_pending() {
        // Arrange
        let mut empty = ClientLink::new(Protocol::Plain, 64);
        let mut huge = ClientLink::new(Protocol::Plain, 64);
        let mut plain_on_engine = ClientLink::new(Protocol::Engine, 64);

        // Act
        let errors = (
            empty.receive(&0u32.to_le_bytes()),
            huge.receive(&(64 + MAX_OVERHEAD as u32 + 1).to_le_bytes()),
            plain_on_engine.receive(&frame(b"plain")),
        );

        // Assert
        assert_eq!(
            errors,
            (
                Err(LinkError::Empty),
                Err(LinkError::Oversized(64 + MAX_OVERHEAD + 1)),
                Err(LinkError::Malformed),
            )
        );
        assert_eq!(
            (empty.pending(), huge.pending(), plain_on_engine.pending()),
            (0, 0, 0)
        );
    }
}
