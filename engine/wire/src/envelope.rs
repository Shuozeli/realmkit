//! The engine's wire envelope (`schema/engine.fbs`).
//!
//! A client that speaks the engine protocol sends every frame as a
//! size-prefixed `engine.wire.Frame` with the file identifier "ENG1"; the
//! game's own messages travel inside as opaque bytes. A server's connection
//! pump (`engine_net::liveness::pump`) recognises such a client by its first
//! frame,
//! unwraps what it sends, answers engine messages itself (the latency
//! probe) and wraps every frame the game writes. A client whose first frame
//! is a plain game frame keeps the plain protocol for the whole connection,
//! so existing clients are unaffected.

use flatbuffers::FlatBufferBuilder;

#[allow(
    clippy::all,
    unused_imports,
    dead_code,
    non_camel_case_types,
    non_snake_case
)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/engine_generated.rs"));
}

use generated::engine::wire as w;

/// The file identifier of an engine frame.
pub const IDENTIFIER: &str = "ENG1";

/// The most bytes the envelope adds to a game frame; a reader that caps a
/// game frame's size allows this much more for an engine frame.
pub const MAX_OVERHEAD: usize = 64;

/// One decoded engine frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Envelope {
    /// A game message, still encoded the game's way.
    Game(Vec<u8>),
    Ping(u32),
    Pong(u32),
}

/// Whether `frame` is an engine frame (size-prefixed, identifier "ENG1").
pub fn is_engine_frame(frame: &[u8]) -> bool {
    frame.len() >= 12 && flatbuffers::buffer_has_identifier(frame, IDENTIFIER, true)
}

/// Decode an engine frame; `None` for anything else (a plain game frame, a
/// malformed or empty envelope).
pub fn open(frame: &[u8]) -> Option<Envelope> {
    if !is_engine_frame(frame) {
        return None;
    }
    let root = flatbuffers::size_prefixed_root::<w::Frame>(frame).ok()?;
    match root.message_type() {
        w::Message::GameMessage => {
            let message = root.message_as_game_message()?;
            Some(Envelope::Game(message.payload()?.bytes().to_vec()))
        }
        w::Message::Ping => Some(Envelope::Ping(root.message_as_ping()?.nonce())),
        w::Message::Pong => Some(Envelope::Pong(root.message_as_pong()?.nonce())),
        _ => None,
    }
}

/// Encode `envelope` as an engine frame.
pub fn seal(envelope: &Envelope) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::with_capacity(match envelope {
        Envelope::Game(payload) => payload.len() + 64,
        Envelope::Ping(_) | Envelope::Pong(_) => 48,
    });
    let (message_type, message) = match envelope {
        Envelope::Game(payload) => {
            let payload = builder.create_vector(payload);
            let message = w::GameMessage::create(
                &mut builder,
                &w::GameMessageArgs {
                    payload: Some(payload),
                },
            );
            (w::Message::GameMessage, message.as_union_value())
        }
        Envelope::Ping(nonce) => {
            let message = w::Ping::create(&mut builder, &w::PingArgs { nonce: *nonce });
            (w::Message::Ping, message.as_union_value())
        }
        Envelope::Pong(nonce) => {
            let message = w::Pong::create(&mut builder, &w::PongArgs { nonce: *nonce });
            (w::Message::Pong, message.as_union_value())
        }
    };
    let frame = w::Frame::create(
        &mut builder,
        &w::FrameArgs {
            message_type,
            message: Some(message),
        },
    );
    builder.finish_size_prefixed(frame, Some(IDENTIFIER));
    builder.finished_data().to_vec()
}

/// Wrap one game frame for an engine-protocol (`eng1`) client.
pub fn wrap_game(frame: Vec<u8>) -> Vec<u8> {
    seal(&Envelope::Game(frame))
}

// ── Compact binary v2 framing (`eng2`) ───────────────────────────────────────
//
// Wire layout: `[body_len: u32 LE][tag: u8][body...]`
// - `TAG_GAME (0x01)`: raw game payload bytes (`5 + payload.len()` total,
//   vs ~48-64 bytes + FlatBufferBuilder allocation in `eng1`).
// - `TAG_PING (0x02)`: 4-byte LE `u32` nonce (`9` bytes total).
// - `TAG_PONG (0x03)`: 4-byte LE `u32` nonce (`9` bytes total).

pub const TAG_GAME: u8 = 0x01;
pub const TAG_PING: u8 = 0x02;
pub const TAG_PONG: u8 = 0x03;
pub const V2_HEADER_LEN: usize = 5;

/// Encode `envelope` in the compact `eng2` binary wire format (single allocation).
pub fn seal_v2(envelope: &Envelope) -> Vec<u8> {
    match envelope {
        Envelope::Game(payload) => wrap_game_v2(payload),
        Envelope::Ping(nonce) => {
            let mut out = Vec::with_capacity(V2_HEADER_LEN + 4);
            out.extend_from_slice(&5u32.to_le_bytes());
            out.push(TAG_PING);
            out.extend_from_slice(&nonce.to_le_bytes());
            out
        }
        Envelope::Pong(nonce) => {
            let mut out = Vec::with_capacity(V2_HEADER_LEN + 4);
            out.extend_from_slice(&5u32.to_le_bytes());
            out.push(TAG_PONG);
            out.extend_from_slice(&nonce.to_le_bytes());
            out
        }
    }
}

/// Wrap one game frame in the compact `eng2` binary format (`5` bytes overhead).
pub fn wrap_game_v2(frame: &[u8]) -> Vec<u8> {
    let body_len = (1 + frame.len()) as u32;
    let mut out = Vec::with_capacity(V2_HEADER_LEN + frame.len());
    out.extend_from_slice(&body_len.to_le_bytes());
    out.push(TAG_GAME);
    out.extend_from_slice(frame);
    out
}

/// Decode one compact `eng2` binary frame.
pub fn open_v2(frame: &[u8]) -> Option<Envelope> {
    if frame.len() < V2_HEADER_LEN {
        return None;
    }
    let declared_len = u32::from_le_bytes(frame[..4].try_into().ok()?) as usize;
    if declared_len == 0 || frame.len() != 4 + declared_len {
        return None;
    }
    let tag = frame[4];
    let body = &frame[V2_HEADER_LEN..];
    match tag {
        TAG_GAME => Some(Envelope::Game(body.to_vec())),
        TAG_PING if body.len() == 4 => {
            Some(Envelope::Ping(u32::from_le_bytes(body.try_into().ok()?)))
        }
        TAG_PONG if body.len() == 4 => {
            Some(Envelope::Pong(u32::from_le_bytes(body.try_into().ok()?)))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_game_message_round_trips() {
        // Arrange
        let game = vec![9, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9];

        // Act
        let opened = open(&wrap_game(game.clone()));

        // Assert
        assert_eq!(opened, Some(Envelope::Game(game)));
    }

    #[test]
    fn v2_compact_framing_adds_five_bytes_and_round_trips() {
        let game = vec![9, 0, 0, 0, 1, 2, 3, 4, 5];
        let wrapped = wrap_game_v2(&game);
        assert_eq!(wrapped.len(), game.len() + V2_HEADER_LEN);
        assert_eq!(open_v2(&wrapped), Some(Envelope::Game(game)));

        let ping = seal_v2(&Envelope::Ping(42));
        assert_eq!(ping.len(), 9);
        assert_eq!(open_v2(&ping), Some(Envelope::Ping(42)));

        let pong = seal_v2(&Envelope::Pong(99));
        assert_eq!(pong.len(), 9);
        assert_eq!(open_v2(&pong), Some(Envelope::Pong(99)));

        // Malformed frames are rejected.
        assert_eq!(open_v2(&[]), None);
        assert_eq!(open_v2(&[1, 0, 0, 0, 0xFF]), None);
        assert_eq!(open_v2(&[5, 0, 0, 0, TAG_PING, 1, 2]), None);
    }

    #[test]
    fn pings_and_pongs_round_trip() {
        // Arrange / Act
        let ping = open(&seal(&Envelope::Ping(7)));
        let pong = open(&seal(&Envelope::Pong(8)));

        // Assert
        assert_eq!(
            (ping, pong),
            (Some(Envelope::Ping(7)), Some(Envelope::Pong(8)))
        );
    }

    #[test]
    fn an_engine_frame_is_size_prefixed_with_its_identifier() {
        // Arrange
        let frame = seal(&Envelope::Ping(1));

        // Act
        let prefix = u32::from_le_bytes(frame[..4].try_into().unwrap()) as usize;

        // Assert
        assert_eq!(prefix + 4, frame.len());
        assert_eq!(&frame[8..12], IDENTIFIER.as_bytes());
        assert!(is_engine_frame(&frame));
    }

    #[test]
    fn a_plain_game_frame_is_not_an_engine_frame() {
        // Arrange: a size-prefixed buffer without the identifier.
        let mut plain = 8u32.to_le_bytes().to_vec();
        plain.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0]);

        // Act
        let opened = open(&plain);

        // Assert
        assert!(!is_engine_frame(&plain));
        assert_eq!(opened, None);
    }

    #[test]
    fn the_envelope_adds_at_most_max_overhead_bytes() {
        // Arrange
        let sizes = (0..80).chain([1 << 10, (1 << 20) + 3]);

        // Act
        let largest = sizes
            .map(|size| wrap_game(vec![7; size]).len() - size)
            .max()
            .unwrap();

        // Assert
        assert!(largest <= MAX_OVERHEAD, "{largest}");
    }

    #[test]
    fn a_truncated_engine_frame_is_rejected() {
        // Arrange
        let mut frame = wrap_game(vec![1, 2, 3, 4]);
        frame.truncate(14);

        // Act
        let opened = open(&frame);

        // Assert
        assert_eq!(opened, None);
    }
}
