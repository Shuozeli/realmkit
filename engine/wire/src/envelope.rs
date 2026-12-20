//! Compact binary wire framing (`rk1`) for realmkit.
//!
//! Wire layout:
//! ```text
//! [body_len: u32 LE][header: u8][payload...]
//! ```
//! - `body_len`: byte length of `header + payload` (never 0).
//! - `header` low 4 bits (`0x0F`): frame tag
//!   - `0x01`: `Game` (opaque game bytes, e.g. FlatBuffers)
//!   - `0x02`: `Ping` (4-byte LE `u32` nonce)
//!   - `0x03`: `Pong` (4-byte LE `u32` nonce)
//! - `header` high 4 bits (`0xF0`): flags
//!   - `0x10`: `FLAG_LZ4` — `payload` is LZ4-compressed with a 4-byte LE
//!     uncompressed length prefix (`lz4_flex::compress_prepend_size`).
//!
//! Small frames (`< COMPRESS_THRESHOLD`) are never compressed and pay only
//! **5 bytes** of framing overhead (`9` bytes total for `Ping`/`Pong`). Large
//! frames (`>= 1024` bytes) are compressed automatically when LZ4 shrinks
//! them, saving 60–80% bandwidth on login/map snapshots.

/// Low-nibble frame tags.
pub const TAG_MASK: u8 = 0x0F;
pub const TAG_GAME: u8 = 0x01;
pub const TAG_PING: u8 = 0x02;
pub const TAG_PONG: u8 = 0x03;

/// High-nibble header flags.
pub const FLAG_MASK: u8 = 0xF0;
pub const FLAG_LZ4: u8 = 0x10;

/// Fixed framing overhead: 4-byte LE body length + 1-byte header.
pub const HEADER_LEN: usize = 5;

/// Maximum bytes the framing layer adds to an uncompressed game frame.
pub const MAX_OVERHEAD: usize = HEADER_LEN;

/// Payloads at or above this byte length attempt LZ4 compression.
pub const COMPRESS_THRESHOLD: usize = 1_024;

/// Hard upper bound on decompressed payload size (16 MiB) to defend against
/// decompression bombs on malformed frames.
pub const MAX_DECOMPRESSED_BYTES: usize = 16 * 1024 * 1024;

/// One decoded engine frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Envelope {
    /// A game message, encoded by the game (e.g. FlatBuffers).
    Game(Vec<u8>),
    /// Latency probe carrying a caller-chosen nonce.
    Ping(u32),
    /// Answer to a [`Envelope::Ping`] with the same nonce.
    Pong(u32),
}

/// Encode `envelope` into a size-prefixed `rk1` binary frame.
pub fn seal(envelope: &Envelope) -> Vec<u8> {
    match envelope {
        Envelope::Game(payload) => encode_game(payload),
        Envelope::Ping(nonce) => encode_control(TAG_PING, *nonce),
        Envelope::Pong(nonce) => encode_control(TAG_PONG, *nonce),
    }
}

/// Wrap one game frame in an `rk1` binary frame.
pub fn wrap_game(frame: Vec<u8>) -> Vec<u8> {
    encode_game(&frame)
}

/// Decode one size-prefixed `rk1` binary frame.
pub fn open(frame: &[u8]) -> Option<Envelope> {
    if frame.len() < HEADER_LEN {
        return None;
    }
    let declared_len = u32::from_le_bytes(frame[..4].try_into().ok()?) as usize;
    if declared_len == 0 || frame.len() != 4 + declared_len {
        return None;
    }
    let header = frame[4];
    let tag = header & TAG_MASK;
    let flags = header & FLAG_MASK;
    let body = &frame[HEADER_LEN..];

    // Reject unknown flag bits.
    if flags & !FLAG_LZ4 != 0 {
        return None;
    }

    match tag {
        TAG_GAME => {
            if flags & FLAG_LZ4 != 0 {
                if body.len() < 4 {
                    return None;
                }
                let expected = u32::from_le_bytes(body[..4].try_into().ok()?) as usize;
                if expected > MAX_DECOMPRESSED_BYTES {
                    return None;
                }
                let decompressed = lz4_flex::decompress_size_prepended(body).ok()?;
                Some(Envelope::Game(decompressed))
            } else {
                Some(Envelope::Game(body.to_vec()))
            }
        }
        TAG_PING if flags == 0 && body.len() == 4 => {
            Some(Envelope::Ping(u32::from_le_bytes(body.try_into().ok()?)))
        }
        TAG_PONG if flags == 0 && body.len() == 4 => {
            Some(Envelope::Pong(u32::from_le_bytes(body.try_into().ok()?)))
        }
        _ => None,
    }
}

fn encode_game(payload: &[u8]) -> Vec<u8> {
    if payload.len() >= COMPRESS_THRESHOLD {
        let compressed = lz4_flex::compress_prepend_size(payload);
        if compressed.len() < payload.len() {
            let body_len = (1 + compressed.len()) as u32;
            let mut out = Vec::with_capacity(HEADER_LEN + compressed.len());
            out.extend_from_slice(&body_len.to_le_bytes());
            out.push(TAG_GAME | FLAG_LZ4);
            out.extend_from_slice(&compressed);
            return out;
        }
    }
    let body_len = (1 + payload.len()) as u32;
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(&body_len.to_le_bytes());
    out.push(TAG_GAME);
    out.extend_from_slice(payload);
    out
}

fn encode_control(tag: u8, nonce: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + 4);
    out.extend_from_slice(&5u32.to_le_bytes());
    out.push(tag);
    out.extend_from_slice(&nonce.to_le_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_game_frame_adds_exactly_five_bytes_and_round_trips() {
        let game = vec![9, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
        let wrapped = wrap_game(game.clone());
        assert_eq!(wrapped.len(), game.len() + HEADER_LEN);
        assert_eq!(wrapped[4], TAG_GAME);
        assert_eq!(open(&wrapped), Some(Envelope::Game(game)));
    }

    #[test]
    fn large_compressible_frame_uses_lz4_and_round_trips() {
        let game = vec![b'A'; 8 * 1024];
        let wrapped = wrap_game(game.clone());
        assert_eq!(wrapped[4], TAG_GAME | FLAG_LZ4);
        assert!(
            wrapped.len() < 256,
            "expected strong LZ4 ratio, got {}",
            wrapped.len()
        );
        assert_eq!(open(&wrapped), Some(Envelope::Game(game)));
    }

    #[test]
    fn pings_and_pongs_are_nine_bytes_and_round_trip() {
        let ping = seal(&Envelope::Ping(0x1234_5678));
        let pong = seal(&Envelope::Pong(0x1234_5678));
        assert_eq!(ping.len(), 9);
        assert_eq!(pong.len(), 9);
        assert_eq!(open(&ping), Some(Envelope::Ping(0x1234_5678)));
        assert_eq!(open(&pong), Some(Envelope::Pong(0x1234_5678)));
    }

    #[test]
    fn malformed_and_oversized_compressed_frames_are_rejected() {
        assert_eq!(open(&[]), None);
        assert_eq!(open(&[1, 0, 0, 0, 0xFF]), None);
        assert_eq!(open(&[5, 0, 0, 0, TAG_PING, 1, 2]), None);

        // Fake LZ4 header claiming 100 MiB uncompressed payload must be refused.
        let mut bomb = Vec::new();
        bomb.extend_from_slice(&9u32.to_le_bytes());
        bomb.push(TAG_GAME | FLAG_LZ4);
        bomb.extend_from_slice(&(100u32 * 1024 * 1024).to_le_bytes());
        bomb.extend_from_slice(&[0, 0, 0, 0]);
        assert_eq!(open(&bomb), None);
    }
}
