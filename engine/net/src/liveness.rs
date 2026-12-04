//! The per-connection WebSocket pump and its transport liveness.
//!
//! A player's link can die without a FIN (Wi-Fi drop, sleep, NAT timeout,
//! or a proxy that keeps its upstream open). Without a bound, the pump then
//! waits forever in a socket write once the TCP buffers fill, never reads
//! again, and the session behind it only notices at its idle limit. So the
//! pump, within the game's [`Limits`]:
//!
//! * bounds every write with [`Limits::write_timeout`]: a base time plus one
//!   second per [`Limits::write_min_bytes_per_sec`] of the frame, so a large
//!   world snapshot over a slow long-distance link still gets through while
//!   a peer that stops reading is dropped instead of blocking the pump;
//! * splits a frame larger than [`Limits::message_max_bytes`] into several
//!   WebSocket messages (the client reassembles the size-prefixed stream
//!   across messages). A browser only reports a message once it has fully
//!   arrived, so one 2 MB catalogue on a 120 KB/s link used to be 17 s of
//!   apparent silence: the client's liveness rules closed the link mid-frame
//!   and a remembered login or reconnect retried forever (2026-11-23);
//! * sends a WebSocket ping every [`Limits::ping_every`] and drops a peer
//!   that sent nothing (no frame, no pong) for [`Limits::peer_silence_limit`].
//!   Browsers, Electron and tungstenite answer pings in the network stack, so
//!   a hidden tab or a busy client stays connected;
//! * on [`close`], flushes what is queued and sends a close frame, so a kick
//!   reason or the restart notice reaches the client before the socket goes.
//!
//! Dropping the peer closes the inbound channel, and the session then leaves
//! through its normal save path.

use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::StreamExt;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

/// How a link's writes are paced and when its peer counts as gone. Start
/// from [`Limits::DEFAULT`] and override what a game needs:
/// `Limits { ping_every: …, ..Limits::DEFAULT }`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Time every write gets regardless of size.
    pub write_timeout_base: Duration,
    /// The slowest link still treated as alive, in bytes per second.
    pub write_min_bytes_per_sec: u64,
    /// Upper bound for one write.
    pub write_timeout_max: Duration,
    /// Largest WebSocket message sent; a bigger frame goes out as
    /// consecutive messages of this size.
    pub message_max_bytes: usize,
    /// How often the server pings the peer.
    pub ping_every: Duration,
    /// Silence (no frame, no pong) after which the peer counts as gone.
    pub peer_silence_limit: Duration,
}

impl Limits {
    /// Tuned for browsers on slow, long-distance links:
    ///
    /// * writes get 30 s plus a second per 32 KiB, at most 600 s. A flat
    ///   10 s dropped players on slow links right after they entered the
    ///   world, while the entry snapshot was still being sent (2026-11-23);
    /// * messages are at most 32 KiB, so even the slowest live link delivers
    ///   one about every second;
    /// * a ping every 15 s, and a peer silent for 45 s is gone, so two
    ///   unanswered pings are tolerated.
    pub const DEFAULT: Self = Self {
        write_timeout_base: Duration::from_secs(30),
        write_min_bytes_per_sec: 32 * 1024,
        write_timeout_max: Duration::from_secs(600),
        message_max_bytes: 32 * 1024,
        ping_every: Duration::from_secs(15),
        peer_silence_limit: Duration::from_secs(45),
    };

    /// Panics on a limit the pump cannot run with: a zero message size,
    /// link speed or ping interval.
    pub fn assert_valid(&self) {
        assert!(self.message_max_bytes > 0, "message_max_bytes must be > 0");
        assert!(
            self.write_min_bytes_per_sec > 0,
            "write_min_bytes_per_sec must be > 0"
        );
        assert!(!self.ping_every.is_zero(), "ping_every must be > 0");
    }

    /// How long one write of `len` bytes may take before the peer counts as
    /// gone.
    pub fn write_timeout(&self, len: usize) -> Duration {
        let per_size = Duration::from_secs(len as u64 / self.write_min_bytes_per_sec);
        (self.write_timeout_base + per_size).min(self.write_timeout_max)
    }

    /// The WebSocket messages that carry one outbound frame, in order.
    pub fn ws_messages(&self, frame: Vec<u8>) -> impl Iterator<Item = axum::body::Bytes> {
        let max = self.message_max_bytes;
        let frame = axum::body::Bytes::from(frame);
        let len = frame.len().max(1);
        (0..len)
            .step_by(max)
            .map(move |start| frame.slice(start..(start + max).min(frame.len())))
    }

    /// Whether a peer last heard at `last_heard` is gone at `now`.
    pub fn peer_silent(&self, last_heard: Instant, now: Instant) -> bool {
        now.saturating_duration_since(last_heard) >= self.peer_silence_limit
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Send one outbound frame; false when the peer is gone.
async fn send_frame(socket: &mut WebSocket, limits: &Limits, frame: Vec<u8>) -> bool {
    for message in limits.ws_messages(frame) {
        if !send_bounded(socket, limits, Message::Binary(message)).await {
            return false;
        }
    }
    true
}

/// The pump reads nothing while it writes, so time spent writing is not the
/// peer's silence: a 1.88 MB catalogue taking 57 s on a slow link otherwise
/// dropped a peer whose pongs were simply still unread (2026-11-23). A dead
/// peer is still found: small writes finish at once and earn no credit.
pub fn credit_write_time(last_heard: Instant, started: Instant, finished: Instant) -> Instant {
    (last_heard + finished.saturating_duration_since(started)).min(finished)
}

/// Close code 1012 (Service Restart): the client reconnects quietly.
pub const RESTART_CLOSE_CODE: u16 = 1012;

async fn send_bounded(socket: &mut WebSocket, limits: &Limits, message: Message) -> bool {
    // Only binary frames carry game data; control frames are tiny.
    let len = match &message {
        Message::Binary(bytes) => bytes.len(),
        _ => 0,
    };
    let limit = limits.write_timeout(len);
    match tokio::time::timeout(limit, socket.send(message)).await {
        Ok(Ok(())) => true,
        Ok(Err(_)) => false,
        Err(_) => {
            tracing::info!(
                "[ws] peer read nothing for {} s; closing the link",
                limit.as_secs()
            );
            false
        }
    }
}

/// The wire protocol of one connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// No frame from the client yet.
    Undecided,
    /// The game's own frames, as they are.
    Plain,
    /// Every frame inside the engine envelope (`crate::envelope`).
    Engine,
}

/// What an inbound frame means for the pump.
#[derive(Debug, PartialEq, Eq)]
pub enum Incoming {
    /// Hand this game frame to the session.
    Game(Vec<u8>),
    /// Send this engine frame back (the answer to a ping).
    Answer(Vec<u8>),
    /// An engine message the pump does not act on.
    Ignore,
    /// An engine-protocol client sent something that is not an engine
    /// frame: the link closes.
    Malformed,
}

impl Protocol {
    /// Classify an inbound frame; the client's first frame decides the
    /// protocol for the rest of the connection.
    pub fn incoming(&mut self, frame: &[u8]) -> Incoming {
        if *self == Self::Undecided {
            *self = if crate::envelope::is_engine_frame(frame) {
                Self::Engine
            } else {
                Self::Plain
            };
        }
        match self {
            Self::Plain | Self::Undecided => Incoming::Game(frame.to_vec()),
            Self::Engine => match crate::envelope::open(frame) {
                Some(crate::envelope::Envelope::Game(game)) => Incoming::Game(game),
                Some(crate::envelope::Envelope::Ping(nonce)) => Incoming::Answer(
                    crate::envelope::seal(&crate::envelope::Envelope::Pong(nonce)),
                ),
                Some(crate::envelope::Envelope::Pong(_)) => Incoming::Ignore,
                None => Incoming::Malformed,
            },
        }
    }

    /// An outbound game frame as this connection sends it. Before the
    /// client's first frame it goes out plain: the games here only speak
    /// after the client has.
    pub fn outgoing(&self, frame: Vec<u8>) -> Vec<u8> {
        match self {
            Self::Engine => crate::envelope::wrap_game(frame),
            Self::Plain | Self::Undecided => frame,
        }
    }
}

/// Relay queued outbound frames to the socket and inbound binary frames to
/// the session until either side ends, the peer goes silent, or `close`.
pub async fn pump(
    mut socket: WebSocket,
    limits: Limits,
    mut outbound: mpsc::UnboundedReceiver<Vec<u8>>,
    inbound: mpsc::UnboundedSender<Vec<u8>>,
    mut close: oneshot::Receiver<CloseFrame>,
) {
    limits.assert_valid();
    let mut ping = tokio::time::interval_at(Instant::now() + limits.ping_every, limits.ping_every);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_heard = Instant::now();
    // Whether the client speaks the engine envelope (`crate::envelope`),
    // decided by its first frame.
    let mut protocol = Protocol::Undecided;
    loop {
        tokio::select! {
            // Outbound: send queued messages to the client.
            Some(data) = outbound.recv() => {
                let started = Instant::now();
                let data = protocol.outgoing(data);
                if !send_frame(&mut socket, &limits, data).await {
                    break;
                }
                last_heard = credit_write_time(last_heard, started, Instant::now());
            }
            // Inbound: relay binary frames to game logic; every frame,
            // including a pong, proves the peer is alive.
            message = socket.next() => {
                last_heard = Instant::now();
                match message {
                    Some(Ok(Message::Binary(bytes))) => {
                        match protocol.incoming(&bytes) {
                            Incoming::Game(frame) => {
                                let _ = inbound.send(frame);
                            }
                            Incoming::Answer(reply) => {
                                if !send_frame(&mut socket, &limits, reply).await {
                                    break;
                                }
                            }
                            Incoming::Ignore => {}
                            Incoming::Malformed => {
                                tracing::warn!("[ws] rejected a malformed engine frame");
                                let _ = send_bounded(
                                    &mut socket,
                                    &limits,
                                    Message::Close(Some(CloseFrame {
                                        code: 1003,
                                        reason: "malformed engine frame".into(),
                                    })),
                                )
                                .await;
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Text(_))) => {
                        tracing::warn!("[ws] rejected forbidden text frame");
                        let _ = send_bounded(
                            &mut socket,
                            &limits,
                            Message::Close(Some(CloseFrame {
                                code: 1003,
                                reason: "binary FlatBuffers required".into(),
                            })),
                        )
                        .await;
                        break;
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => {}
                }
            }
            _ = ping.tick() => {
                if limits.peer_silent(last_heard, Instant::now()) {
                    tracing::info!(
                        "[ws] peer sent nothing for {} s; closing the link",
                        limits.peer_silence_limit.as_secs()
                    );
                    break;
                }
                if !send_bounded(&mut socket, &limits, Message::Ping(Default::default())).await {
                    break;
                }
            }
            frame = &mut close => {
                // The session ended: deliver what it queued last (a kick
                // reason, for example), then close with its code.
                while let Ok(data) = outbound.try_recv() {
                    let data = protocol.outgoing(data);
                    if !send_frame(&mut socket, &limits, data).await {
                        return;
                    }
                }
                if let Ok(frame) = frame {
                    let _ = send_bounded(&mut socket, &limits, Message::Close(Some(frame))).await;
                }
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: Limits = Limits::DEFAULT;

    #[test]
    fn a_peer_heard_recently_is_alive() {
        // Arrange
        let now = Instant::now();
        let last_heard = now - (LIMITS.peer_silence_limit - Duration::from_secs(1));

        // Act
        let silent = LIMITS.peer_silent(last_heard, now);

        // Assert
        assert!(!silent);
    }

    #[test]
    fn a_peer_silent_past_the_limit_is_gone() {
        // Arrange
        let now = Instant::now();
        let last_heard = now - LIMITS.peer_silence_limit;

        // Act
        let silent = LIMITS.peer_silent(last_heard, now);

        // Assert
        assert!(silent);
    }

    #[test]
    fn a_small_frame_gets_the_base_write_time() {
        // Arrange / Act
        let limit = LIMITS.write_timeout(200);

        // Assert
        assert_eq!(limit, LIMITS.write_timeout_base);
    }

    #[test]
    fn a_large_snapshot_gets_time_for_a_slow_link() {
        // Arrange: a 4 MiB entry snapshot over a 32 KiB/s link takes 128 s.
        let len = 4 * 1024 * 1024;

        // Act
        let limit = LIMITS.write_timeout(len);

        // Assert
        assert_eq!(limit, LIMITS.write_timeout_base + Duration::from_secs(128));
    }

    #[test]
    fn a_huge_frame_is_capped() {
        // Arrange / Act
        let limit = LIMITS.write_timeout(usize::MAX / 2);

        // Assert
        assert_eq!(limit, LIMITS.write_timeout_max);
    }

    #[test]
    fn a_long_write_does_not_count_as_peer_silence() {
        // Arrange: heard at t0, then a 57 s write of the catalogue.
        let t0 = Instant::now();
        let (started, finished) = (t0 + Duration::from_secs(1), t0 + Duration::from_secs(58));

        // Act
        let heard = credit_write_time(t0, started, finished);

        // Assert
        assert!(!LIMITS.peer_silent(heard, finished + Duration::from_secs(15)));
    }

    #[test]
    fn instant_writes_earn_no_credit_for_a_dead_peer() {
        // Arrange: heartbeats written at once to a peer last heard at t0.
        let t0 = Instant::now();
        let mut heard = t0;

        // Act
        for second in 1..=LIMITS.peer_silence_limit.as_secs() {
            let at = t0 + Duration::from_secs(second);
            heard = credit_write_time(heard, at, at);
        }

        // Assert
        assert!(LIMITS.peer_silent(heard, t0 + LIMITS.peer_silence_limit));
    }

    #[test]
    fn a_small_frame_is_one_websocket_message() {
        // Arrange
        let frame = vec![7u8; 200];

        // Act
        let messages: Vec<_> = LIMITS.ws_messages(frame.clone()).collect();

        // Assert
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].as_ref(), frame.as_slice());
    }

    #[test]
    fn a_large_frame_is_split_into_bounded_messages_in_order() {
        // Arrange: a 1.88 MB catalogue, the frame that stalled slow links.
        let frame: Vec<u8> = (0..1_882_780u32).map(|i| (i % 251) as u8).collect();

        // Act
        let messages: Vec<_> = LIMITS.ws_messages(frame.clone()).collect();

        // Assert
        assert_eq!(
            messages.len(),
            frame.len().div_ceil(LIMITS.message_max_bytes)
        );
        assert!(messages
            .iter()
            .all(|m| !m.is_empty() && m.len() <= LIMITS.message_max_bytes));
        assert_eq!(messages.concat(), frame);
    }

    #[test]
    fn a_game_sets_its_own_message_size() {
        // Arrange
        let limits = Limits {
            message_max_bytes: 100,
            ..Limits::DEFAULT
        };
        let frame = vec![1u8; 250];

        // Act
        let sizes: Vec<usize> = limits.ws_messages(frame).map(|m| m.len()).collect();

        // Assert
        assert_eq!(sizes, [100, 100, 50]);
    }

    #[test]
    fn a_game_sets_its_own_silence_limit() {
        // Arrange
        let limits = Limits {
            peer_silence_limit: Duration::from_secs(10),
            ..Limits::DEFAULT
        };
        let now = Instant::now();

        // Act
        let silent = limits.peer_silent(now - Duration::from_secs(10), now);

        // Assert: the default limit is 45 s.
        assert!(silent);
    }

    #[test]
    #[should_panic(expected = "message_max_bytes")]
    fn a_zero_message_size_is_rejected() {
        // Arrange
        let limits = Limits {
            message_max_bytes: 0,
            ..Limits::DEFAULT
        };

        // Act
        limits.assert_valid();
    }

    #[test]
    fn a_plain_first_frame_keeps_the_connection_plain() {
        // Arrange
        let mut protocol = Protocol::Undecided;
        let game = vec![8, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0];

        // Act
        let incoming = protocol.incoming(&game);
        let outgoing = protocol.outgoing(vec![1, 2, 3]);

        // Assert
        assert_eq!(incoming, Incoming::Game(game));
        assert_eq!(protocol, Protocol::Plain);
        assert_eq!(outgoing, [1, 2, 3]);
    }

    #[test]
    fn an_engine_client_gets_game_frames_unwrapped_and_wrapped() {
        // Arrange
        let mut protocol = Protocol::Undecided;
        let sealed = crate::envelope::wrap_game(vec![5, 6, 7]);

        // Act
        let incoming = protocol.incoming(&sealed);
        let outgoing = protocol.outgoing(vec![1, 2, 3]);

        // Assert
        assert_eq!(incoming, Incoming::Game(vec![5, 6, 7]));
        assert_eq!(protocol, Protocol::Engine);
        assert_eq!(
            crate::envelope::open(&outgoing),
            Some(crate::envelope::Envelope::Game(vec![1, 2, 3]))
        );
    }

    #[test]
    fn the_engine_answers_an_engine_ping_itself() {
        // Arrange
        let mut protocol = Protocol::Engine;

        // Act
        let incoming =
            protocol.incoming(&crate::envelope::seal(&crate::envelope::Envelope::Ping(42)));

        // Assert
        let Incoming::Answer(reply) = incoming else {
            panic!("{incoming:?}");
        };
        assert_eq!(
            crate::envelope::open(&reply),
            Some(crate::envelope::Envelope::Pong(42))
        );
    }

    #[test]
    fn a_plain_frame_after_an_engine_first_frame_is_malformed() {
        // Arrange
        let mut protocol = Protocol::Engine;

        // Act
        let incoming = protocol.incoming(&[8, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0]);

        // Assert
        assert_eq!(incoming, Incoming::Malformed);
    }

    #[test]
    fn the_defaults_deliver_a_message_every_second_on_the_slowest_live_link() {
        // Arrange / Act
        let seconds_per_message = LIMITS.message_max_bytes as u64 / LIMITS.write_min_bytes_per_sec;

        // Assert: well inside the client's 6 s stall display.
        assert!(seconds_per_message <= 1);
    }

    #[test]
    fn the_defaults_ping_well_inside_the_silence_limit() {
        // Arrange / Act
        let pings_before_drop = LIMITS.peer_silence_limit.as_secs() / LIMITS.ping_every.as_secs();

        // Assert: two unanswered pings are tolerated before the drop.
        assert!(pings_before_drop >= 3);
    }
}
