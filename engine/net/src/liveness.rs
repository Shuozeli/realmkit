//! The per-connection WebSocket pump and its transport liveness.
//!
//! A player's link can die without a FIN (Wi-Fi drop, sleep, NAT timeout,
//! or a proxy that keeps its upstream open). Without a bound, the pump then
//! waits forever in a socket write once the TCP buffers fill, never reads
//! again, and the session behind it only notices after the 300 s source idle
//! limit. So the pump:
//!
//! * bounds every write with [`write_timeout`]: [`WRITE_TIMEOUT_BASE`] plus
//!   one second per [`WRITE_MIN_BYTES_PER_SEC`] of the frame, so a large
//!   world snapshot over a slow China-Tokyo link still gets through while a
//!   peer that stops reading is dropped instead of blocking the pump;
//! * splits a frame larger than [`WS_MESSAGE_MAX_BYTES`] into several
//!   WebSocket messages (every client reassembles the size-prefixed stream
//!   across messages). A browser only reports a message once it has fully
//!   arrived, so one 2 MB catalogue on a 120 KB/s link used to be 17 s of
//!   apparent silence: the client's liveness rules closed the link mid-frame
//!   and a remembered login or reconnect retried forever (2026-11-23);
//! * sends a WebSocket ping every [`PING_EVERY`] and drops a peer that sent
//!   nothing (no frame, no pong) for [`PEER_SILENCE_LIMIT`]. Browsers,
//!   Electron and tungstenite answer pings in the network stack, so a hidden
//!   tab or a busy client stays connected;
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

/// Time every write gets regardless of size.
pub const WRITE_TIMEOUT_BASE: Duration = Duration::from_secs(30);
/// The slowest link still treated as alive (32 KiB/s).
pub const WRITE_MIN_BYTES_PER_SEC: u64 = 32 * 1024;
/// Upper bound for one write.
pub const WRITE_TIMEOUT_MAX: Duration = Duration::from_secs(600);

/// How long one write of `len` bytes may take before the peer counts as gone.
/// 2026-11-23: a flat 10 s dropped players on slow links right after they
/// entered the world (the entry snapshot takes longer than that to send).
pub fn write_timeout(len: usize) -> Duration {
    let per_size = Duration::from_secs(len as u64 / WRITE_MIN_BYTES_PER_SEC);
    (WRITE_TIMEOUT_BASE + per_size).min(WRITE_TIMEOUT_MAX)
}
/// Largest WebSocket message the server sends; a bigger frame goes out as
/// consecutive messages of this size, so even the slowest link still alive
/// ([`WRITE_MIN_BYTES_PER_SEC`]) delivers one about every second.
pub const WS_MESSAGE_MAX_BYTES: usize = 32 * 1024;

/// The WebSocket messages that carry one outbound frame, in order.
pub fn ws_messages(frame: Vec<u8>) -> impl Iterator<Item = axum::body::Bytes> {
    let frame = axum::body::Bytes::from(frame);
    let len = frame.len().max(1);
    (0..len)
        .step_by(WS_MESSAGE_MAX_BYTES)
        .map(move |start| frame.slice(start..(start + WS_MESSAGE_MAX_BYTES).min(frame.len())))
}

/// Send one outbound frame; false when the peer is gone.
async fn send_frame(socket: &mut WebSocket, frame: Vec<u8>) -> bool {
    for message in ws_messages(frame) {
        if !send_bounded(socket, Message::Binary(message)).await {
            return false;
        }
    }
    true
}
pub const PING_EVERY: Duration = Duration::from_secs(15);
pub const PEER_SILENCE_LIMIT: Duration = Duration::from_secs(45);

/// The pump reads nothing while it writes, so time spent writing is not the
/// peer's silence: a 1.88 MB catalogue taking 57 s on a slow link otherwise
/// dropped a peer whose pongs were simply still unread (2026-11-23). A dead
/// peer is still found: small writes finish at once and earn no credit.
pub fn credit_write_time(last_heard: Instant, started: Instant, finished: Instant) -> Instant {
    (last_heard + finished.saturating_duration_since(started)).min(finished)
}

/// Close code 1012 (Service Restart): the client reconnects quietly.
pub const RESTART_CLOSE_CODE: u16 = 1012;

/// Whether a peer last heard at `last_heard` is gone at `now`.
pub fn peer_silent(last_heard: Instant, now: Instant) -> bool {
    now.saturating_duration_since(last_heard) >= PEER_SILENCE_LIMIT
}

async fn send_bounded(socket: &mut WebSocket, message: Message) -> bool {
    // Only binary frames carry game data; control frames are tiny.
    let len = match &message {
        Message::Binary(bytes) => bytes.len(),
        _ => 0,
    };
    let limit = write_timeout(len);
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

/// Relay queued outbound frames to the socket and inbound binary frames to
/// the session until either side ends, the peer goes silent, or `close`.
pub async fn pump(
    mut socket: WebSocket,
    mut outbound: mpsc::UnboundedReceiver<Vec<u8>>,
    inbound: mpsc::UnboundedSender<Vec<u8>>,
    mut close: oneshot::Receiver<CloseFrame>,
) {
    let mut ping = tokio::time::interval_at(Instant::now() + PING_EVERY, PING_EVERY);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_heard = Instant::now();
    loop {
        tokio::select! {
            // Outbound: send queued messages to the client.
            Some(data) = outbound.recv() => {
                let started = Instant::now();
                if !send_frame(&mut socket, data).await {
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
                        let _ = inbound.send(bytes.to_vec());
                    }
                    Some(Ok(Message::Text(_))) => {
                        tracing::warn!("[ws] rejected forbidden text frame");
                        let _ = send_bounded(
                            &mut socket,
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
                if peer_silent(last_heard, Instant::now()) {
                    tracing::info!(
                        "[ws] peer sent nothing for {} s; closing the link",
                        PEER_SILENCE_LIMIT.as_secs()
                    );
                    break;
                }
                if !send_bounded(&mut socket, Message::Ping(Default::default())).await {
                    break;
                }
            }
            frame = &mut close => {
                // The session ended: deliver what it queued last (a kick
                // reason, for example), then close with its code.
                while let Ok(data) = outbound.try_recv() {
                    if !send_frame(&mut socket, data).await {
                        return;
                    }
                }
                if let Ok(frame) = frame {
                    let _ = send_bounded(&mut socket, Message::Close(Some(frame))).await;
                }
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peer_heard_recently_is_alive() {
        // Arrange
        let now = Instant::now();
        let last_heard = now - (PEER_SILENCE_LIMIT - Duration::from_secs(1));

        // Act
        let silent = peer_silent(last_heard, now);

        // Assert
        assert!(!silent);
    }

    #[test]
    fn a_peer_silent_past_the_limit_is_gone() {
        // Arrange
        let now = Instant::now();
        let last_heard = now - PEER_SILENCE_LIMIT;

        // Act
        let silent = peer_silent(last_heard, now);

        // Assert
        assert!(silent);
    }

    #[test]
    fn a_small_frame_gets_the_base_write_time() {
        // Arrange / Act
        let limit = write_timeout(200);

        // Assert
        assert_eq!(limit, WRITE_TIMEOUT_BASE);
    }

    #[test]
    fn a_large_snapshot_gets_time_for_a_slow_link() {
        // Arrange: a 4 MiB entry snapshot over a 32 KiB/s link takes 128 s.
        let len = 4 * 1024 * 1024;

        // Act
        let limit = write_timeout(len);

        // Assert
        assert_eq!(limit, WRITE_TIMEOUT_BASE + Duration::from_secs(128));
    }

    #[test]
    fn a_huge_frame_is_capped() {
        // Arrange / Act
        let limit = write_timeout(usize::MAX / 2);

        // Assert
        assert_eq!(limit, WRITE_TIMEOUT_MAX);
    }

    #[test]
    fn a_long_write_does_not_count_as_peer_silence() {
        // Arrange: heard at t0, then a 57 s write of the catalogue.
        let t0 = Instant::now();
        let (started, finished) = (t0 + Duration::from_secs(1), t0 + Duration::from_secs(58));

        // Act
        let heard = credit_write_time(t0, started, finished);

        // Assert
        assert!(!peer_silent(heard, finished + Duration::from_secs(15)));
    }

    #[test]
    fn instant_writes_earn_no_credit_for_a_dead_peer() {
        // Arrange: heartbeats written at once to a peer last heard at t0.
        let t0 = Instant::now();
        let mut heard = t0;

        // Act
        for second in 1..=PEER_SILENCE_LIMIT.as_secs() {
            let at = t0 + Duration::from_secs(second);
            heard = credit_write_time(heard, at, at);
        }

        // Assert
        assert!(peer_silent(heard, t0 + PEER_SILENCE_LIMIT));
    }

    #[test]
    fn a_small_frame_is_one_websocket_message() {
        // Arrange
        let frame = vec![7u8; 200];

        // Act
        let messages: Vec<_> = ws_messages(frame.clone()).collect();

        // Assert
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].as_ref(), frame.as_slice());
    }

    #[test]
    fn a_large_frame_is_split_into_bounded_messages_in_order() {
        // Arrange: a 1.88 MB catalogue, the frame that stalled slow links.
        let frame: Vec<u8> = (0..1_882_780u32).map(|i| (i % 251) as u8).collect();

        // Act
        let messages: Vec<_> = ws_messages(frame.clone()).collect();

        // Assert
        assert_eq!(messages.len(), frame.len().div_ceil(WS_MESSAGE_MAX_BYTES));
        assert!(messages
            .iter()
            .all(|m| !m.is_empty() && m.len() <= WS_MESSAGE_MAX_BYTES));
        assert_eq!(messages.concat(), frame);
    }

    #[test]
    fn one_message_arrives_every_second_on_the_slowest_live_link() {
        // Arrange / Act
        let seconds_per_message = WS_MESSAGE_MAX_BYTES as u64 / WRITE_MIN_BYTES_PER_SEC;

        // Assert: well inside the client's 6 s stall display.
        assert!(seconds_per_message <= 1);
    }

    #[test]
    fn pings_are_sent_well_inside_the_silence_limit() {
        // Arrange / Act
        let pings_before_drop = PEER_SILENCE_LIMIT.as_secs() / PING_EVERY.as_secs();

        // Assert: two unanswered pings are tolerated before the drop.
        assert!(pings_before_drop >= 3);
    }
}
