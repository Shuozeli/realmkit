//! One client WebSocket as frame streams.
//!
//! [`open`] starts the link's I/O pump (with the liveness rules of
//! [`crate::liveness`]) and returns a [`FrameWriter`] and a [`FrameReader`]
//! for the session, plus the [`Link`] the connection handler keeps to close
//! the socket politely when the session ends. Every `write` on the writer
//! is one frame, sent as one binary WebSocket message after the optional
//! per-frame transform (a game uses it to localize each frame for its
//! recipient). The reader yields the inbound bytes in order.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, WebSocket};
use tokio::sync::{mpsc, oneshot, Notify};

use crate::liveness::Limits;

/// Rewrites one outbound frame before it is sent.
pub type FrameTransform = Arc<dyn Fn(Vec<u8>) -> Vec<u8> + Send + Sync>;

/// What a connection does with a client that does not speak the engine
/// envelope (`engine_wire::protocol::Protocol::Plain`): an older client
/// that predates it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum PlainLinks {
    /// Serve it in the game's own frames.
    #[default]
    Serve,
    /// Answer its first frame with this one, in the game's own format (a
    /// notice the old client can show, such as "please update"), and close
    /// the link: the game no longer serves clients that old.
    Refuse(Vec<u8>),
}

/// Aborts the wrapped task when dropped, also during a panic unwind.
pub struct AbortOnDrop(pub tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Outbound frames of one connection. Each `write` (or [`Self::send_bytes`])
/// enqueues one frame onto the connection's bounded outbound channel.
pub struct FrameWriter {
    tx: mpsc::Sender<Bytes>,
    slow_peer: Arc<Notify>,
    transform: Option<FrameTransform>,
}

impl FrameWriter {
    /// Enqueue a pre-encoded [`Bytes`] frame with zero copy when no per-frame
    /// transform is installed. Returns `false` if the link is closed or the
    /// bounded queue is full (in which case the pump is signaled to drop the
    /// slow peer).
    pub fn send_bytes(&self, frame: Bytes) -> bool {
        let frame = match &self.transform {
            Some(transform) => Bytes::from(transform(frame.to_vec())),
            None => frame,
        };
        match self.tx.try_send(frame) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.slow_peer.notify_one();
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }
}

impl tokio::io::AsyncWrite for FrameWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let _ = self.send_bytes(Bytes::copy_from_slice(buf));
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Inbound bytes of one connection, message after message.
pub struct FrameReader {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
    buf: Vec<u8>,
}

impl FrameReader {
    /// The inbound messages themselves, one per client WebSocket message,
    /// for a game whose frames are whole messages.
    pub fn into_messages(self) -> mpsc::UnboundedReceiver<Vec<u8>> {
        self.rx
    }
}

impl tokio::io::AsyncRead for FrameReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        read_buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // Drain what is left of the previous message first.
        if !self.buf.is_empty() {
            let n = read_buf.remaining().min(self.buf.len());
            read_buf.put_slice(&self.buf[..n]);
            self.buf.drain(..n);
            return Poll::Ready(Ok(()));
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(data)) => {
                let n = read_buf.remaining().min(data.len());
                read_buf.put_slice(&data[..n]);
                if n < data.len() {
                    self.buf.extend_from_slice(&data[n..]);
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(None) => Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "channel closed",
            ))),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// The socket side of a connection, kept by the connection handler.
pub struct Link {
    close: oneshot::Sender<CloseFrame>,
    pump: AbortOnDrop,
}

impl Link {
    /// Close politely: let the pump send the frames still queued (a kick
    /// reason, for example) and a close frame, then stop it. A restart
    /// closes with [`crate::liveness::RESTART_CLOSE_CODE`] so the client
    /// reconnects quietly; otherwise with a normal 1000 close.
    pub async fn close(self, restarting: bool) {
        let frame = if restarting {
            CloseFrame {
                code: crate::liveness::RESTART_CLOSE_CODE,
                reason: "restarting".into(),
            }
        } else {
            CloseFrame {
                code: 1000,
                reason: "".into(),
            }
        };
        let Link { close, mut pump } = self;
        if close.send(frame).is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(1), &mut pump.0).await;
        }
    }
}

/// Start the I/O pump of `socket` within the game's `limits`. The pump task
/// is aborted when the returned [`Link`] is dropped, so the socket never
/// outlives its session. Panics on limits the pump cannot run with
/// ([`Limits::assert_valid`]).
pub fn open(
    socket: WebSocket,
    limits: Limits,
    transform: Option<FrameTransform>,
    plain: PlainLinks,
) -> (FrameWriter, FrameReader, Link) {
    limits.assert_valid();
    let (send_tx, send_rx) = mpsc::channel::<Bytes>(limits.max_outbound_frames);
    let (recv_tx, recv_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let (close_tx, close_rx) = oneshot::channel::<CloseFrame>();
    let slow_peer = Arc::new(Notify::new());
    let pump = AbortOnDrop(tokio::spawn({
        let slow_peer = Arc::clone(&slow_peer);
        async move {
            crate::liveness::pump(socket, limits, plain, send_rx, recv_tx, close_rx, slow_peer)
                .await;
        }
    }));
    (
        FrameWriter {
            tx: send_tx,
            slow_peer,
            transform,
        },
        FrameReader {
            rx: recv_rx,
            buf: Vec::new(),
        },
        Link {
            close: close_tx,
            pump,
        },
    )
}

/// The message of a failed task: its panic payload, or the join error.
pub fn panic_message(error: tokio::task::JoinError) -> String {
    if !error.is_panic() {
        return error.to_string();
    }
    let payload = error.into_panic();
    payload
        .downcast_ref::<&str>()
        .map(|text| (*text).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn each_write_becomes_one_transformed_frame() {
        // Arrange
        let (tx, mut rx) = mpsc::channel(8);
        let mut writer = FrameWriter {
            tx,
            slow_peer: Arc::new(Notify::new()),
            transform: Some(Arc::new(|mut frame: Vec<u8>| {
                frame.push(b'!');
                frame
            })),
        };

        // Act
        writer.write_all(b"one").await.unwrap();
        writer.write_all(b"two").await.unwrap();

        // Assert
        assert_eq!(rx.recv().await.unwrap().as_ref(), b"one!");
        assert_eq!(rx.recv().await.unwrap().as_ref(), b"two!");
    }

    #[tokio::test]
    async fn full_outbound_queue_signals_slow_peer_instead_of_growing_unbounded() {
        let (tx, _rx) = mpsc::channel(2);
        let slow_peer = Arc::new(Notify::new());
        let writer = FrameWriter {
            tx,
            slow_peer: Arc::clone(&slow_peer),
            transform: None,
        };
        assert!(writer.send_bytes(Bytes::from_static(b"a")));
        assert!(writer.send_bytes(Bytes::from_static(b"b")));
        // 3rd frame overflows the 2-frame bound and notifies the pump.
        assert!(!writer.send_bytes(Bytes::from_static(b"c")));
        slow_peer.notified().await;
    }

    #[tokio::test]
    async fn the_reader_yields_inbound_messages_in_order_and_ends_when_closed() {
        // Arrange
        let (tx, rx) = mpsc::unbounded_channel();
        let mut reader = FrameReader {
            rx,
            buf: Vec::new(),
        };
        tx.send(b"abc".to_vec()).unwrap();
        tx.send(b"de".to_vec()).unwrap();
        drop(tx);
        let mut first = [0u8; 2];

        // Act
        reader.read_exact(&mut first).await.unwrap();
        let mut rest = Vec::new();
        let ended = reader.read_to_end(&mut rest).await;

        // Assert
        assert_eq!(&first, b"ab");
        assert_eq!(rest, b"cde");
        assert_eq!(ended.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn a_panicking_task_reports_its_message() {
        // Arrange
        let task = tokio::spawn(async { panic!("session exploded") });

        // Act
        let message = panic_message(task.await.unwrap_err());

        // Assert
        assert_eq!(message, "session exploded");
    }
}
