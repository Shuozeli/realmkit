//! A game's WebSocket endpoint: everything between the HTTP upgrade request
//! and the closed socket that is the same for every game.
//!
//! [`route`] answers the upgrade request. It asks the game whether to admit
//! the connection ([`Endpoint::admit`]), caps the inbound message size,
//! opens the link ([`crate::connection::open`]) with the game's limits and
//! frame transform ([`Endpoint::open`]), and runs the game's connection
//! ([`Endpoint::run`]) on its own task so a panic there is contained and
//! logged instead of leaving the socket half open. When that task ends the
//! game says whether the server is restarting ([`Endpoint::finish`]), and
//! the link closes politely: queued frames go out, then a close frame, with
//! the restart code when restarting.
//!
//! The route agrees to the engine envelope's subprotocol
//! ([`engine_wire::protocol::SUBPROTOCOL`]) when a client offers it.

use std::future::Future;
use std::sync::{Arc, OnceLock};

use axum::extract::ws::{WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, MethodRouter};

use crate::connection::{FrameReader, FrameTransform, FrameWriter};
use crate::liveness::Limits;

/// Why an upgrade request was refused.
#[derive(Debug, Clone)]
pub struct Refusal {
    pub status: StatusCode,
    pub reason: &'static str,
}

impl Refusal {
    pub const fn new(status: StatusCode, reason: &'static str) -> Self {
        Self { status, reason }
    }
}

/// How a new connection's link is set up.
pub struct LinkSetup<C> {
    pub limits: Limits,
    /// Applied to every outbound frame (for example per-recipient
    /// localization).
    pub transform: Option<FrameTransform>,
    /// Whether clients without the engine envelope are still served
    /// (retiring older clients: [`crate::connection::PlainLinks::Refuse`]).
    pub plain: crate::connection::PlainLinks,
    /// The game's own per-connection state, handed to [`Endpoint::run`]
    /// and [`Endpoint::finish`].
    pub context: C,
}

/// An admitted connection's link, as the game's [`Endpoint::run`] gets it.
pub struct Accepted {
    pub send: FrameWriter,
    pub recv: FrameReader,
    /// The task running [`Endpoint::run`], set right after it is spawned (a
    /// takeover may need to abort it).
    pub task: Arc<OnceLock<tokio::task::AbortHandle>>,
}

/// What a game supplies to its WebSocket endpoint.
pub trait Endpoint: Send + Sync + 'static {
    /// Held from admission until the connection ends, also through a
    /// pending upgrade (for example a guard that keeps a shutdown waiting).
    type Ticket: Send + 'static;
    /// The game's per-connection state ([`LinkSetup::context`]).
    type Context: Clone + Send + 'static;

    /// Admit or refuse an upgrade request.
    fn admit(
        &self,
        headers: &HeaderMap,
    ) -> impl Future<Output = Result<Self::Ticket, Refusal>> + Send;

    /// Set up the link of an admitted connection.
    fn open(&self) -> impl Future<Output = LinkSetup<Self::Context>> + Send;

    /// Run the connection until it ends.
    fn run(
        &self,
        ticket: Self::Ticket,
        context: Self::Context,
        link: Accepted,
    ) -> impl Future<Output = ()> + Send;

    /// The connection's task ended; whether the server is restarting (the
    /// close then carries the restart code).
    fn finish(&self, context: Self::Context) -> impl Future<Output = bool> + Send;
}

/// The upgrade route of `endpoint`. Inbound WebSocket messages and frames
/// are capped at `max_message_bytes`.
pub fn route<E: Endpoint, S: Clone + Send + Sync + 'static>(
    endpoint: Arc<E>,
    max_message_bytes: usize,
) -> MethodRouter<S> {
    get(move |headers: HeaderMap, upgrade: WebSocketUpgrade| {
        let endpoint = Arc::clone(&endpoint);
        async move { answer(endpoint, max_message_bytes, &headers, upgrade).await }
    })
}

async fn answer<E: Endpoint>(
    endpoint: Arc<E>,
    max_message_bytes: usize,
    headers: &HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    let ticket = match endpoint.admit(headers).await {
        Ok(ticket) => ticket,
        Err(refusal) => return (refusal.status, refusal.reason).into_response(),
    };
    // The ticket lives in the upgrade callback: through a pending upgrade,
    // and dropped with the callback when the upgrade fails.
    upgrade
        .protocols(engine_wire::protocol::SUBPROTOCOLS.iter().copied())
        .max_message_size(max_message_bytes)
        .max_frame_size(max_message_bytes)
        .on_failed_upgrade(|error| tracing::warn!(%error, "WebSocket upgrade failed"))
        .on_upgrade(move |socket| serve(endpoint, ticket, socket))
        .into_response()
}

async fn serve<E: Endpoint>(endpoint: Arc<E>, ticket: E::Ticket, socket: WebSocket) {
    let setup = endpoint.open().await;
    let (send, recv, link) =
        crate::connection::open(socket, setup.limits, setup.transform, setup.plain);
    let context = setup.context;
    let slot = Arc::new(OnceLock::new());
    let task = tokio::spawn({
        let endpoint = Arc::clone(&endpoint);
        let context = context.clone();
        let task = Arc::clone(&slot);
        async move {
            endpoint
                .run(ticket, context, Accepted { send, recv, task })
                .await
        }
    });
    let _ = slot.set(task.abort_handle());
    if let Err(error) = task.await {
        tracing::error!(
            "connection task failed: {}",
            crate::connection::panic_message(error)
        );
    }
    let restarting = endpoint.finish(context).await;
    link.close(restarting).await;
}
