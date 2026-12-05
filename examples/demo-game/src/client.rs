//! demo-grid's client, built on the engine's client half: it speaks the
//! engine envelope (`engine_wire::link::ClientLink`), sends a command only in
//! a phase that takes it (`engine_client::phase`), and when the connection
//! drops it reconnects with backoff (`engine_client::reconnect`) and logs in
//! again with the name and password it was given.

use std::collections::VecDeque;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use engine_client::phase::{CommandPhase, PhaseGate};
use engine_client::reconnect::{Backoff, Reconnect};
use engine_wire::link::{ClientLink, Received};
use engine_wire::protocol::{Protocol, SUBPROTOCOL};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

use crate::protocol::{C2s, S2c};

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The largest demo frame the client accepts.
const MAX_BODY: usize = 64 * 1024;

/// How often a reconnect may fail before the client gives up.
const MAX_FAILED_ATTEMPTS: u32 = 20;

/// The phase a demo command belongs to, as the server's command table
/// has it.
pub fn command_phase(command: &C2s) -> CommandPhase {
    match command {
        C2s::Login { .. } => CommandPhase::Login,
        C2s::Say { .. } | C2s::Move { .. } | C2s::Attack { .. } | C2s::Quit => {
            CommandPhase::InWorld
        }
    }
}

/// Why a command was not sent.
#[derive(Debug, PartialEq, Eq)]
pub enum SendError {
    /// The connection is not in a phase that takes the command.
    OutOfPhase,
    /// The link failed; the next [`DemoClient::next`] reconnects.
    Link(String),
}

pub struct DemoClient {
    url: String,
    name: String,
    password: String,
    socket: Option<Socket>,
    link: ClientLink,
    gate: PhaseGate,
    reconnect: Reconnect,
    ready: VecDeque<S2c>,
}

impl DemoClient {
    /// A client for `url` that plays `name`; not connected yet.
    pub fn new(url: &str, name: &str, password: &str, backoff: Backoff) -> Self {
        Self {
            url: url.to_owned(),
            name: name.to_owned(),
            password: password.to_owned(),
            socket: None,
            link: ClientLink::new(Protocol::Engine, MAX_BODY),
            gate: PhaseGate::new(),
            reconnect: Reconnect::new(backoff),
            ready: VecDeque::new(),
        }
    }

    pub fn gate(&self) -> &PhaseGate {
        &self.gate
    }

    /// Connect and log in; the reply is the position the player starts at.
    pub async fn log_in(&mut self) -> Result<(i32, i32)> {
        let mut request = self.url.as_str().into_client_request()?;
        request
            .headers_mut()
            .insert("Sec-WebSocket-Protocol", SUBPROTOCOL.parse()?);
        let (socket, response) = tokio_tungstenite::connect_async(request)
            .await
            .context("connect")?;
        let selected = response
            .headers()
            .get("Sec-WebSocket-Protocol")
            .map(|value| value.as_bytes());
        let protocol = Protocol::from_handshake(selected);
        if !protocol.is_engine() {
            bail!("the server does not speak the engine envelope");
        }
        self.link = ClientLink::new(protocol, MAX_BODY);
        self.socket = Some(socket);
        self.ready.clear();
        self.gate.connected();
        let login = C2s::Login {
            name: self.name.clone(),
            password: self.password.clone(),
        };
        self.send(login)
            .await
            .map_err(|error| anyhow!("{error:?}"))?;
        loop {
            match self.receive().await? {
                S2c::Welcome { x, y } => {
                    // demo-grid has no character list: the welcome means
                    // the connection is in the world.
                    self.gate.entered_world();
                    return Ok((x, y));
                }
                S2c::Refused { reason } => {
                    self.drop_link();
                    bail!("refused: {reason}");
                }
                other => self.ready.push_back(other),
            }
        }
    }

    /// Send `command` if the connection's phase takes it.
    pub async fn send(&mut self, command: C2s) -> Result<(), SendError> {
        if !self.gate.admits(command_phase(&command)) {
            return Err(SendError::OutOfPhase);
        }
        let frame = self.link.send(command.encode());
        let socket = self.socket.as_mut().ok_or(SendError::OutOfPhase)?;
        socket
            .send(Message::Binary(frame.into()))
            .await
            .map_err(|error| SendError::Link(error.to_string()))
    }

    /// The next server message (heartbeats aside). When the connection
    /// drops, the client reconnects and logs in again first; the welcome
    /// of that login is the next message.
    pub async fn next(&mut self) -> Result<S2c> {
        if let Some(message) = self.ready.pop_front() {
            return Ok(message);
        }
        match self.receive().await {
            Ok(message) => Ok(message),
            Err(_) => {
                let (x, y) = self.reconnect().await?;
                Ok(S2c::Welcome { x, y })
            }
        }
    }

    /// Lose the connection, as a network failure would.
    pub fn drop_link(&mut self) {
        self.socket = None;
        self.gate.disconnected();
    }

    async fn reconnect(&mut self) -> Result<(i32, i32)> {
        self.drop_link();
        loop {
            if self.reconnect.failed_attempts() >= MAX_FAILED_ATTEMPTS {
                bail!("gave up reconnecting");
            }
            tokio::time::sleep(self.reconnect.next_wait()).await;
            if let Ok(position) = self.log_in().await {
                self.reconnect.succeeded();
                return Ok(position);
            }
        }
    }

    /// The next server message from the link, answering engine pings.
    async fn receive(&mut self) -> Result<S2c> {
        loop {
            let socket = self
                .socket
                .as_mut()
                .ok_or_else(|| anyhow!("no connection"))?;
            let message = tokio::time::timeout(Duration::from_secs(30), socket.next())
                .await
                .context("no message in time")?
                .ok_or_else(|| anyhow!("connection closed"))??;
            let Message::Binary(bytes) = message else {
                if matches!(message, Message::Close(_)) {
                    bail!("connection closed");
                }
                continue;
            };
            for item in self
                .link
                .receive(&bytes)
                .map_err(|error| anyhow!("engine link: {error:?}"))?
            {
                match item {
                    Received::Game(frame) => match S2c::decode(&frame)? {
                        S2c::Heartbeat { .. } => {}
                        message => self.ready.push_back(message),
                    },
                    Received::Reply(reply) => {
                        socket.send(Message::Binary(reply.into())).await?;
                    }
                }
            }
            if let Some(message) = self.ready.pop_front() {
                return Ok(message);
            }
        }
    }
}
