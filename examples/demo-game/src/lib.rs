//! demo-grid: the engine's second game.
//!
//! Players log in with a name and a password (a new name creates the
//! player; any other command before it closes the connection), chat with
//! everyone online, and walk on a 32 × 32 grid, seeing the players within
//! [`VIEW`] of them. Each
//! position is queued for the game's SQLite file every few seconds and
//! written when the player leaves, so a reconnect continues where it
//! stopped.
//!
//! It uses only the engine crates: `engine-net` for the WebSocket endpoint,
//! the link, the Origin allowlist and the no-JSON contract; `engine-host`
//! for the room's state owner; `engine-space` for who sees whom, so each
//! event goes only to the players that see it; `engine-session` for each
//! player's event loop
//! and the command table; `engine-persist` for storage, write-behind saves
//! and password hashing; `engine-clock` for the autosave timer. If this game
//! needs something the engine does not offer, the engine is not generic
//! enough yet.

pub mod client;
pub mod protocol;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::Router;
use engine_clock::SharedSimulationClock;
use engine_host::{Options, Owner};
use engine_net::endpoint::{Accepted, Endpoint, LinkSetup, Refusal};
use engine_persist::sqlite::Schema;
use engine_persist::write_behind::{Batch, WriteBehind, Written};
use engine_session::commands::{Domain, OutOfPhase, Phase, Phases, Registry};
use engine_session::lobby::{Admitted, Gate, LoginStep, SelectStep};
use engine_session::online::Online;
use engine_session::{
    Encode, EventSource, Flow, HandlerIo, SessionHandler, Signal, Sources, Timer,
};
use engine_space::{Changes, Interest, Point, View};
use protocol::{C2s, S2c};
use tokio::sync::mpsc;

/// The grid is `GRID` cells wide and tall.
pub const GRID: i32 = 32;
/// A player sees the players up to 8 cells away in each direction.
pub const VIEW: View = View::new(8, 8);
/// How often a connected player's position is saved.
pub const AUTOSAVE: Duration = Duration::from_secs(5);
/// A new player, and a defeated one, starts on this cell.
pub const START: (i32, i32) = (GRID / 2, GRID / 2);
/// Life a player has when it enters the room or comes back after a defeat.
pub const MAX_LIFE: i32 = 10;
/// What one melee hit takes.
pub const DAMAGE: i32 = 4;
/// A client must log in within this time.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(30);
/// A client must send something at least this often.
const IDLE_LIMIT: Duration = Duration::from_secs(120);

const SCHEMA: Schema = Schema {
    steps: &["CREATE TABLE players (
        name TEXT PRIMARY KEY NOT NULL,
        password TEXT NOT NULL,
        x INTEGER NOT NULL,
        y INTEGER NOT NULL
    );
    PRAGMA user_version = 1;"],
};

/// demo-grid's command table: logging in is the only thing a new
/// connection may do; the rest needs a logged-in player. A command outside
/// its phase closes the connection: the demo's clients never send one.
static COMMANDS: std::sync::LazyLock<Registry<()>> = std::sync::LazyLock::new(|| {
    let mut registry = Registry::new();
    registry
        .out_of_phase(OutOfPhase::Disconnect)
        .register("Login", Phases::LOGIN, Domain::Connection, ())
        .register("Say", Phases::IN_WORLD, Domain::Realm, ())
        .register("Move", Phases::IN_WORLD, Domain::Map, ())
        .register("Attack", Phases::IN_WORLD, Domain::Map, ())
        .register("Quit", Phases::IN_WORLD, Domain::Connection, ());
    registry
});

fn gate(message: &C2s, phase: Phase) -> Gate<()> {
    engine_session::lobby::gate(&COMMANDS, message.name(), phase)
}

/// Who is online (`engine_session::online`: in this demo the account is the
/// player's name, and a session's link is its mailbox), and where
/// (`engine_space::Interest`). The room sends every event to the players
/// that see it, through their mailboxes; there is no channel everyone
/// listens to.
struct Room {
    online: Online<mpsc::UnboundedSender<S2c>, ()>,
    space: Interest<String>,
    /// Life of each player in the room; it is not saved.
    life: HashMap<String, i32>,
}

impl Room {
    fn send(&self, to: &str, message: S2c) {
        if let Some(mail) = self.online.linked.get(to) {
            let _ = mail.send(message);
        }
    }

    /// Send what `changes` mean for the viewers: who came into view (with
    /// their position), who left it, and `moved` to those watching a move.
    fn publish(&self, changes: Changes<String>, moved: Option<&S2c>) {
        for (viewer, entity) in changes.appeared {
            if let Some(at) = self.space.position(&entity) {
                let (x, y) = (at.x, at.y);
                self.send(&viewer, S2c::Appeared { name: entity, x, y });
            }
        }
        for (viewer, entity) in changes.vanished {
            self.send(&viewer, S2c::Vanished { name: entity });
        }
        if let Some(moved) = moved {
            for viewer in changes.moved_for {
                self.send(&viewer, moved.clone());
            }
        }
    }

    /// `attacker` hits `target` on a neighbouring cell. The hit (and a
    /// defeat) reaches both and everyone who sees the target; a defeated
    /// player comes back at [`START`] with full life.
    fn attack(&mut self, attacker: &str, target: &str) {
        let (Some(from), Some(to)) = (
            self.space.position(&attacker.to_owned()),
            self.space.position(&target.to_owned()),
        ) else {
            self.send(
                attacker,
                S2c::Refused {
                    reason: "nobody there".into(),
                },
            );
            return;
        };
        if attacker == target || (from.x - to.x).abs() > 1 || (from.y - to.y).abs() > 1 {
            self.send(
                attacker,
                S2c::Refused {
                    reason: "out of reach".into(),
                },
            );
            return;
        }
        let life = self.life.entry(target.to_owned()).or_insert(MAX_LIFE);
        *life = (*life - DAMAGE).max(0);
        let left = *life;
        let mut told: Vec<String> = vec![attacker.to_owned(), target.to_owned()];
        for viewer in self.space.viewers_of(&target.to_owned()) {
            if !told.contains(viewer) {
                told.push(viewer.clone());
            }
        }
        let hit = S2c::Hit {
            attacker: attacker.to_owned(),
            target: target.to_owned(),
            life: left,
        };
        for to in &told {
            self.send(to, hit.clone());
        }
        if left > 0 {
            return;
        }
        let defeated = S2c::Defeated {
            name: target.to_owned(),
        };
        for to in &told {
            self.send(to, defeated.clone());
        }
        self.life.insert(target.to_owned(), MAX_LIFE);
        let moved = S2c::Moved {
            name: target.to_owned(),
            x: START.0,
            y: START.1,
        };
        self.send(target, moved.clone());
        let changes = self
            .space
            .move_to(&target.to_owned(), Point::new(START.0, START.1));
        self.publish(changes, Some(&moved));
    }
}

/// A player who entered the room: where, and the mailbox its session reads.
struct Entered {
    position: (i32, i32),
    mail: mpsc::UnboundedReceiver<S2c>,
}

#[derive(Clone)]
struct Game {
    /// Who is online and where, owned by one task (`engine_host::Owner`):
    /// sessions send it jobs instead of locking.
    room: Owner<Room>,
    storage_url: Arc<str>,
    saves: WriteBehind<Positions>,
    clock: SharedSimulationClock,
}

/// Positions waiting to be written: the latest one per player.
#[derive(Default)]
struct Positions(HashMap<String, (i32, i32)>);

impl Batch for Positions {
    type Item = (String, (i32, i32));

    fn absorb(&mut self, (name, position): Self::Item) {
        self.0.insert(name, position);
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// A position queued since the failed write is newer and wins.
    fn requeue(&mut self, unwritten: Self) {
        for (name, position) in unwritten.0 {
            self.0.entry(name).or_insert(position);
        }
    }
}

/// Write `positions`; on failure all of them are retried.
fn write_positions(storage_url: &str, positions: Positions) -> Written<Positions> {
    let written = (|| -> Result<()> {
        let mut connection = engine_persist::sqlite::connect(storage_url, &SCHEMA)?;
        let transaction = connection.transaction()?;
        for (name, (x, y)) in &positions.0 {
            transaction.execute(
                "UPDATE players SET x = ?2, y = ?3 WHERE name = ?1",
                rusqlite::params![name, x, y],
            )?;
        }
        transaction.commit()?;
        Ok(())
    })();
    match written {
        Ok(()) => Written::done(Ok(())),
        Err(error) => Written {
            result: Err(format!("{error:#}")),
            unwritten: positions,
        },
    }
}

/// Largest WebSocket message a client may send.
const MAX_MESSAGE_BYTES: usize = 64 * 1024;

/// The HTTP app: `/ws` only, behind the engine's no-JSON contract. Browser
/// origins are not admitted (the demo has no web client).
pub fn app(storage_url: &str, clock: SharedSimulationClock) -> Result<Router> {
    engine_persist::sqlite::connect(storage_url, &SCHEMA).context("open the demo save")?;
    let writer_url = storage_url.to_owned();
    let game = Game {
        room: Owner::spawn(
            Room {
                online: Online::default(),
                space: Interest::new(VIEW),
                life: HashMap::new(),
            },
            Options::named("demo-room"),
        )
        .0,
        storage_url: storage_url.into(),
        saves: WriteBehind::start(move |positions| write_positions(&writer_url, positions)),
        clock,
    };
    let endpoint = Arc::new(DemoEndpoint {
        game,
        origins: engine_net::origin::Policy::parse("")?,
    });
    Ok(Router::new()
        .route(
            "/ws",
            engine_net::endpoint::route(endpoint, MAX_MESSAGE_BYTES),
        )
        .layer(axum::middleware::from_fn(
            engine_net::serving::forbid_json_serving,
        )))
}

/// demo-grid's WebSocket endpoint on the engine's (`engine_net::endpoint`).
struct DemoEndpoint {
    game: Game,
    origins: engine_net::origin::Policy,
}

impl Endpoint for DemoEndpoint {
    type Ticket = ();
    type Context = ();

    async fn admit(&self, headers: &axum::http::HeaderMap) -> std::result::Result<(), Refusal> {
        if self.origins.allows(headers) {
            Ok(())
        } else {
            Err(Refusal::new(
                axum::http::StatusCode::FORBIDDEN,
                "WebSocket origin is not allowed",
            ))
        }
    }

    async fn open(&self) -> LinkSetup<()> {
        LinkSetup {
            limits: engine_net::liveness::Limits::DEFAULT,
            transform: None,
            // demo-grid's own clients may speak either protocol.
            plain: engine_net::connection::PlainLinks::Serve,
            context: (),
        }
    }

    async fn run(&self, _ticket: (), _context: (), link: Accepted) {
        let Accepted { mut send, recv, .. } = link;
        let mut frames = recv.into_messages();
        if let Err(error) = session(&self.game, &mut send, &mut frames).await {
            tracing::info!("demo session ended: {error:#}");
        }
    }

    async fn finish(&self, _context: ()) -> bool {
        false
    }
}

/// Serve the game on `listener` until the process ends.
pub async fn serve(listener: tokio::net::TcpListener, storage_url: &str) -> Result<()> {
    let app = app(storage_url, engine_clock::system_clock())?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn write(send: &mut engine_net::connection::FrameWriter, message: &S2c) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    send.write_all(&message.encode()).await?;
    Ok(())
}

/// demo-grid's login on the engine's lobby loop: a `Login` command logs in
/// (creating the player on first use) and enters the world at once; there is
/// no character select. Other commands before it are ignored.
struct DemoLobby<'a> {
    game: &'a Game,
    send: &'a mut engine_net::connection::FrameWriter,
    frames: &'a mut tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
    deadline: tokio::time::Instant,
}

impl engine_session::lobby::Lobby for DemoLobby<'_> {
    type Command = C2s;
    type Handler = ();
    type Account = String;
    type Selection = Entered;

    async fn next_frame(&mut self) -> Result<Vec<u8>> {
        tokio::time::timeout_at(self.deadline, self.frames.recv())
            .await
            .context("no login in time")?
            .context("closed before login")
    }

    fn decode(&mut self, frame: &[u8]) -> Result<C2s> {
        C2s::decode(frame)
    }

    fn name(command: &C2s) -> &'static str {
        command.name()
    }

    async fn login(
        &mut self,
        _handler: (),
        command: C2s,
        _frame: &[u8],
    ) -> Result<LoginStep<String, Entered>> {
        let C2s::Login { name, password } = command else {
            return Ok(LoginStep::Continue);
        };
        match login(self.game, &name, &password).await? {
            Ok(entered) => Ok(LoginStep::Entered(name, entered)),
            Err(reason) => {
                write(self.send, &S2c::Refused { reason }).await?;
                Ok(LoginStep::Leave)
            }
        }
    }

    async fn select(
        &mut self,
        _name: &String,
        _handler: (),
        _command: C2s,
    ) -> Result<SelectStep<Entered>> {
        // `Entered` skips character select.
        Ok(SelectStep::Leave)
    }
}

async fn session(
    game: &Game,
    send: &mut engine_net::connection::FrameWriter,
    frames: &mut tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
) -> Result<()> {
    let mut lobby = DemoLobby {
        game,
        send: &mut *send,
        frames: &mut *frames,
        deadline: tokio::time::Instant::now() + LOGIN_TIMEOUT,
    };
    let (name, Entered { position, mail }) =
        match engine_session::lobby::run(&mut lobby, &COMMANDS).await? {
            Admitted::Play(name, entered) => (name, entered),
            Admitted::Left => return Ok(()),
        };
    // The mailbox already holds what this player sees; the session sends it
    // after the welcome.
    write(
        send,
        &S2c::Welcome {
            x: position.0,
            y: position.1,
        },
    )
    .await?;
    let mut player = DemoSession {
        game: game.clone(),
        name: name.clone(),
        position,
        next_save: game.clock.now() + AUTOSAVE,
    };
    let mut no_map_channel = None;
    let result = engine_session::drive(
        &mut player,
        send,
        &mut no_map_channel,
        Sources {
            frames,
            events: &mut Mailbox(mail),
            takeover: &NoTakeover,
            clock: game.clock.as_ref(),
            idle: IDLE_LIMIT,
        },
    )
    .await;
    // Leaving writes the position before the name is free again, so a
    // reconnect always finds it.
    game.saves.queue((name.clone(), player.position));
    let saved = game.saves.flush().await;
    let leaving = name.clone();
    game.room
        .run(move |room, _| {
            room.online.linked.remove(&leaving);
            room.life.remove(&leaving);
            let changes = room.space.leave(&leaving);
            room.publish(changes, None);
        })
        .await?;
    result?;
    saved
}

/// Log in, creating the player on first use, and enter the room. The inner
/// error is a refusal for the client.
async fn login(
    game: &Game,
    name: &str,
    password: &str,
) -> Result<std::result::Result<Entered, String>> {
    if name.is_empty() || name.len() > 16 || password.is_empty() {
        return Ok(Err("name and password are required".into()));
    }
    let (storage_url, owned_name, owned_password) = (
        game.storage_url.clone(),
        name.to_owned(),
        password.to_owned(),
    );
    let checked = tokio::task::spawn_blocking(move || -> Result<Option<(i32, i32)>> {
        let connection = engine_persist::sqlite::connect(&storage_url, &SCHEMA)?;
        let stored: Option<(String, i32, i32)> = connection
            .query_row(
                "SELECT password, x, y FROM players WHERE name = ?1",
                [&owned_name],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .ok();
        match stored {
            None => {
                let start = START;
                connection.execute(
                    "INSERT INTO players (name, password, x, y) VALUES (?1, ?2, ?3, ?4)",
                    rusqlite::params![
                        owned_name,
                        engine_persist::password::hash(&owned_password)?,
                        start.0,
                        start.1
                    ],
                )?;
                Ok(Some(start))
            }
            Some((hash, x, y)) => {
                Ok(engine_persist::password::verify(&hash, &owned_password).then_some((x, y)))
            }
        }
    })
    .await??;
    let Some(position) = checked else {
        return Ok(Err("wrong password".into()));
    };
    let name = name.to_owned();
    Ok(game
        .room
        .run(move |room, _| {
            let (mail, inbox) = mpsc::unbounded_channel();
            if room
                .online
                .claim(&name, &name, String::new(), mail)
                .is_err()
            {
                return Err("already online".to_owned());
            }
            room.life.insert(name.clone(), MAX_LIFE);
            let changes = room
                .space
                .enter(name, Point::new(position.0, position.1), true);
            room.publish(changes, None);
            Ok(Entered {
                position,
                mail: inbox,
            })
        })
        .await?)
}

/// A player's mailbox: what the room sends this player.
struct Mailbox(mpsc::UnboundedReceiver<S2c>);

impl EventSource for Mailbox {
    type Event = S2c;

    async fn recv(&mut self) -> Option<S2c> {
        self.0.recv().await
    }
}

/// demo-grid has no takeover.
struct NoTakeover;

impl Signal for NoTakeover {
    async fn wait(&self) {
        std::future::pending().await
    }
}

/// One connected player.
struct DemoSession {
    game: Game,
    name: String,
    position: (i32, i32),
    next_save: Instant,
}

impl Encode for S2c {
    fn encode(self) -> Vec<u8> {
        S2c::encode(&self)
    }
}

impl SessionHandler for DemoSession {
    type Message = S2c;
    type MapEvent = S2c;
    /// No map channel: the room sends everything to the player's mailbox.
    type MapEvents = engine_session::NoEvents<S2c>;
    type Event = S2c;

    async fn before_event(&mut self, _io: &mut HandlerIo<'_, Self>) -> Result<()> {
        Ok(())
    }

    async fn timers(&mut self) -> Vec<Timer> {
        vec![Timer::simulation(Some(self.next_save))]
    }

    async fn on_takeover(&mut self, _io: &mut HandlerIo<'_, Self>) -> Flow {
        Flow::Leave
    }

    async fn on_frame(&mut self, _io: &mut HandlerIo<'_, Self>, frame: Vec<u8>) -> Flow {
        let Ok(message) = C2s::decode(&frame) else {
            return Flow::Leave;
        };
        match gate(&message, Phase::InWorld) {
            Gate::Run(()) => {}
            Gate::Ignore => return Flow::Continue,
            Gate::Disconnect => return Flow::Leave,
        }
        let name = self.name.clone();
        // One room job applies the command and sends each player what it
        // sees, through the mailboxes, so every client observes one order.
        let published = match message {
            // Chat reaches everyone online, this player included.
            C2s::Say { text } => {
                self.game
                    .room
                    .run(move |room, _| {
                        let said = S2c::Said { name, text };
                        for mail in room.online.linked.values() {
                            let _ = mail.send(said.clone());
                        }
                    })
                    .await
            }
            // A move reaches this player and the players that see it;
            // walking in or out of a view introduces or forgets.
            C2s::Move { dx, dy } => {
                let x = (self.position.0 + i32::from(dx)).clamp(0, GRID - 1);
                let y = (self.position.1 + i32::from(dy)).clamp(0, GRID - 1);
                self.position = (x, y);
                self.game
                    .room
                    .run(move |room, _| {
                        let moved = S2c::Moved {
                            name: name.clone(),
                            x,
                            y,
                        };
                        room.send(&name, moved.clone());
                        let changes = room.space.move_to(&name, Point::new(x, y));
                        room.publish(changes, Some(&moved));
                    })
                    .await
            }
            // A hit reaches both players and those who see the target.
            C2s::Attack { target } => {
                self.game
                    .room
                    .run(move |room, _| room.attack(&name, &target))
                    .await
            }
            C2s::Quit => return Flow::Leave,
            C2s::Login { .. } => return Flow::Continue,
        };
        if published.is_err() {
            return Flow::Leave;
        }
        Flow::Continue
    }

    async fn on_event(&mut self, io: &mut HandlerIo<'_, Self>, event: S2c) -> Flow {
        // The room moves a defeated player back to the start cell.
        if let S2c::Moved { name, x, y } = &event {
            if *name == self.name {
                self.position = (*x, *y);
            }
        }
        io.send.push(event);
        Flow::Continue
    }

    async fn on_map_event(&mut self, io: &mut HandlerIo<'_, Self>, event: S2c) -> Flow {
        io.send.push(event);
        Flow::Continue
    }

    async fn on_timer(&mut self, _io: &mut HandlerIo<'_, Self>, _index: usize) -> Flow {
        self.next_save = self.game.clock.now() + AUTOSAVE;
        self.game.saves.queue((self.name.clone(), self.position));
        Flow::Continue
    }

    fn on_idle(&mut self, idle: Duration) {
        tracing::info!("{} was silent for {} s", self.name, idle.as_secs());
    }

    async fn on_heartbeat(&mut self, io: &mut HandlerIo<'_, Self>, sequence: u32) -> Flow {
        io.send.push(S2c::Heartbeat { sequence });
        Flow::Continue
    }
}
