# Codelab: a small game on realmkit

This walks through `examples/demo-game` (demo-grid), a complete multiplayer game in about 1,000 lines. Players log in, chat, walk on a 32 × 32 grid, see each other within a view, hit neighbours, and continue where they left off after reconnecting. Read it next to the source; each step names the file and items to look at.

## 1. Run it

```bash
cargo test -p demo-game
```

```bash
DEMO_STORAGE_URL=sqlite:/tmp/demo.sqlite3 cargo run --release -p demo-game
```

The tests in `tests/demo.rs` start a real server on a throwaway SQLite file and play it with WebSocket clients. They are the best map of the game's behaviour.

## 2. Your protocol

`src/protocol.rs` defines `C2s` (client to server) and `S2c` (server to client) with their own tiny binary encoding. The engine never looks inside: it moves frames, and `engine_session::Encode` turns your outgoing type into bytes. Give each client command a stable name (`C2s::name()`); the command table uses it.

## 3. The command table

`COMMANDS` in `src/lib.rs` is an `engine_session::commands::Registry`:

```rust
registry
    .out_of_phase(OutOfPhase::Disconnect)
    .register("Login", Phases::LOGIN, Domain::Connection, ())
    .register("Say", Phases::IN_WORLD, Domain::Realm, ())
    // …
```

Every command says in which phases it is allowed. `lobby::gate(&COMMANDS, name, phase)` returns `Gate::Run`, `Gate::Ignore` or `Gate::Disconnect`. demo-grid closes the connection on a command outside its phase. Choose `OutOfPhase::Ignore` while your own clients might still send early or late commands.

## 4. State in an owner

The room (who is online, where everyone stands, life points) is one `Room` value owned by an `engine_host::Owner`:

```rust
let (room, _) = Owner::spawn(Room { online, space, life }, Options::named("demo-room"));
room.run(move |room, _ctx| { /* &mut Room, one job at a time */ }).await?;
```

There are no locks. Every change to the room is a job, so every client observes one order of events.

## 5. Who is online, who sees whom

- `Room::online` is an `engine_session::online::Online`. `claim` refuses a name that is already playing (here the account is the name, and the link is the player's mailbox, an mpsc sender).
- `Room::space` is an `engine_space::Interest` over the grid. `enter`, `move_to` and `leave` return `Changes`: who to introduce to whom (`appeared`), who should forget whom (`vanished`), and who watched a move (`moved_for`).
- `Room::publish` turns `Changes` into `Appeared`, `Vanished` and `Moved` messages on the right mailboxes.

## 6. The endpoint

`DemoEndpoint` implements `engine_net::endpoint::Endpoint`:

- `admit` checks the Origin header before the upgrade;
- `open` chooses `liveness::Limits`;
- `run` receives the accepted link and runs the session.

`app()` mounts it with `engine_net::endpoint::route` and adds `engine_net::serving::forbid_json_serving`.

## 7. Login

`DemoLobby` implements `engine_session::lobby::Lobby`: `next_frame`, `decode`, `name`, `login` and `select`. `lobby::run` reads frames, gates them by phase and calls your hooks.

demo-grid has no character list, so `login` returns `LoginStep::Entered(name, entered)` directly. The `login` function checks the password with `engine_persist::password`, creates the player on first use, claims the name in the room and enters the grid.

## 8. The in-world loop

`DemoSession` implements `engine_session::SessionHandler`, and `engine_session::drive` runs it:

- `on_frame` decodes a command, passes the phase gate, and sends one room job per command (`Say` to everyone, `Move` through `Interest`, `Attack` to neighbours).
- `on_event` receives what the room posted to this player's mailbox and forwards it to the client through the `Outbox`.
- `timers` returns the autosave deadline on the simulation clock, and `on_timer` queues the position.
- `type MapEvents = NoEvents<S2c>`: everything arrives through the mailbox, so there is no per-map channel.

## 9. Saving

The game's schema is an `engine_persist::sqlite::Schema` with versioned migrations. Positions go through `engine_persist::write_behind::WriteBehind`:

- the session queues a position;
- the writer task batches and retries;
- `flush` waits until everything queued is written, so leaving writes the final position before the name is free again.

A game with transactions that must succeed before it replies uses `engine_persist::writer` instead and applies the result when it comes back.

## 10. A client

`src/client.rs` is a complete headless client in about 200 lines:

- **Wire:** it offers the engine envelope and reads frames through `engine_wire::link::ClientLink`.
- **Phase gate:** it classifies each command (`command_phase`: `Login` in the login phase, everything else in the world). `engine_client::phase::PhaseGate` refuses a command the connection's phase does not take, so `send(Say)` before the welcome returns `SendError::OutOfPhase`.
- **Reconnect:** when the link drops, `next()` waits `engine_client::reconnect::Reconnect::next_wait()` and logs in again with the same name and password. The new welcome is its next message.

`tests/client.rs` exercises all three against a real server.

## 11. Make it yours

Copy `examples/demo-game` and keep the shape. Grow your own protocol and your own `Room` types, and register every command. Put shared state behind owners and answer each player through its mailbox.

When you need something every game would need, it belongs in an engine crate, written so demo-grid could use it too.
