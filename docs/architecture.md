# Architecture

## Layers

```
game (its protocol, rules, data, handlers)
  │ implements Endpoint, Lobby, SessionHandler; owns its state in Owner<S, K>
  ▼
engine-session   per-connection loops: lobby::run (login, select), drive (in world),
                 command table + phase gate, online table, takeover, shutdown
engine-net       WebSocket endpoint, connection pump, liveness, Origin, no-JSON guard
engine-host      Owner<S, K>: jobs, leases, per-key gates, paced tick, stats
engine-space     Interest<K>: grid AOI          engine-sync  Known<K>: what a client knows
engine-persist   SQLite, storage writer, write-behind, passwords, resume tokens
engine-wire      envelope schema and codec, client link (also used by clients)
engine-client    client half: connection phase gate, reconnect backoff
engine-clock     simulation clock, pacing
```

Dependencies between engine crates:

- `engine-host`, `engine-session` → `engine-clock`
- `engine-net` → `engine-wire`
- `engine-space` → `engine-sync`

Everything else stands alone. No engine crate depends on a game.

## One connection

1. **Accept.** `engine_net::endpoint::route(endpoint, max_message_bytes)` is an axum route. The game's `Endpoint::admit` checks the request (for example the Origin) before the upgrade. `open` chooses the link limits. The engine negotiates the wire protocol: a client that offers the `eng1` subprotocol gets the envelope from the first frame.
2. **Run.** `Endpoint::run` gets the accepted link: a `FrameWriter` and the incoming frames. The connection pump applies the game's `liveness::Limits`:
   - every write is bounded by a base time plus a minimum rate, so a peer that stops reading is dropped instead of blocking the pump;
   - large frames are split into several WebSocket messages;
   - the server pings the peer and drops one that stays silent too long;
   - closing flushes what is queued and sends a close frame, so a kick reason reaches the client.
3. **Login and character select.** `engine_session::lobby::run(lobby, &commands)` reads frames, decodes them with the game's decoder, and passes each command through the phase gate (`lobby::gate`). The game's `Lobby::login` and `Lobby::select` hooks reply and say what happens next (`LoginStep`, `SelectStep`). It ends with `Admitted::Play(account, selection)` or `Admitted::Left`.
4. **In world.** `engine_session::drive(handler, send, map_events, sources)` is the player's event loop. It polls, in a fixed priority order: takeover signal, client frames, the session's mailbox, map events, the game's timers, idle limit, heartbeat. The order is bounded, so a steady stream of events cannot hold back the timers and the heartbeat: after 8 frames and events in a row, whatever is due goes first. Exactly one source is handled per turn; handlers queue typed messages in an `Outbox`, which the driver encodes and sends in order after each call.
5. **Leave.** The handler returns `Flow::Leave`, the client goes away, or a takeover arrives. The game saves, releases the character in the online table, and tells the observers.

## Who owns what

- **Game state** lives in one or more `engine_host::Owner<S, K>`. Jobs (`run`, `post`) get `&mut S` one at a time, so game logic needs no locks.
  - A job may gate a key, usually a player, while something about it is in flight, such as a storage write. Jobs for that key wait; everything else keeps running.
  - Code that cannot hand over a `'static` job takes a `Lease`, which is fair-queued with the jobs.
  - An owner can run a paced tick; it keeps counts and peak hold times and warns when a job held the state too long.
- **Per-player delivery** goes through mailboxes the game keeps in its state (in demo-grid, an mpsc sender per player in the room). Owners post to them, and each session's `drive` loop reads its own. There is no channel that every player subscribes to.
- **Who is online** is an `engine_session::online::Online<L, P>`: a linked session (account, token, link state) or a parked owner without a client, one character per account.
- **Visibility.** `engine_space::Interest<K>` says who should be told about whom. Each viewer's knowledge is an `engine_sync::Known<K>`.
- **Storage** never runs inside an owner job. Writes go to `engine_persist::writer` (a dedicated thread) or `write_behind` (batched, retried, with a `flush` barrier), and results come back as events.

## The client half

A game client uses `engine_wire::link::ClientLink` for the wire: it offers the `eng1` subprotocol, reassembles and opens envelope frames, and answers engine pings. `engine_client::phase::PhaseGate` follows the connection's phase:

- connected: logging in;
- authenticated: on the character list;
- entered the world: in game;
- disconnected: no connection.

The gate admits a command only in a phase the server takes it in. The game classifies each command (`CommandPhase`) the way its server's command table does. `engine_client::reconnect::Reconnect` gives the wait before each attempt after a drop (exponential `Backoff`, reset on success). demo-grid's `client::DemoClient` puts the three together.

## Threads and tasks

- One tokio task per connection runs the pump, and one runs the session loop.
- One task per `Owner` that has a tick or a job queue. A passive owner only grants leases until `Owner::start` gives it a task.
- One storage writer thread per `writer`, and one task per `WriteBehind`.
- Blocking work (SQLite, password hashing) runs on the blocking pool or the writer thread, never on a runtime worker inside a job.
