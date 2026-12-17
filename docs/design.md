# Design

realmkit was carved out of a working MMORPG server, one piece at a time, while that game stayed in production. Each decision below was made for that game first and then kept generic. A second game (demo-grid) checks that every engine API can be used without the first one.

## Principles

- **The game gives rules; the engine runs the loops.** The engine owns the event loops, ownership, persistence plumbing and the network edge. The game owns its protocol, data, visibility rules and command handlers. An engine crate never names a game, and the demo game depends on engine crates only.
- **One owner per piece of state, no locks in game logic.** State lives in an `engine_host::Owner`. Game code gets `&mut` access inside a job or a lease, never through a shared mutex.
- **Storage is never awaited under the state.** A job that needs a write gates the affected keys, hands the write to the storage writer, and applies the result when it comes back. Other players' jobs keep running meanwhile.
- **Deterministic and replayable.** Sets and change reports are ordered by key. The simulation clock can be driven by tests. The tick replays at most a bounded backlog instead of bursting.
- **Behaviour first, then shape.** Every extraction step kept the game's behaviour unchanged and ran its full test suite and its real-server end-to-end tests.

## Key decisions

### Owners, leases and key gates (`engine-host`)

- **Jobs and leases.** Moving every handler to `'static` jobs would have cost about 1,200 borrow-checker changes in the first game: handlers borrow their session's outbox, view and revision. So an owner grants **leases** as well as jobs: exclusive, fairly queued access that can borrow the caller's stack. Jobs and the tick share the same queue.
- **Key gates replace per-player locks.** A key is usually a player.
  - A job or holder can gate keys while a commit is in flight. Jobs for those keys (`run_for`, `lease_for`) wait; everything else runs.
  - The first game holds a player's own key for the length of each handler. Another player's change therefore lands between handlers, never under a handler working on an older copy.
  - A cross-player change (a trade, a recall, a gift to everyone) holds the target keys, plans in one job, writes the rows together, then applies them to the world's copies with their new revisions. No session is ever asked for a proposal.
- **Passive owners.** State can be shared (leases only) before the runtime that drives it exists; `Owner::start` gives it a task and a tick later.
- **Pacing.** The tick catches up at most a small backlog (80 ms in the first game) and passes the real elapsed time. Bursting through a long backlog causes visible stutter.

### Sessions (`engine-session`)

- `drive` polls its sources in one fixed priority order: takeover, client frames, mailbox, map events, timers, idle, heartbeat. After 8 frames and events in a row, a due heartbeat or timer goes first, so a busy map never stops a player's timers. Every game gets the same ordering guarantees.
- **The command table** names every command, the phases it is allowed in (login, character select, in world) and its execution domain.
  - `lobby::gate` is the only gate.
  - A game chooses what happens to a command outside its phases: `OutOfPhase::Ignore` keeps the connection, `OutOfPhase::Disconnect` closes it.
  - The first game ignores for now, because an older client of its own sends in-world hotkeys from the lobby; demo-grid disconnects.
- **The online table** (`online::Online<L, P>`) is the one source of truth for ownership.
  - A character has one owner, either a linked session or a parked owner without a client, and an account owns one character.
  - Only the session holding the token can release or park a character, so a replaced session that leaves late changes nothing.
  - A takeover rebinds the resident character rather than reloading it.

### Visibility (`engine-space`, `engine-sync`)

- `Interest<K>` keeps entities on a grid whose cells are about a view wide, so a query touches at most 3 × 3 cells. It reports who should be introduced to whom, who should forget whom, and who watched a move.
- `Known<K>` is one client's knowledge. Games with their own visibility rules (the first game keeps a camera clamped at map edges and keeps teammates introduced beyond view) still keep the set itself in `Known`.
- **No per-map broadcast channel.** An owner delivers events to the players' mailboxes after each access. A slow reader no longer loses events to a lagged channel.

### Network (`engine-net`, `engine-wire`)

- **The envelope** (`engine.fbs`, file identifier `ENG1`) wraps each frame as either the game's opaque payload or an engine message (ping and pong). A client offers the `eng1` subprotocol and gets the envelope from its first frame; older clients still speak the game's plain protocol until the game drops it.
- **Liveness limits** bound writes by size and rate, split large frames, and ping silent peers. A dead link is noticed in seconds, not at the idle limit.
- **No JSON on the serving boundary.** The axum middleware refuses JSON responses; structured network data uses the game's binary schema.

### Clients (`engine-client`, `engine-wire::link`)

- **Phases on both sides.** A client sends a command only in a phase that takes it. A server that closes the connection on an out-of-phase command (`OutOfPhase::Disconnect`) then never sees one from a well-behaved client. The first game added this after an audit found its client sending in-world hotkeys from the lobby and in-world commands on a socket that was still reconnecting.
- **Reconnect is the client's job.** The engine gives the backoff. The game decides what to log in with (a remembered token or the password) and what to show meanwhile.
- **No client framework.** Screens, rendering and the game's protocol stay with the game. The client half is small, synchronous state the game drives from its own loop, so a Bevy client, a WASM facade and a headless test client can all use it.

## Measured and deferred

- **One owner per map (with a realm owner).** A 16-bot soak ran at 25 Hz with no dropped frames, about 11,000 leases per second, and a peak hold of 11–26 ms. One world owner is enough for now. The trigger is a sustained hold of 30 ms or more, or dropped frames. This is a scaling step, not part of the engine/game boundary: an `Owner` can already host any piece of state.
- **Narrowing map-event delivery by cell.** Events go to every connected player on the map, and each session filters them. Same trigger as above.
- **Encoding each event once per cell.** Encoding does not depend on the session (localization happens at the transport), so it can be added inside delivery later without a protocol change, once profiles show it matters.
- **Field-level replication flags** (only to owner / to others / to all) are not planned. The first game already has separate typed projections for the player and for others.
