# realmkit

realmkit is a server engine for small online games, written in Rust on tokio. It covers what every such server needs and no single game should own. The game supplies its rules, its protocol and its data.

- **State owners:** one task owns a piece of game state and runs jobs on it one at a time, with per-key gates, leases and a paced tick.
- **Player session loops:** login, character select, then the in-world event loop, plus takeover and shutdown.
- **WebSocket endpoint and wire envelope:** link liveness, Origin checks, and a guard that never serves JSON.
- **Online table:** who owns which character, with one character per account.
- **Area of interest:** who sees whom on a 2D grid, and what each client has been told.
- **Persistence:** local SQLite with versioned migrations, a storage writer thread, write-behind snapshots, password hashing and resume tokens.
- **Deterministic simulation clock:** used by the tick and by tests.
- **The client half:** the connection's phase and what may be sent in it, reconnect backoff, and a client link (envelope, reassembly, ping answers).

It was extracted from a production MMORPG server, [Shuozeli/xlqy](https://github.com/Shuozeli/xlqy), which is its first user. The engine crates never name that game; a second game, `demo-grid` in `examples/demo-game`, is built only on the engine to keep it honest.

## Crates

| Crate | What it does |
|---|---|
| `engine-clock` | Simulation clock (system or controllable) and fixed-frame pacing with a bounded backlog |
| `engine-host` | `Owner<S, K>`: one task owns state `S`; jobs (`run`, `post`), per-key gates (`run_for`, `Ctx::gate`), leases, a paced tick, stats |
| `engine-net` | The game's WebSocket endpoint (`Endpoint`), connection pump, liveness limits, disconnect reasons, Origin allowlist, no-JSON serving guard |
| `engine-wire` | The wire envelope (`engine.fbs`), protocol negotiation and the client-side link (`ClientLink`); no runtime dependencies, so clients use it too |
| `engine-session` | `drive`: one connected player's event loop (`SessionHandler`); command table and phase gate (`commands`, `lobby::gate`); login and character-select loop (`lobby`); login rate-limiting and per-IP concurrent session guard (`guard`); online table (`online`); takeover and shutdown |
| `engine-space` | `Interest<K>`: entities on a grid, view rectangles, who should be told about whom when someone enters, moves or leaves; `SlotIndex<Id, GroupKey>`: O(1) primary + secondary-group index over `Vec<T>` with `swap_remove` support |
| `engine-sync` | `Known<K>`: what one client has been told, with deterministic introductions and removals |
| `engine-persist` | SQLite with versioned schemas, `writer` (a storage thread), `write_behind` batches, standalone WAL `event_log` (batched async writer + indexed pagination + tail pruning), Argon2 passwords, resume tokens |
| `engine-client` | The generic half of a game client: the connection's session phase and what may be sent in it (`PhaseGate`), reconnect backoff (`Backoff`, `Reconnect`) |

### MMORPG domain libraries (`mmorpg/`)

Higher-level, game-agnostic state machines that sit above `engine/` and remain decoupled from any game's protocol or data model:

| Crate | What it does |
|---|---|
| `mmorpg-guild` | `GuildRegistry<GuildId, PlayerId, MemberMeta, GuildMeta>`: ordered guild roster, role permissions, expiring invitations/applications, bounded notice board, leadership transfer, and O(1) member lookup |
| `mmorpg-instance` | `InstanceRegistry<Owner, Meta>`: instanced map/dungeon allocation, `<base>@<kind>:<id>` key helpers, owner lookup, occupancy tracking, and idle expiration |
| `mmorpg-leaderboard` | `top_n`, `rank_map`, `Leaderboard<Id, Score, Meta>`: deterministic Top-N ranking projections, 1-based rank maps, and live incrementally updated scoreboards |
| `mmorpg-mailbox` | `Mailbox<Attachment>`: per-player bounded mailbox with reward attachments, idempotent atomic claiming, expiry, and safe deletion |
| `mmorpg-party` | `PartyRegistry<Id, M, P>`: server-authoritative party/group roster, leadership transfer, reconnect grace slots, display ordering, round-robin rotation, and O(1) member lookup |
| `mmorpg-trade` | `TradeRegistry<Id, Item>`: two-phase direct player trade escrow with pending invitations, lock/unlock anti-tamper guards, confirmation handshake, and commit lock |

## Try it

```bash
cargo test --workspace
```

```bash
DEMO_STORAGE_URL=sqlite:/absolute/path/demo.sqlite3 cargo run --release -p demo-game
```

demo-grid listens on `ws://127.0.0.1:7100/ws` (set `DEMO_BIND` to change it). Its protocol is in `examples/demo-game/src/protocol.rs`. The tests in `examples/demo-game/tests/demo.rs` drive it with real WebSocket clients, and `tests/client.rs` uses its client (`demo_game::client::DemoClient`, built on `engine-client`), which reconnects by itself.

## Documentation

- [Architecture](docs/architecture.md): the crates, how a connection flows through them, and who owns what.
- [Design](docs/design.md): the decisions and why, including what was measured and deferred.
- [Codelab](docs/codelabs.md): build a small game on the engine, following demo-grid.
- [Tasks](docs/tasks.md): what is planned next.

## Status

The crates are used in production by their first game and are not published to crates.io; depend on them by git:

```toml
engine-session = { git = "https://github.com/Shuozeli/realmkit", rev = "<commit>" }
```

The API still changes when the first game needs it to. Pin a commit.

## License

MIT, see [LICENSE](LICENSE).
