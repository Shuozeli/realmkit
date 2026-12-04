# demo-grid

The engine's second game: players log in with a name and a password (a new
name creates the player), chat with everyone online, walk on a 32 × 32 grid
and hit a player on a neighbouring cell (three hits defeat it and send it
back to the start cell with full life). Players see each other within 8
cells (`engine-space`). Positions are saved in the game's own SQLite file
every 5 seconds and when a player leaves.

It uses only the engine crates (`engine-clock`, `engine-net`,
`engine-persist`, `engine-session`, `engine-host`, `engine-space`). If it
needs something the engine does not offer, the engine is not generic enough
yet. [docs/codelabs.md](../../docs/codelabs.md) walks through it.

```bash
DEMO_STORAGE_URL="sqlite:$(mktemp -d)/demo.sqlite3" cargo run --release -p demo-game
```

Clients connect to `ws://127.0.0.1:7100/ws` (`DEMO_BIND` changes it). The
wire format is in [`src/protocol.rs`](src/protocol.rs): one binary
WebSocket message per frame, the first byte is the message kind. The tests
in [`tests/demo.rs`](tests/demo.rs) drive a real server with WebSocket
clients.
