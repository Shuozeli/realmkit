# Tasks

Pending work, most useful first.

- [ ] **Client SDK.** Split the generic parts of a game client (connection, reconnect, envelope, snapshot application) into an engine client crate next to `engine-wire`'s `ClientLink`, starting from the first game's client crates.
- [ ] **Minimal demo client.** A small web page (Canvas) that plays demo-grid through the client SDK.
- [ ] **Crate names.** Rename `engine-*` to `realmkit-*` once the first game can take the rename in one change.
- [ ] **Per-map owners** (see design: measured and deferred). Do this when a world owner's hold stays at 30 ms or more, or frames drop.
- [ ] **Encode once per cell** (see design). Do this when profiles show encoding cost.
- [ ] **Engine test kit.** Helpers for games to drive `drive`, `lobby::run` and owners in-process (today each game writes its own).
- [ ] **crates.io.** Not planned until the API settles; depend on the repository by commit.
