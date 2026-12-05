# Tasks

Pending work, most useful first.

- [x] **Client SDK, first part.** `engine-client`: the phase gate and reconnect backoff; with `engine-wire`'s `ClientLink`, the generic half of a client. demo-grid's client uses all three; the first game's clients move onto the gate and backoff next.
- [x] **Minimal demo client.** `demo_game::client::DemoClient`, a headless client with real-server tests (login, phase gate, reconnect after a lost link).
- [ ] **Client SDK, next.** A connection driver that runs the link, gate and reconnect together for clients that do not have their own loop. Also a home for generic world-snapshot application, if a second game needs one.
- [ ] **Web demo page.** A small Canvas page that plays demo-grid.
- [ ] **Crate names.** Rename `engine-*` to `realmkit-*` once the first game can take the rename in one change.
- [ ] **Per-map owners** (see design: measured and deferred). Do this when a world owner's hold stays at 30 ms or more, or frames drop.
- [ ] **Encode once per cell** (see design). Do this when profiles show encoding cost.
- [ ] **Engine test kit.** Helpers for games to drive `drive`, `lobby::run` and owners in-process (today each game writes its own).
- [ ] **crates.io.** Not planned until the API settles; depend on the repository by commit.
