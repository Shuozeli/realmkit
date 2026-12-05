//! The generic half of a game client (docs/design.md, "Clients").
//!
//! A game client keeps its own screens, rendering and protocol. What every
//! client of a realmkit server needs lives here:
//!
//! - [`phase`]: which session phase the connection is in (logging in, on
//!   the character list, in the world), and whether a command may be sent
//!   in it. The server takes a command only in its own phase
//!   (`engine_session::commands`), so a client holds back, for example, an
//!   in-world command while its connection is still logging in.
//! - [`reconnect`]: when to try again after the connection drops.
//!
//! The wire itself (the envelope, reassembly, ping answers) is
//! `engine_wire::link::ClientLink`.

pub mod phase;
pub mod reconnect;
