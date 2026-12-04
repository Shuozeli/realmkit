//! Engine networking pieces that know nothing about any game: a game's
//! WebSocket endpoint from upgrade to close, a client WebSocket as frame
//! streams, link liveness and write pacing, disconnect reasons, the browser
//! Origin allowlist and the runtime contract that no response is ever JSON.

pub mod connection;
pub mod disconnect;
pub mod endpoint;
/// The wire envelope and the per-connection protocol (`engine-wire`),
/// re-exported for servers.
pub use engine_wire::{envelope, protocol};
pub mod liveness;
pub mod origin;
pub mod serving;
