//! Engine networking pieces that know nothing about any game: a client
//! WebSocket as frame streams, link liveness and write pacing, disconnect reasons, the browser Origin
//! allowlist and the runtime contract that no response is ever JSON.

pub mod connection;
pub mod disconnect;
pub mod liveness;
pub mod origin;
pub mod serving;
