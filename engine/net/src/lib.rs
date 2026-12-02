//! Engine networking pieces that know nothing about any game: WebSocket
//! link liveness and write pacing, disconnect reasons, the browser Origin
//! allowlist and the runtime contract that no response is ever JSON.

pub mod disconnect;
pub mod liveness;
pub mod origin;
pub mod serving;
