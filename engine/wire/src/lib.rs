//! The engine's wire envelope, with no runtime dependencies: servers
//! (through `engine-net`) and clients (native and WASM) share it.

pub mod envelope;
pub mod link;
pub mod protocol;
