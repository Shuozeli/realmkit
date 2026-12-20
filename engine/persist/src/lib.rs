//! Engine persistence. A game keeps all durable state in one local SQLite
//! file: the engine opens it (WAL, busy timeout, private file mode) and
//! applies the game's ordered schema migrations; it writes the game's
//! snapshots behind gameplay ([`write_behind`]), runs the writes the game
//! must see finish on one storage thread ([`writer`]), hashes passwords and
//! keeps the resume tokens of the automatic reconnect.

pub mod event_log;
pub mod password;
pub mod resume_tokens;
pub mod sqlite;
pub mod write_behind;
pub mod writer;
