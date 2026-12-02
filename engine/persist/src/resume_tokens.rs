//! Durable resume tokens for the automatic reconnect (`resume.fbs`).
//!
//! One token per account: a password login replaces (and so revokes) the
//! previous one. Only the SHA-256 of the token is stored, so a storage dump
//! cannot be replayed. Tokens expire after [`RESUME_TOKEN_IDLE`] without
//! use; each resume extends that. Storage keeps them durably, so a
//! client survives a server restart, and a client that remembers its login
//! logs in with it after the game or page restarts.
//!
//! The table is created on first use without changing the game's schema
//! version: an older server binary (a deploy rollback) still opens the file
//! and simply ignores the table. Every function takes a connection the game
//! opened with its own schema ([`crate::sqlite::connect`]).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};

/// A token unused for this long no longer resumes.
pub const RESUME_TOKEN_IDLE: Duration = Duration::from_secs(30 * 24 * 60 * 60);

const SQLITE_TABLE: &str = "CREATE TABLE IF NOT EXISTS resume_tokens (
    account TEXT PRIMARY KEY NOT NULL,
    token_sha256 TEXT NOT NULL UNIQUE,
    expires_at_unix_ms INTEGER NOT NULL
);";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn digest(token: &str) -> String {
    hex(&Sha256::digest(token.as_bytes()))
}

/// A token shape the server issues: 64 lowercase hex digits.
fn well_formed(token: &str) -> bool {
    token.len() == 64
        && token
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Issue a new token for `account`, revoking its previous one.
pub fn issue(connection: &Connection, account: &str) -> Result<String> {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    let token = hex(&bytes);
    let token_sha256 = digest(&token);
    let idle = RESUME_TOKEN_IDLE.as_secs();
    connection.execute_batch(SQLITE_TABLE)?;
    connection.execute(
        "INSERT INTO resume_tokens (account, token_sha256, expires_at_unix_ms)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(account) DO UPDATE SET
            token_sha256 = excluded.token_sha256,
            expires_at_unix_ms = excluded.expires_at_unix_ms",
        params![account, token_sha256, now_ms() + (idle as i64) * 1_000],
    )?;
    Ok(token)
}

/// The account `token` resumes, extending its expiry; `None` when it is
/// malformed, unknown, revoked or expired.
pub fn resume(connection: &Connection, token: &str) -> Result<Option<String>> {
    if !well_formed(token) {
        return Ok(None);
    }
    let token_sha256 = digest(token);
    let idle = RESUME_TOKEN_IDLE.as_secs();
    connection.execute_batch(SQLITE_TABLE)?;
    let now = now_ms();
    let account: Option<String> = connection
        .query_row(
            "UPDATE resume_tokens SET expires_at_unix_ms = ?3
             WHERE token_sha256 = ?1 AND expires_at_unix_ms > ?2
             RETURNING account",
            params![token_sha256, now, now + (idle as i64) * 1_000],
            |row| row.get(0),
        )
        .optional()?;
    Ok(account)
}

/// Revoke the token of `account`, if any.
pub fn revoke(connection: &Connection, account: &str) -> Result<()> {
    connection.execute_batch(SQLITE_TABLE)?;
    connection.execute("DELETE FROM resume_tokens WHERE account = ?1", [account])?;
    Ok(())
}

/// Revoke exactly `token` (a client forgetting its remembered login). A
/// newer token of the same account, from another device, is untouched.
pub fn revoke_token(connection: &Connection, token: &str) -> Result<()> {
    if !well_formed(token) {
        return Ok(());
    }
    let token_sha256 = digest(token);
    connection.execute_batch(SQLITE_TABLE)?;
    connection.execute(
        "DELETE FROM resume_tokens WHERE token_sha256 = ?1",
        [token_sha256],
    )?;
    Ok(())
}

/// Shorten every stored expiry of `account` to `at_unix_ms` (tests).
#[cfg(test)]
fn expire_at(connection: &Connection, account: &str, at_unix_ms: i64) {
    connection
        .execute(
            "UPDATE resume_tokens SET expires_at_unix_ms = ?2 WHERE account = ?1",
            params![account, at_unix_ms],
        )
        .unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A throwaway SQLite file (no game schema) and a connection to it.
    struct TempStorage {
        directory: std::path::PathBuf,
        db: Connection,
    }

    impl TempStorage {
        fn new() -> Self {
            let directory =
                std::env::temp_dir().join(format!("engine-resume-test-{}", uuid::Uuid::new_v4()));
            let url = format!("sqlite://{}", directory.join("save.sqlite3").display());
            let db = crate::sqlite::connect(&url, &crate::sqlite::Schema { steps: &[] })
                .expect("storage");
            Self { directory, db }
        }
    }

    impl Drop for TempStorage {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }

    #[test]
    fn an_issued_token_resumes_its_account() {
        // Arrange
        let storage = TempStorage::new();
        let token = issue(&storage.db, "resumer").unwrap();

        // Act
        let account = resume(&storage.db, &token).unwrap();

        // Assert
        assert_eq!(account.as_deref(), Some("resumer"));
        assert!(well_formed(&token));
    }

    #[test]
    fn a_newer_password_login_revokes_the_previous_token() {
        // Arrange
        let storage = TempStorage::new();
        let old = issue(&storage.db, "resumer").unwrap();
        let new = issue(&storage.db, "resumer").unwrap();

        // Act
        let resumed = (
            resume(&storage.db, &old).unwrap(),
            resume(&storage.db, &new).unwrap(),
        );

        // Assert
        assert_eq!(resumed, (None, Some("resumer".to_string())));
    }

    #[test]
    fn a_revoked_or_unknown_token_does_not_resume() {
        // Arrange
        let storage = TempStorage::new();
        let token = issue(&storage.db, "resumer").unwrap();
        revoke(&storage.db, "resumer").unwrap();

        // Act
        let revoked = resume(&storage.db, &token).unwrap();
        let unknown = resume(&storage.db, &"0".repeat(64)).unwrap();
        let malformed = resume(&storage.db, "' OR 1=1 --").unwrap();

        // Assert
        assert_eq!((revoked, unknown, malformed), (None, None, None));
    }

    #[test]
    fn an_expired_token_does_not_resume() {
        // Arrange
        let storage = TempStorage::new();
        let token = issue(&storage.db, "resumer").unwrap();
        expire_at(&storage.db, "resumer", now_ms() - 1);

        // Act
        let account = resume(&storage.db, &token).unwrap();

        // Assert
        assert_eq!(account, None);
    }

    #[test]
    fn a_remembered_login_lasts_thirty_days_and_each_use_extends_it() {
        // Arrange
        let storage = TempStorage::new();
        let token = issue(&storage.db, "resumer").unwrap();
        expire_at(&storage.db, "resumer", now_ms() + 1_000);

        // Act
        let resumed = resume(&storage.db, &token).unwrap();

        // Assert
        assert_eq!(resumed.as_deref(), Some("resumer"));
        let connection = &storage.db;
        let expires: i64 = connection
            .query_row("SELECT expires_at_unix_ms FROM resume_tokens", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert!(
            expires > now_ms() + 29 * 24 * 60 * 60 * 1_000,
            "slid to 30 days"
        );
    }

    #[test]
    fn revoking_a_token_leaves_a_newer_one_of_the_account() {
        // Arrange
        let storage = TempStorage::new();
        let old = issue(&storage.db, "resumer").unwrap();
        let new = issue(&storage.db, "resumer").unwrap();

        // Act
        revoke_token(&storage.db, &old).unwrap();
        let kept = resume(&storage.db, &new).unwrap();
        revoke_token(&storage.db, &new).unwrap();
        let gone = resume(&storage.db, &new).unwrap();

        // Assert
        assert_eq!((kept.as_deref(), gone), (Some("resumer"), None));
    }

    #[test]
    fn the_database_keeps_only_the_token_digest() {
        // Arrange
        let storage = TempStorage::new();
        let token = issue(&storage.db, "resumer").unwrap();

        // Act
        let connection = &storage.db;
        let stored: String = connection
            .query_row("SELECT token_sha256 FROM resume_tokens", [], |row| {
                row.get(0)
            })
            .unwrap();

        // Assert
        assert_ne!(stored, token);
        assert_eq!(stored, digest(&token));
    }
}
