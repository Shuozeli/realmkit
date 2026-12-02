//! One local SQLite file per game: `sqlite:/absolute/path/save.sqlite3`.
//!
//! [`connect`] opens it with write-ahead logging and a busy timeout, creates
//! a new file readable by its owner only, and brings the schema to the
//! game's latest version. Migrations are ordered SQL batches: step `i` moves
//! a file from `user_version` `i` to `i + 1` and sets that version itself.
//! A file newer than the game, or an unversioned file that already holds
//! tables, is refused (fail closed).

use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use rusqlite::{Connection, TransactionBehavior};

/// How long a writer waits for another writer before giving up.
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(10);

/// A game's ordered schema migrations.
#[derive(Debug, Clone, Copy)]
pub struct Schema {
    /// `steps[i]` migrates `user_version` `i` to `i + 1` and must end with
    /// `PRAGMA user_version = i + 1;`.
    pub steps: &'static [&'static str],
}

impl Schema {
    /// The `user_version` a fully migrated file has.
    pub fn latest_version(&self) -> i64 {
        self.steps.len() as i64
    }
}

/// Whether `storage_url` names a local SQLite file.
pub fn handles(storage_url: &str) -> bool {
    storage_url.starts_with("sqlite:")
}

/// The file behind a `sqlite:` URL: an absolute path with no authority,
/// query, fragment, escaping or parent traversal.
pub fn file_path(storage_url: &str) -> Result<PathBuf> {
    let raw = storage_url
        .strip_prefix("sqlite://")
        .or_else(|| storage_url.strip_prefix("sqlite:"))
        .context("unsupported storage URL; expected sqlite:/absolute/path/save.sqlite3")?;
    if raw.is_empty()
        || raw.starts_with("//")
        || raw.chars().any(|ch| matches!(ch, '?' | '#' | '%' | '\0'))
        || !Path::new(raw).is_absolute()
        || Path::new(raw).file_name().is_none()
        || Path::new(raw)
            .components()
            .any(|component| component == Component::ParentDir)
    {
        bail!("SQLite storage URL must name an absolute local file without authority, query, fragment, escaping, or parent traversal");
    }
    Ok(PathBuf::from(raw))
}

/// Open the file (creating it and its directory if needed) and migrate it
/// to `schema`'s latest version.
pub fn connect(storage_url: &str, schema: &Schema) -> Result<Connection> {
    let path = file_path(storage_url)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create SQLite storage directory '{}'", parent.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
        {
            Ok(file) => drop(file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("create SQLite storage '{}'", path.display()));
            }
        }
    }
    let mut connection = Connection::open(&path)
        .with_context(|| format!("open SQLite storage '{}'", path.display()))?;
    connection.busy_timeout(BUSY_TIMEOUT)?;
    // Write-ahead logging: a background snapshot writer and a session's own
    // save do not block each other's readers.
    let _: String =
        connection.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
    let latest = schema.latest_version();
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version > latest || version < 0 {
        bail!("unsupported SQLite storage schema version {version}");
    }
    if version < latest {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Another opener may have initialized or migrated the file while we
        // waited for the write lock. Recheck under that lock.
        let mut locked_version: i64 =
            tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if locked_version == 0 {
            let existing_objects: i64 = tx.query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type IN ('table', 'view', 'trigger') AND name NOT LIKE 'sqlite_%'",
                [],
                |row| row.get(0),
            )?;
            if existing_objects != 0 {
                bail!("refusing unversioned nonempty SQLite storage");
            }
        }
        while (0..latest).contains(&locked_version) {
            tx.execute_batch(schema.steps[locked_version as usize])?;
            let after: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
            if after != locked_version + 1 {
                bail!("schema step {locked_version} left user_version at {after}");
            }
            locked_version = after;
        }
        if locked_version != latest {
            bail!("unsupported SQLite storage schema version {locked_version}");
        }
        tx.commit()?;
    }
    Ok(connection)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCHEMA: Schema = Schema {
        steps: &[
            "CREATE TABLE a (id INTEGER PRIMARY KEY); PRAGMA user_version = 1;",
            "CREATE TABLE b (id INTEGER PRIMARY KEY); PRAGMA user_version = 2;",
        ],
    };

    struct TempFile(PathBuf);

    impl TempFile {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("engine-persist-{}", uuid::Uuid::new_v4())))
        }

        fn url(&self) -> String {
            format!("sqlite://{}", self.0.join("save.sqlite3").display())
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn a_new_file_gets_every_migration_step() {
        // Arrange
        let file = TempFile::new();

        // Act
        let connection = connect(&file.url(), &SCHEMA).unwrap();

        // Assert
        let version: i64 = connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        let tables: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('a', 'b')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!((version, tables), (2, 2));
    }

    #[test]
    fn a_file_from_a_newer_game_is_refused() {
        // Arrange
        let file = TempFile::new();
        connect(&file.url(), &SCHEMA)
            .unwrap()
            .pragma_update(None, "user_version", 3)
            .unwrap();

        // Act
        let error = connect(&file.url(), &SCHEMA).unwrap_err();

        // Assert
        assert_eq!(
            error.to_string(),
            "unsupported SQLite storage schema version 3"
        );
    }

    #[test]
    fn an_unversioned_file_with_tables_is_refused() {
        // Arrange
        let file = TempFile::new();
        fs::create_dir_all(&file.0).unwrap();
        Connection::open(file.0.join("save.sqlite3"))
            .unwrap()
            .execute_batch("CREATE TABLE foreign_data (x)")
            .unwrap();

        // Act
        let error = connect(&file.url(), &SCHEMA).unwrap_err();

        // Assert
        assert_eq!(
            error.to_string(),
            "refusing unversioned nonempty SQLite storage"
        );
    }

    #[test]
    fn relative_and_non_sqlite_urls_are_refused() {
        // Arrange
        let urls = ["sqlite:relative/save.sqlite3", "postgres://127.0.0.1/db"];

        // Act
        let errors: Vec<String> = urls
            .iter()
            .map(|url| format!("{:#}", file_path(url).unwrap_err()))
            .collect();

        // Assert
        assert!(errors[0].contains("absolute local file"), "{}", errors[0]);
        assert!(
            errors[1].contains("expected sqlite:/absolute/path"),
            "{}",
            errors[1]
        );
    }
}
