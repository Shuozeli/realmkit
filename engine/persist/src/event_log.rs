//! Standalone SQLite WAL-backed asynchronous event log.
//!
//! Keeps high-frequency per-entity audit/activity logs out of the primary
//! player save blob and off the game-state owner thread:
//!
//! - Appends enqueue onto a bounded channel and are committed in batches on a
//!   dedicated background thread (`journal_mode = WAL`, `synchronous = NORMAL`)
//!   every `flush_interval` (default 50 ms), or immediately before any read,
//!   rename, or explicit [`EventLog::flush`].
//! - Indexed by `PRIMARY KEY (entity_id, seq) WITHOUT ROWID` and a secondary
//!   `(entity_id, category, seq DESC)` index for zero-scan pagination.
//! - Tail-prunes each entity automatically once its retained count exceeds
//!   `max_retained_per_entity + prune_slack`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{mpsc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rusqlite::{params, Connection};

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS event_log (
    entity_id TEXT    NOT NULL,
    seq       INTEGER NOT NULL,
    at_ms     INTEGER NOT NULL,
    category  INTEGER NOT NULL,
    kind      INTEGER NOT NULL,
    payload   BLOB    NOT NULL,
    PRIMARY KEY (entity_id, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_event_log_cat
    ON event_log (entity_id, category, seq DESC);
";

/// Configuration for [`EventLog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventLogConfig {
    /// Maximum time a batch waits before being committed to SQLite WAL.
    pub flush_interval: Duration,
    /// Bounded command channel capacity between game threads and the writer.
    pub channel_capacity: usize,
    /// Maximum retained events per entity (`0` disables tail pruning).
    pub max_retained_per_entity: usize,
    /// Extra rows tolerated past `max_retained_per_entity` before pruning runs.
    pub prune_slack: u64,
}

impl Default for EventLogConfig {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_millis(50),
            channel_capacity: 2_048,
            max_retained_per_entity: 1_000,
            prune_slack: 200,
        }
    }
}

/// Input event to append (sequence number is assigned automatically).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewEvent {
    pub at_ms: i64,
    pub category: u16,
    pub kind: u16,
    pub payload: Vec<u8>,
}

/// One stored event record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventRecord {
    pub seq: u64,
    pub at_ms: i64,
    pub category: u16,
    pub kind: u16,
    pub payload: Vec<u8>,
}

/// One page returned by [`EventLog::query_page`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventPage {
    pub records: Vec<EventRecord>,
    /// Pass as `before_seq` to fetch the next older page (`0` when exhausted).
    pub next_before_seq: u64,
    /// Total rows currently retained for this entity (or category filter).
    pub retained: u32,
}

enum Command {
    AppendBatch {
        entity_id: String,
        records: Vec<EventRecord>,
    },
    QueryPage {
        entity_id: String,
        before_seq: u64,
        limit: usize,
        category: Option<u16>,
        reply: mpsc::SyncSender<EventPage>,
    },
    MaxSeq {
        entity_id: String,
        reply: mpsc::SyncSender<u64>,
    },
    Rename {
        old_id: String,
        new_id: String,
        reply: mpsc::SyncSender<()>,
    },
    Flush {
        reply: mpsc::SyncSender<()>,
    },
}

/// Handle to a standalone WAL-backed event log writer thread.
#[derive(Debug)]
pub struct EventLog {
    tx: mpsc::SyncSender<Command>,
    next_seqs: Mutex<HashMap<String, u64>>,
}

impl EventLog {
    /// Open (or create) a durable SQLite WAL event log at `path`.
    pub fn open_path(path: &Path, config: EventLogConfig) -> Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("create event log dir {}", parent.display()))?;
            }
        }
        let conn = Connection::open(path)
            .with_context(|| format!("open event log sqlite {}", path.display()))?;
        Self::start_with_connection(conn, config)
    }

    /// Open an isolated in-memory SQLite event log (for tests).
    pub fn open_in_memory(config: EventLogConfig) -> Result<Self> {
        let conn = Connection::open_in_memory().context("open in-memory event log sqlite")?;
        Self::start_with_connection(conn, config)
    }

    fn start_with_connection(conn: Connection, config: EventLogConfig) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "busy_timeout", 5_000i64)?;
        conn.execute_batch(SCHEMA_SQL)?;

        let (tx, rx) = mpsc::sync_channel::<Command>(config.channel_capacity.max(1));
        std::thread::Builder::new()
            .name("realmkit-event-log".into())
            .spawn(move || writer_loop(conn, rx, config))
            .context("spawn event log writer thread")?;

        Ok(Self {
            tx,
            next_seqs: Mutex::new(HashMap::new()),
        })
    }

    /// Enqueue a batch of events for `entity_id` without blocking on disk I/O.
    /// Assigns strictly increasing `seq` values per entity and returns the
    /// assigned records.
    pub fn append_batch(&self, entity_id: &str, events: Vec<NewEvent>) -> Vec<EventRecord> {
        if events.is_empty() {
            return Vec::new();
        }
        let start_seq = self.reserve_seqs(entity_id, events.len() as u64);
        let records: Vec<EventRecord> = events
            .into_iter()
            .enumerate()
            .map(|(idx, ev)| EventRecord {
                seq: start_seq + idx as u64,
                at_ms: ev.at_ms,
                category: ev.category,
                kind: ev.kind,
                payload: ev.payload,
            })
            .collect();
        if let Err(err) = self.tx.try_send(Command::AppendBatch {
            entity_id: entity_id.to_owned(),
            records: records.clone(),
        }) {
            tracing::warn!(entity = %entity_id, %err, "event log queue full; dropping batch");
        }
        records
    }

    /// Query one page of events for `entity_id` in descending `seq` order.
    /// Pending writes are flushed first so reads always see prior appends.
    pub fn query_page(
        &self,
        entity_id: &str,
        before_seq: u64,
        limit: usize,
        category: Option<u16>,
    ) -> EventPage {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        if self
            .tx
            .send(Command::QueryPage {
                entity_id: entity_id.to_owned(),
                before_seq,
                limit: limit.max(1),
                category,
                reply: reply_tx,
            })
            .is_err()
        {
            return EventPage {
                records: Vec::new(),
                next_before_seq: 0,
                retained: 0,
            };
        }
        reply_rx.recv().unwrap_or(EventPage {
            records: Vec::new(),
            next_before_seq: 0,
            retained: 0,
        })
    }

    /// Rename an entity's log rows atomically.
    pub fn rename_entity(&self, old_id: &str, new_id: &str) {
        if old_id == new_id {
            return;
        }
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        if self
            .tx
            .send(Command::Rename {
                old_id: old_id.to_owned(),
                new_id: new_id.to_owned(),
                reply: reply_tx,
            })
            .is_ok()
        {
            let _ = reply_rx.recv();
        }
        let mut seqs = self
            .next_seqs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(next) = seqs.remove(old_id) {
            seqs.insert(new_id.to_owned(), next);
        }
    }

    /// Wait until all previously queued appends are committed to SQLite WAL.
    pub fn flush(&self) {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        if self.tx.send(Command::Flush { reply: reply_tx }).is_ok() {
            let _ = reply_rx.recv();
        }
    }

    fn reserve_seqs(&self, entity_id: &str, count: u64) -> u64 {
        let mut seqs = self
            .next_seqs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(next) = seqs.get_mut(entity_id) {
            let start = *next;
            *next = next.saturating_add(count);
            return start;
        }
        drop(seqs);

        let max_existing = self.query_max_seq(entity_id);
        let mut seqs = self
            .next_seqs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = seqs
            .entry(entity_id.to_owned())
            .or_insert(max_existing.saturating_add(1));
        let start = *entry;
        *entry = entry.saturating_add(count);
        start
    }

    fn query_max_seq(&self, entity_id: &str) -> u64 {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        if self
            .tx
            .send(Command::MaxSeq {
                entity_id: entity_id.to_owned(),
                reply: reply_tx,
            })
            .is_err()
        {
            return 0;
        }
        reply_rx.recv().unwrap_or(0)
    }
}

fn writer_loop(mut conn: Connection, rx: mpsc::Receiver<Command>, config: EventLogConfig) {
    let mut pending: Vec<(String, Vec<EventRecord>)> = Vec::new();
    let mut pending_since: Option<Instant> = None;
    let mut writes_since_prune: HashMap<String, u64> = HashMap::new();

    loop {
        let cmd = match pending_since {
            Some(since) => {
                let remaining = config.flush_interval.saturating_sub(since.elapsed());
                match rx.recv_timeout(remaining) {
                    Ok(cmd) => Some(cmd),
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        flush_pending(&mut conn, &mut pending, &mut writes_since_prune, config);
                        pending_since = None;
                        continue;
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => None,
                }
            }
            None => rx.recv().ok(),
        };

        let Some(cmd) = cmd else {
            flush_pending(&mut conn, &mut pending, &mut writes_since_prune, config);
            break;
        };

        match cmd {
            Command::AppendBatch { entity_id, records } => {
                if pending_since.is_none() {
                    pending_since = Some(Instant::now());
                }
                pending.push((entity_id, records));
            }
            Command::QueryPage {
                entity_id,
                before_seq,
                limit,
                category,
                reply,
            } => {
                flush_pending(&mut conn, &mut pending, &mut writes_since_prune, config);
                pending_since = None;
                let page = query_page_sql(&conn, &entity_id, before_seq, limit, category);
                let _ = reply.send(page);
            }
            Command::MaxSeq { entity_id, reply } => {
                flush_pending(&mut conn, &mut pending, &mut writes_since_prune, config);
                pending_since = None;
                let max_seq: i64 = conn
                    .query_row(
                        "SELECT COALESCE(MAX(seq), 0) FROM event_log WHERE entity_id = ?1",
                        params![entity_id],
                        |row| row.get(0),
                    )
                    .unwrap_or(0);
                let _ = reply.send(max_seq.max(0) as u64);
            }
            Command::Rename {
                old_id,
                new_id,
                reply,
            } => {
                flush_pending(&mut conn, &mut pending, &mut writes_since_prune, config);
                pending_since = None;
                let _ = conn.execute(
                    "UPDATE event_log SET entity_id = ?2 WHERE entity_id = ?1",
                    params![old_id, new_id],
                );
                let _ = reply.send(());
            }
            Command::Flush { reply } => {
                flush_pending(&mut conn, &mut pending, &mut writes_since_prune, config);
                pending_since = None;
                let _ = reply.send(());
            }
        }
    }
}

fn flush_pending(
    conn: &mut Connection,
    pending: &mut Vec<(String, Vec<EventRecord>)>,
    writes_since_prune: &mut HashMap<String, u64>,
    config: EventLogConfig,
) {
    if pending.is_empty() {
        return;
    }
    let batch = std::mem::take(pending);
    let tx = match conn.transaction() {
        Ok(tx) => tx,
        Err(err) => {
            tracing::warn!(%err, "event log transaction start failed");
            return;
        }
    };
    {
        let mut insert = match tx.prepare_cached(
            "INSERT OR REPLACE INTO event_log (entity_id, seq, at_ms, category, kind, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        ) {
            Ok(stmt) => stmt,
            Err(err) => {
                tracing::warn!(%err, "event log prepare failed");
                return;
            }
        };
        for (entity_id, records) in &batch {
            for rec in records {
                let _ = insert.execute(params![
                    entity_id,
                    rec.seq as i64,
                    rec.at_ms,
                    i64::from(rec.category),
                    i64::from(rec.kind),
                    &rec.payload,
                ]);
            }
            let counter = writes_since_prune.entry(entity_id.clone()).or_insert(0);
            *counter = counter.saturating_add(records.len() as u64);
        }
    }
    if config.max_retained_per_entity > 0 {
        let cap = config.max_retained_per_entity as i64;
        let to_prune: Vec<String> = writes_since_prune
            .iter()
            .filter(|(_, &count)| count >= config.prune_slack)
            .map(|(id, _)| id.clone())
            .collect();
        for entity_id in to_prune {
            writes_since_prune.insert(entity_id.clone(), 0);
            let _ = tx.execute(
                "DELETE FROM event_log
                 WHERE entity_id = ?1
                   AND seq < COALESCE(
                       (SELECT seq FROM event_log WHERE entity_id = ?1 ORDER BY seq DESC LIMIT 1 OFFSET ?2),
                       0
                   )",
                params![entity_id, cap - 1],
            );
        }
    }
    if let Err(err) = tx.commit() {
        tracing::warn!(%err, "event log commit failed");
    }
}

fn query_page_sql(
    conn: &Connection,
    entity_id: &str,
    before_seq: u64,
    limit: usize,
    category: Option<u16>,
) -> EventPage {
    let fetch_limit = (limit + 1) as i64;
    let upper = if before_seq == 0 {
        i64::MAX
    } else {
        before_seq as i64
    };
    let mut records = Vec::with_capacity(limit + 1);
    let retained: i64 = match category {
        Some(cat) => {
            if let Ok(mut stmt) = conn.prepare_cached(
                "SELECT seq, at_ms, category, kind, payload
                 FROM event_log
                 WHERE entity_id = ?1 AND category = ?2 AND seq < ?3
                 ORDER BY seq DESC
                 LIMIT ?4",
            ) {
                if let Ok(rows) = stmt.query_map(
                    params![entity_id, i64::from(cat), upper, fetch_limit],
                    row_to_record,
                ) {
                    for rec in rows.flatten() {
                        records.push(rec);
                    }
                }
            }
            conn.query_row(
                "SELECT COUNT(*) FROM event_log WHERE entity_id = ?1 AND category = ?2",
                params![entity_id, i64::from(cat)],
                |row| row.get(0),
            )
            .unwrap_or(0)
        }
        None => {
            if let Ok(mut stmt) = conn.prepare_cached(
                "SELECT seq, at_ms, category, kind, payload
                 FROM event_log
                 WHERE entity_id = ?1 AND seq < ?2
                 ORDER BY seq DESC
                 LIMIT ?3",
            ) {
                if let Ok(rows) =
                    stmt.query_map(params![entity_id, upper, fetch_limit], row_to_record)
                {
                    for rec in rows.flatten() {
                        records.push(rec);
                    }
                }
            }
            conn.query_row(
                "SELECT COUNT(*) FROM event_log WHERE entity_id = ?1",
                params![entity_id],
                |row| row.get(0),
            )
            .unwrap_or(0)
        }
    };

    let has_more = records.len() > limit;
    records.truncate(limit);
    let next_before_seq = if has_more {
        records.last().map_or(0, |r| r.seq)
    } else {
        0
    };
    EventPage {
        records,
        next_before_seq,
        retained: retained.max(0) as u32,
    }
}

fn row_to_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<EventRecord> {
    Ok(EventRecord {
        seq: row.get::<_, i64>(0)?.max(0) as u64,
        at_ms: row.get(1)?,
        category: row.get::<_, i64>(2)?.clamp(0, i64::from(u16::MAX)) as u16,
        kind: row.get::<_, i64>(3)?.clamp(0, i64::from(u16::MAX)) as u16,
        payload: row.get(4)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_paginate_filter_rename_and_prune() {
        let log = EventLog::open_in_memory(EventLogConfig {
            flush_interval: Duration::from_millis(5),
            channel_capacity: 64,
            max_retained_per_entity: 5,
            prune_slack: 3,
        })
        .unwrap();

        let batch: Vec<NewEvent> = (1..=8)
            .map(|i| NewEvent {
                at_ms: i * 100,
                category: if i % 2 == 0 { 2 } else { 1 },
                kind: i as u16,
                payload: format!("ev-{i}").into_bytes(),
            })
            .collect();
        let written = log.append_batch("alice", batch);
        assert_eq!(written.len(), 8);
        assert_eq!(written[0].seq, 1);
        assert_eq!(written[7].seq, 8);

        // Flush triggers pruning to max_retained_per_entity = 5 (seqs 4..=8).
        log.flush();
        let page1 = log.query_page("alice", 0, 3, None);
        assert_eq!(page1.retained, 5);
        assert_eq!(
            page1.records.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![8, 7, 6]
        );
        assert_eq!(page1.next_before_seq, 6);

        let page2 = log.query_page("alice", page1.next_before_seq, 3, None);
        assert_eq!(
            page2.records.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![5, 4]
        );
        assert_eq!(page2.next_before_seq, 0);

        // Category filter (category == 2 among 4..=8 => 8, 6, 4).
        let cat_page = log.query_page("alice", 0, 10, Some(2));
        assert_eq!(
            cat_page.records.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![8, 6, 4]
        );

        // Rename preserves history and sequence continuity.
        log.rename_entity("alice", "alice2");
        assert_eq!(log.query_page("alice", 0, 10, None).retained, 0);
        let more = log.append_batch(
            "alice2",
            vec![NewEvent {
                at_ms: 900,
                category: 1,
                kind: 9,
                payload: b"ev-9".to_vec(),
            }],
        );
        assert_eq!(more[0].seq, 9);
    }
}
