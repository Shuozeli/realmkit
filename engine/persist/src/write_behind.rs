//! Write-behind: gameplay queues durable state and never waits for storage.
//!
//! The game decides what a pending batch holds ([`Batch`]): usually the
//! latest snapshot per key (a newer snapshot replaces an older one before it
//! is written) and append-only rows kept in order. One background task
//! writes whatever is pending on a blocking thread, then takes the next
//! batch, so a burst of changes costs one write per key. A storage failure
//! never rejects state the game already accepted: it is logged, rows the
//! game marks unwritten are retried ahead of newer ones, and the next
//! [`WriteBehind::flush`] reports it.

use std::sync::{Arc, Mutex};

use anyhow::{anyhow, Result};
use tokio::sync::{mpsc, oneshot};

/// What a game's pending writes hold.
pub trait Batch: Default + Send + 'static {
    /// One queued change.
    type Item: Send;

    /// Fold one queued change into the pending batch.
    fn absorb(&mut self, item: Self::Item);

    fn is_empty(&self) -> bool;

    /// Put back `unwritten`, the part of an earlier batch that failed to
    /// write, ahead of everything absorbed since.
    fn requeue(&mut self, unwritten: Self);
}

/// The outcome of writing one batch.
pub struct Written<B> {
    /// The first failure, if any.
    pub result: std::result::Result<(), String>,
    /// What must be retried with the next batch (empty when nothing must).
    pub unwritten: B,
}

impl<B: Default> Written<B> {
    /// Everything was written, or nothing needs a retry.
    pub fn done(result: std::result::Result<(), String>) -> Self {
        Self {
            result,
            unwritten: B::default(),
        }
    }
}

#[derive(Debug)]
enum Wake {
    Hint,
    /// Answered only after every write queued before it has completed.
    Flush(oneshot::Sender<std::result::Result<(), String>>),
}

/// The queue side of a game's write-behind.
pub struct WriteBehind<B: Batch> {
    pending: Arc<Mutex<B>>,
    wake: mpsc::Sender<Wake>,
}

impl<B: Batch> Clone for WriteBehind<B> {
    fn clone(&self) -> Self {
        Self {
            pending: Arc::clone(&self.pending),
            wake: self.wake.clone(),
        }
    }
}

impl<B: Batch> WriteBehind<B> {
    /// Start the writer task on the current Tokio runtime. `write` runs on a
    /// blocking thread with each batch.
    pub fn start<W>(write: W) -> Self
    where
        W: Fn(B) -> Written<B> + Send + Sync + 'static,
    {
        let pending = Arc::new(Mutex::new(B::default()));
        let worker_pending = Arc::clone(&pending);
        let write = Arc::new(write);
        // A wake-up is only a hint: the pending batch already holds every
        // change, so one queued hint is enough.
        let (wake, mut wakes) = mpsc::channel(1);
        tokio::spawn(async move {
            let mut first_failure: Option<String> = None;
            while let Some(wake) = wakes.recv().await {
                let batch = std::mem::take(&mut *lock(&worker_pending));
                if !batch.is_empty() {
                    let write = Arc::clone(&write);
                    let result = match tokio::task::spawn_blocking(move || write(batch)).await {
                        Ok(written) => {
                            if !written.unwritten.is_empty() {
                                lock(&worker_pending).requeue(written.unwritten);
                            }
                            written.result
                        }
                        Err(error) => Err(format!("write-behind writer panicked: {error}")),
                    };
                    if let Err(error) = result {
                        tracing::warn!(%error, "write-behind batch failed");
                        first_failure.get_or_insert(error);
                    }
                }
                if let Wake::Flush(reply) = wake {
                    let _ = reply.send(first_failure.clone().map_or(Ok(()), Err));
                }
            }
        });
        Self { pending, wake }
    }

    /// Queue one change; it is written soon, without waiting here.
    pub fn queue(&self, item: B::Item) {
        lock(&self.pending).absorb(item);
        let _ = self.wake.try_send(Wake::Hint);
    }

    /// Wait until every change queued so far has been written. A storage
    /// completion barrier for shutdown and tests: an error when any write
    /// since the writer started has failed.
    pub async fn flush(&self) -> Result<()> {
        let (reply, ack) = oneshot::channel();
        self.wake
            .send(Wake::Flush(reply))
            .await
            .map_err(|_| anyhow!("write-behind writer stopped before flush"))?;
        ack.await
            .map_err(|_| anyhow!("write-behind writer dropped the flush acknowledgement"))?
            .map_err(|error| anyhow!(error))
    }
}

fn lock<B>(pending: &Mutex<B>) -> std::sync::MutexGuard<'_, B> {
    pending
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// The latest value per key, plus log rows kept in order.
    #[derive(Debug, Default, Clone, PartialEq)]
    struct Pending {
        latest: BTreeMap<&'static str, u32>,
        log: Vec<u32>,
    }

    enum Change {
        Set(&'static str, u32),
        Log(u32),
    }

    impl Batch for Pending {
        type Item = Change;

        fn absorb(&mut self, item: Change) {
            match item {
                Change::Set(key, value) => {
                    self.latest.insert(key, value);
                }
                Change::Log(row) => self.log.push(row),
            }
        }

        fn is_empty(&self) -> bool {
            self.latest.is_empty() && self.log.is_empty()
        }

        fn requeue(&mut self, unwritten: Self) {
            let newer = std::mem::replace(&mut self.log, unwritten.log);
            self.log.extend(newer);
        }
    }

    /// A writer that records every batch it was given.
    fn recording(written: Arc<Mutex<Vec<Pending>>>) -> impl Fn(Pending) -> Written<Pending> {
        move |batch| {
            written.lock().unwrap().push(batch);
            Written::done(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_flush_returns_after_every_queued_change_is_written() {
        // Arrange
        let written = Arc::new(Mutex::new(Vec::new()));
        let writer = WriteBehind::start(recording(Arc::clone(&written)));
        writer.queue(Change::Set("甲", 1));
        writer.queue(Change::Log(7));

        // Act
        let flushed = writer.flush().await;

        // Assert
        assert!(flushed.is_ok());
        let all: Vec<Pending> = written.lock().unwrap().clone();
        let latest: Vec<u32> = all
            .iter()
            .filter_map(|b| b.latest.get("甲").copied())
            .collect();
        let log: Vec<u32> = all.iter().flat_map(|b| b.log.clone()).collect();
        assert_eq!((latest, log), (vec![1], vec![7]));
    }

    #[tokio::test]
    async fn changes_queued_before_a_write_collapse_to_the_latest() {
        // Arrange: the writer is not running yet, so nothing is taken early.
        let pending = Arc::new(Mutex::new(Pending::default()));
        let (wake, _wakes) = mpsc::channel(1);
        let writer = WriteBehind {
            pending: Arc::clone(&pending),
            wake,
        };

        // Act
        writer.queue(Change::Set("甲", 1));
        writer.queue(Change::Set("甲", 2));
        writer.queue(Change::Set("乙", 5));

        // Assert
        let pending = pending.lock().unwrap().clone();
        assert_eq!(
            pending.latest.into_iter().collect::<Vec<_>>(),
            [("乙", 5), ("甲", 2)]
        );
    }

    #[tokio::test]
    async fn queueing_keeps_at_most_one_wake_up() {
        // Arrange
        let (wake, mut wakes) = mpsc::channel(1);
        let writer = WriteBehind {
            pending: Arc::new(Mutex::new(Pending::default())),
            wake,
        };

        // Act
        for value in 0..10 {
            writer.queue(Change::Set("甲", value));
        }

        // Assert
        assert!(matches!(wakes.try_recv(), Ok(Wake::Hint)));
        assert!(wakes.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_failed_write_is_reported_by_the_next_flush() {
        // Arrange
        let writer = WriteBehind::start(|_batch: Pending| Written::done(Err("disk full".into())));
        writer.queue(Change::Set("甲", 1));

        // Act
        let flushed = writer.flush().await;

        // Assert
        assert_eq!(flushed.unwrap_err().to_string(), "disk full");
    }

    #[tokio::test]
    async fn unwritten_rows_are_retried_by_the_next_wake_up() {
        // Arrange: the first write fails and gives its log row back.
        let attempts = Arc::new(Mutex::new(Vec::<Vec<u32>>::new()));
        let recorded = Arc::clone(&attempts);
        let writer = WriteBehind::start(move |batch: Pending| {
            let mut attempts = recorded.lock().unwrap();
            attempts.push(batch.log.clone());
            if attempts.len() == 1 {
                return Written {
                    result: Err("busy".into()),
                    unwritten: Pending {
                        log: batch.log,
                        ..Pending::default()
                    },
                };
            }
            Written::done(Ok(()))
        });
        writer.queue(Change::Log(1));

        // Act: the flush is the next wake-up.
        let flushed = writer.flush().await;

        // Assert: retried once; the failure stays reported.
        assert_eq!(*attempts.lock().unwrap(), [vec![1], vec![1]]);
        assert_eq!(flushed.unwrap_err().to_string(), "busy");
    }

    #[tokio::test]
    async fn an_empty_flush_writes_nothing() {
        // Arrange
        let written = Arc::new(Mutex::new(Vec::new()));
        let writer = WriteBehind::start(recording(Arc::clone(&written)));

        // Act
        let flushed = writer.flush().await;

        // Assert
        assert!(flushed.is_ok());
        assert!(written.lock().unwrap().is_empty());
    }
}
