//! The storage writer: one thread that runs a game's storage jobs in order.
//!
//! Game state lives with its owner, which must never wait for storage. When
//! the owner needs a write (or a read) to finish before it can answer a
//! player (a trade's commit, a ranking), it submits a job here and goes on;
//! the job runs on the writer's own thread, and its result is handed to the
//! job's `done` callback on that thread, which usually posts it back to the
//! owner as an event. Jobs run one at a time, in submission order, so two
//! commits never race each other for the database.
//!
//! [`Writer::run`] awaits a job's result directly, for code that still
//! waits in place.

use std::sync::mpsc;
use std::thread;

use anyhow::{anyhow, Result};
use tokio::sync::oneshot;

type Job = Box<dyn FnOnce() + Send>;

/// The submitting side of the storage writer; clones share one thread.
#[derive(Clone)]
pub struct Writer {
    jobs: mpsc::Sender<Job>,
}

impl Writer {
    /// Start the writer thread. It ends when every `Writer` is dropped.
    pub fn start(name: &str) -> Result<Self> {
        let (jobs, queue) = mpsc::channel::<Job>();
        thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                for job in queue {
                    job();
                }
            })
            .map_err(|error| anyhow!("start the storage writer: {error}"))?;
        Ok(Self { jobs })
    }

    /// Run `work` on the writer thread after every job submitted before it,
    /// then call `done` with its result there. False when the writer has
    /// stopped (the job is dropped).
    pub fn submit<T, W, D>(&self, work: W, done: D) -> bool
    where
        W: FnOnce() -> T + Send + 'static,
        D: FnOnce(T) + Send + 'static,
    {
        self.jobs.send(Box::new(move || done(work()))).is_ok()
    }

    /// Run `work` on the writer thread and wait for its result.
    pub async fn run<T, W>(&self, work: W) -> Result<T>
    where
        T: Send + 'static,
        W: FnOnce() -> T + Send + 'static,
    {
        let (result, answer) = oneshot::channel();
        if !self.submit(work, move |value| {
            let _ = result.send(value);
        }) {
            return Err(anyhow!("the storage writer has stopped"));
        }
        answer
            .await
            .map_err(|_| anyhow!("the storage writer dropped a job"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn jobs_run_in_submission_order() {
        // Arrange
        let writer = Writer::start("test-writer").unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));

        // Act
        for value in 0..5 {
            let order = Arc::clone(&order);
            writer.submit(
                move || value,
                move |value| order.lock().unwrap().push(value),
            );
        }
        writer.run(|| ()).await.unwrap();

        // Assert
        assert_eq!(*order.lock().unwrap(), [0, 1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn run_returns_the_job_s_result() {
        // Arrange
        let writer = Writer::start("test-writer").unwrap();

        // Act
        let value = writer.run(|| 6 * 7).await;

        // Assert
        assert_eq!(value.unwrap(), 42);
    }

    #[tokio::test]
    async fn done_receives_the_result_off_the_caller_s_task() {
        // Arrange: the owner gets results as events on a channel.
        let writer = Writer::start("test-writer").unwrap();
        let (events, mut inbox) = tokio::sync::mpsc::unbounded_channel();

        // Act
        let submitted = writer.submit(
            || "committed",
            move |result| {
                let _ = events.send(result);
            },
        );

        // Assert
        assert!(submitted);
        assert_eq!(inbox.recv().await, Some("committed"));
    }

    #[tokio::test]
    async fn the_writer_runs_jobs_on_its_own_thread() {
        // Arrange
        let writer = Writer::start("storage-writer-name").unwrap();

        // Act
        let name = writer
            .run(|| thread::current().name().map(str::to_owned))
            .await
            .unwrap();

        // Assert
        assert_eq!(name.as_deref(), Some("storage-writer-name"));
    }
}
