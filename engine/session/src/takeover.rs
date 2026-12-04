//! Taking over a live session: a newer login of the same account, or a
//! server restart, asks the session to save and leave.
//!
//! Every session holds a [`Takeover`]. The session's loop waits on it as its
//! highest-priority source ([`crate::Sources::takeover`]). Whoever wants the
//! session gone escalates ([`escalate`]): it asks, waits a grace period for
//! the game to report the session released, then forces the release (the
//! session drops whatever it awaits and runs its normal save-and-leave
//! path), and waits once more. A session that ignores even that is reported
//! [`Escalation::Stuck`]; what to do then (abort its task, release its
//! character without a save) is the game's decision.

use std::future::Future;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use tokio::sync::Notify;

#[derive(Debug, Default)]
struct Signals {
    /// Asks the session to save and leave.
    request: Notify,
    /// The request is a server restart, not a newer login.
    restart: AtomicBool,
    /// The session did not leave in time: drop whatever it awaits and run
    /// its normal save-and-leave path now.
    force: Notify,
    /// The task that runs the session, aborted when even a forced release
    /// does not complete.
    task: Mutex<Option<tokio::task::AbortHandle>>,
}

/// One live session's takeover signals.
///
/// Requests are stored as permits, so a session that is busy when the
/// request arrives still sees it on its next loop turn. Two handles are
/// equal only when they are the same signal.
#[derive(Debug, Clone, Default)]
pub struct Takeover(Arc<Signals>);

impl Takeover {
    /// Ask the session to save and leave.
    pub fn request(&self) {
        self.0.request.notify_one();
    }

    /// The server is restarting: ask the session to save and leave, and
    /// mark the request so the session can tell its client to reconnect
    /// quietly instead of showing a kick.
    pub fn request_restart(&self) {
        self.0.restart.store(true, Ordering::Release);
        self.0.request.notify_one();
    }

    /// Whether the request to leave is a server restart.
    pub fn is_restart(&self) -> bool {
        self.0.restart.load(Ordering::Acquire)
    }

    /// Completes once a takeover was requested (cancel-safe).
    pub async fn requested(&self) {
        self.0.request.notified().await;
    }

    /// Force the release of a session that did not answer the request.
    pub fn force(&self) {
        self.0.force.notify_one();
    }

    /// Completes once the release was forced (cancel-safe).
    pub async fn forced(&self) {
        self.0.force.notified().await;
    }

    /// Remember the task that runs this session.
    pub fn attach_task(&self, task: tokio::task::AbortHandle) {
        *lock(&self.0.task) = Some(task);
    }

    /// Abort the session's task, if one was attached.
    pub fn abort_task(&self) {
        if let Some(task) = lock(&self.0.task).take() {
            task.abort();
        }
    }
}

impl PartialEq for Takeover {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Takeover {}

impl crate::Signal for Takeover {
    async fn wait(&self) {
        self.requested().await
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// How a takeover ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Escalation {
    /// The sessions saved and left when asked.
    Released,
    /// The sessions left once their release was forced.
    ReleasedAfterForce,
    /// The sessions ignored even the forced release.
    Stuck,
}

/// Why the sessions are asked to leave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// A newer login of the same account takes over.
    Takeover,
    /// The server is restarting ([`Takeover::request_restart`]).
    Restart,
}

/// How often [`escalate`] asks the game whether the sessions are gone.
pub const RELEASE_POLL: Duration = Duration::from_millis(50);

/// Ask `sessions` to save and leave for `reason`; if `still_held` still
/// reports them after `grace`, force them; if it still does after
/// `force_grace`, report them stuck. `still_held` is the game's check (for
/// example: does any character of this account still have a live session?).
pub async fn escalate<F, Fut>(
    sessions: &[Takeover],
    reason: Reason,
    grace: Duration,
    force_grace: Duration,
    mut still_held: F,
) -> Escalation
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for session in sessions {
        match reason {
            Reason::Takeover => session.request(),
            Reason::Restart => session.request_restart(),
        }
    }
    if !held_after(grace, &mut still_held).await {
        return Escalation::Released;
    }
    for session in sessions {
        session.force();
    }
    if !held_after(force_grace, &mut still_held).await {
        return Escalation::ReleasedAfterForce;
    }
    Escalation::Stuck
}

/// Whether `still_held` still reports true once `grace` has passed.
async fn held_after<F, Fut>(grace: Duration, still_held: &mut F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + grace;
    loop {
        if !still_held().await {
            return false;
        }
        if tokio::time::Instant::now() >= deadline {
            return true;
        }
        tokio::time::sleep(RELEASE_POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    const GRACE: Duration = Duration::from_millis(200);

    #[test]
    fn handles_compare_by_identity() {
        // Arrange
        let first = Takeover::default();

        // Act
        let same = first.clone();
        let other = Takeover::default();

        // Assert
        assert_eq!(first, same);
        assert_ne!(first, other);
    }

    #[tokio::test]
    async fn a_request_made_while_the_session_is_busy_is_kept() {
        // Arrange
        let takeover = Takeover::default();

        // Act: the request comes before anyone waits.
        takeover.request();

        // Assert
        let seen = tokio::time::timeout(GRACE, takeover.requested()).await;
        assert!(seen.is_ok());
        assert!(!takeover.is_restart());
    }

    #[tokio::test]
    async fn a_restart_request_is_marked() {
        // Arrange
        let takeover = Takeover::default();

        // Act
        takeover.request_restart();

        // Assert
        assert!(takeover.is_restart());
        assert!(tokio::time::timeout(GRACE, takeover.requested())
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn a_session_that_leaves_when_asked_is_released() {
        // Arrange: the session leaves as soon as it is asked.
        let takeover = Takeover::default();
        let session = takeover.clone();
        let held = Arc::new(AtomicBool::new(true));
        let leaving = Arc::clone(&held);
        tokio::spawn(async move {
            session.requested().await;
            leaving.store(false, Ordering::SeqCst);
        });

        // Act
        let outcome = escalate(
            std::slice::from_ref(&takeover),
            Reason::Takeover,
            GRACE,
            GRACE,
            || {
                let held = Arc::clone(&held);
                async move { held.load(Ordering::SeqCst) }
            },
        )
        .await;

        // Assert
        assert_eq!(outcome, Escalation::Released);
    }

    #[tokio::test]
    async fn a_session_that_ignores_the_request_is_forced() {
        // Arrange: the session only reacts to a forced release.
        let takeover = Takeover::default();
        let session = takeover.clone();
        let held = Arc::new(AtomicBool::new(true));
        let leaving = Arc::clone(&held);
        tokio::spawn(async move {
            session.forced().await;
            leaving.store(false, Ordering::SeqCst);
        });

        // Act
        let outcome = escalate(
            std::slice::from_ref(&takeover),
            Reason::Takeover,
            GRACE,
            GRACE,
            || {
                let held = Arc::clone(&held);
                async move { held.load(Ordering::SeqCst) }
            },
        )
        .await;

        // Assert
        assert_eq!(outcome, Escalation::ReleasedAfterForce);
    }

    #[tokio::test]
    async fn a_session_that_ignores_everything_is_stuck() {
        // Arrange
        let takeover = Takeover::default();
        let checks = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&checks);

        // Act
        let outcome = escalate(&[takeover], Reason::Takeover, GRACE, GRACE, move || {
            counted.fetch_add(1, Ordering::SeqCst);
            async { true }
        })
        .await;

        // Assert: it asked again after the forced release.
        assert_eq!(outcome, Escalation::Stuck);
        assert!(checks.load(Ordering::SeqCst) >= 2);
    }

    #[tokio::test]
    async fn a_restart_asks_each_session_to_leave_quietly() {
        // Arrange
        let sessions = [Takeover::default(), Takeover::default()];

        // Act
        let outcome = escalate(&sessions, Reason::Restart, GRACE, GRACE, || async { false }).await;

        // Assert
        assert_eq!(outcome, Escalation::Released);
        assert!(sessions.iter().all(Takeover::is_restart));
    }

    #[tokio::test]
    async fn nothing_to_take_over_is_released_at_once() {
        // Arrange
        let sessions: [Takeover; 0] = [];

        // Act
        let outcome = escalate(&sessions, Reason::Takeover, GRACE, GRACE, || async {
            false
        })
        .await;

        // Assert
        assert_eq!(outcome, Escalation::Released);
    }
}
