//! Stopping the server gracefully.
//!
//! A stop request (SIGTERM, Ctrl-C) should not kill the process: the game
//! refuses new connections, asks every live session to save and leave
//! ([`crate::takeover::escalate`] with [`crate::takeover::Reason::Restart`]),
//! flushes its writes, and only then exits. Clients see a restart close
//! code and reconnect once the new process is up.

/// Completes on SIGTERM or Ctrl-C (Ctrl-C only where there is no SIGTERM).
pub async fn stop_requested() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = terminate.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(error) => {
                tracing::warn!(%error, "cannot watch SIGTERM; only Ctrl-C stops gracefully");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
