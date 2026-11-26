// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! A deadline for the remote work one caller waits on.
//!
//! A command that transfers (a push, a sync) waits for a lost connection for as long as the
//! reconnect attempts last. A caller that must answer in a bounded time (a mount answering one
//! kernel request, or asking the server what a command must know before it transfers) runs its
//! work inside [`scope`] instead. The transport then ends the waits it makes on that caller's
//! behalf (for a reconnect in progress, between reconnect attempts, for a handshake, for the
//! answer to a command or to a call that only asks) once the deadline has passed, and fails
//! the work as disconnected.
//!
//! The deadline only ends waits. It never abandons a command half written to a stream that
//! other commands share, and a caller that gives up leaves the connection as it found it: the
//! next caller, with or without a deadline, tries to reconnect again.

use std::time::Duration;
use std::time::Instant;

tokio::task_local! {
    static DEADLINE: Instant;
}

/// Run `work` with `deadline` for the remote waits made on its behalf. The deadline is that of
/// the task polling `work`: hand it to a task spawned for the same caller with [`current`].
pub async fn scope<F: Future>(deadline: Instant, work: F) -> F::Output {
    DEADLINE.scope(deadline, work).await
}

/// The deadline of the calling task, if its caller set one.
pub fn current() -> Option<Instant> {
    DEADLINE.try_with(|deadline| *deadline).ok()
}

/// Run `work` under `deadline` when there is one, as it is when there is none.
pub async fn scope_with<F: Future>(deadline: Option<Instant>, work: F) -> F::Output {
    match deadline {
        Some(deadline) => scope(deadline, work).await,
        None => work.await,
    }
}

/// Whether the calling task has a deadline and it has passed.
pub fn expired() -> bool {
    current().is_some_and(|deadline| Instant::now() >= deadline)
}

/// How long the calling task may still wait: `None` without a deadline, zero once it passed.
pub fn remaining() -> Option<Duration> {
    current().map(|deadline| deadline.saturating_duration_since(Instant::now()))
}

/// Wait for `wait`, which must be safe to drop unfinished, until the calling task's deadline:
/// `None` when the deadline passed first.
pub async fn wait<F: Future>(wait: F) -> Option<F::Output> {
    match current() {
        Some(deadline) => tokio::time::timeout_at(deadline.into(), wait).await.ok(),
        None => Some(wait.await),
    }
}

/// Remotes that a caller with a deadline gave up waiting for, and that nothing has connected
/// to since, each under the URL its connection (QUIC or gRPC) names it by. The first such
/// caller makes reconnect attempts until its deadline. While the remote stays away each later
/// one makes a single attempt, so that a long outage fails every request quickly and one
/// attempt finds the remote when it is back.
static AWAY: parking_lot::Mutex<Vec<String>> = parking_lot::Mutex::new(Vec::new());

pub(crate) fn is_away(remote_url: &str) -> bool {
    AWAY.lock().iter().any(|away| away == remote_url)
}

pub(crate) fn set_away(remote_url: &str, away: bool) {
    let mut remotes = AWAY.lock();
    let listed = remotes.iter().position(|listed| listed == remote_url);
    match (away, listed) {
        (true, None) => remotes.push(remote_url.to_string()),
        (false, Some(listed)) => {
            remotes.swap_remove(listed);
        }
        _ => {}
    }
}

/// Why a caller stops trying to reconnect.
pub(crate) enum GaveUp {
    /// The reconnect attempts are spent: the connection is given up for good.
    Exhausted,
    /// The caller's deadline does not allow another attempt: the connection is left as it
    /// is, for the next caller to reconnect.
    Deadline,
}

/// Before another reconnect attempt: wait out the backoff, or say why there is no other
/// attempt. A caller with a deadline stops at its deadline or with the last attempt,
/// whichever comes first, and after one attempt when the remote was `away` already.
pub(crate) async fn next_attempt(
    retry: &mut crate::util::Retry,
    deadline: Option<Instant>,
    away: bool,
) -> Result<(), GaveUp> {
    let Some(deadline) = deadline else {
        return if retry.wait().await {
            Ok(())
        } else {
            Err(GaveUp::Exhausted)
        };
    };
    if away {
        return Err(GaveUp::Deadline);
    }
    match tokio::time::timeout_at(deadline.into(), retry.wait()).await {
        Ok(true) if Instant::now() < deadline => Ok(()),
        _ => Err(GaveUp::Deadline),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn no_deadline_waits_to_the_end() {
        assert!(current().is_none());
        assert!(!expired());
        assert_eq!(wait(async { 7 }).await, Some(7));
    }

    #[tokio::test]
    async fn a_wait_ends_at_the_deadline_and_the_deadline_stays_with_its_task() {
        let deadline = Instant::now() + Duration::from_millis(50);
        scope(deadline, async {
            assert_eq!(current(), Some(deadline));
            assert_eq!(wait(async { 7 }).await, Some(7));
            let started = Instant::now();
            assert!(wait(std::future::pending::<()>()).await.is_none());
            assert!(started.elapsed() < Duration::from_secs(5));
            assert!(expired());
            assert_eq!(remaining(), Some(Duration::ZERO));
            // A task spawned from here is another caller unless it is handed the deadline.
            #[allow(clippy::disallowed_methods)]
            let spawned = tokio::spawn(async { current() }).await.expect("join");
            assert!(spawned.is_none());
            #[allow(clippy::disallowed_methods)]
            let handed = tokio::spawn(scope_with(current(), async { current() }))
                .await
                .expect("join");
            assert_eq!(handed, Some(deadline));
        })
        .await;
    }
}
