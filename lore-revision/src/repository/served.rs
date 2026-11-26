// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! A process serving a mounted workspace holds the repository lock for as long as the mount
//! lives, so no other process can open the repository. Instead of handing the lock over, the
//! serving process (the owner) runs the commands other processes ask for against its own
//! stores. This module is the seam between the provider (FUSE, `ProjFS`), which knows the
//! state of the filesystem it serves, and the transport, which the CLI supplies.
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use futures::future::BoxFuture;
use lore_base::error::Disconnected;
use lore_base::lore_spawn;
use tokio::sync::Mutex;

use super::RepositoryContext;
use crate::lore_error;

/// Why a provider will not let a command run now.
pub enum Refusal {
    /// Files are open for writing: what a command hashed could change under it. A writer's
    /// `close` can return before the provider hears of it, so this may clear in a moment.
    Writers(String),
    /// The provider cannot tell what the filesystem holds (a change it failed to record,
    /// a projection it failed to bring up to date).
    Unknown(String),
}

/// What a command does to the workspace, and so what the provider has to guarantee before
/// it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fence {
    /// It reports or records what the working tree holds (status, stage, commit): no file
    /// may be open for writing, or what the command hashed could change under it.
    Recorded,
    /// It moves the workspace to another branch or revision. Which open files stand in the
    /// way is known only once the target is: the transition asks with
    /// [`Provider::begin_transition`].
    Moved,
}

/// What a provider does around each command, with the command gate held.
pub trait Provider: Send + Sync + 'static {
    /// Bring the staged state up to date with the changes made through the mount, or refuse:
    /// a command must not run while the provider cannot tell what the filesystem holds.
    fn before(&self, fence: Fence) -> BoxFuture<'_, Result<(), Refusal>>;
    /// Whether the provider can move the served workspace to another revision: replace what
    /// it projects and make the operating system forget what it cached of the old one.
    fn transitions(&self) -> bool {
        false
    }
    /// The workspace is about to move to another revision. Returns the workspace paths of
    /// the files that are open through the mount. From here until [`Provider::after`] no
    /// file is opened, so a file that is not in the list is not read across the move.
    fn begin_transition(&self) -> Result<Vec<String>, String> {
        Err("this mount cannot move to another revision while it is served".into())
    }
    /// Bring the projection up to date with the anchors the command left behind. After a
    /// transition, also make sure nothing read through the mount from here on is content
    /// of the revision it left.
    fn after(&self) -> BoxFuture<'_, Result<(), String>>;
    /// The command did not get as far as [`Provider::after`]: what the mount serves is no
    /// longer known to match the anchors.
    fn abandon(&self) {}
    /// The `ProjFS` provider, which alone knows what of the workspace is on disk and how to
    /// replace it: a move of the workspace it serves is made with it.
    #[cfg(all(target_family = "windows", feature = "vfs"))]
    fn projection(&self) -> Option<&crate::projfs::serve::Provider> {
        None
    }
}

tokio::task_local! {
    /// The provider of the mount the running command was sent to.
    static SERVING: Arc<dyn Provider>;
}

/// Run `command` as a command of the mount `provider` serves.
pub async fn scope<F: Future>(provider: Arc<dyn Provider>, command: F) -> F::Output {
    SERVING.scope(provider, command).await
}

/// The provider of the mount the running command was sent to, if it was sent to one.
pub(crate) fn serving() -> Option<Arc<dyn Provider>> {
    SERVING.try_with(Clone::clone).ok()
}

/// How long a command that the owner runs for another process waits for the server to answer
/// what the command asks before it transfers anything: where a branch is, which branches
/// there are, a storage session to transfer in.
///
/// The owner has been connected for as long as the mount has lived. With the server away its
/// connection would make every reconnect attempt of a transfer, minutes of them, where the
/// same command in a checkout of its own fails at once on a connection it cannot make. And
/// the owner answers one command at a time: none is answered while one waits.
///
/// The bound is for the question only. Once the server has answered, the command transfers as
/// it does anywhere, and a connection lost in the middle of that is waited for as long as
/// the reconnect attempts last. Override with [`ASK_TIMEOUT_ENV`].
pub const ASK_TIMEOUT: Duration = Duration::from_secs(30);

/// Environment variable that overrides [`ASK_TIMEOUT`] for the commands a process serving a
/// mount runs for other processes, in whole seconds (at least one).
pub const ASK_TIMEOUT_ENV: &str = "LORE_MOUNT_ASK_TIMEOUT_SECS";

/// How much earlier than a question's time is up the transport ends its own waits, so that
/// the command fails with what the transport found and not merely as unanswered: this much,
/// or a fifth of the time when that is less.
const TRANSPORT_HEADROOM: Duration = Duration::from_secs(2);

fn ask_timeout() -> Duration {
    std::env::var(ASK_TIMEOUT_ENV)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|seconds| *seconds > 0)
        .map_or(ASK_TIMEOUT, Duration::from_secs)
}

/// Ask the server what a command must know before it transfers anything. In a command sent
/// to a mount the question has [`ASK_TIMEOUT`] to be answered, whatever it waits for: a
/// connection that was lost, a session, the answer. Anywhere else it is asked as it is.
///
/// The transport is told of the deadline, a little short of that (see
/// `lore_transport::deadline`), and ends its own waits there, so that the question fails
/// with what the transport found: the first one asked of a server that is away waits that
/// long for it to come back, and the ones after it make a single attempt each. A question
/// still unanswered when the time is up fails as disconnected. It is not dropped, which
/// could leave a command half written on a stream that other requests share: it is left to
/// finish in the background, and its answer is discarded.
///
/// A question asked as part of another has the time of the one it is part of.
pub async fn ask<T, E, F>(question: F) -> Result<T, E>
where
    F: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: From<Disconnected> + Send + 'static,
{
    if serving().is_none() || lore_transport::deadline::current().is_some() {
        return question.await;
    }
    let bound = ask_timeout();
    let deadline = Instant::now() + bound - (bound / 5).min(TRANSPORT_HEADROOM);
    let mut question = Box::pin(lore_transport::deadline::scope(deadline, question));
    match tokio::time::timeout(bound, question.as_mut()).await {
        Ok(answer) => answer,
        Err(_) => {
            drop(lore_spawn!(question));
            lore_error!(
                "The server did not answer within {} s ({ASK_TIMEOUT_ENV})",
                bound.as_secs()
            );
            Err(E::from(Disconnected))
        }
    }
}

pub struct Owner {
    /// The owner's view of the repository: its locked stores, and the tree the provider
    /// keeps the workspace's files in as the working tree.
    pub repository: Arc<RepositoryContext>,
    /// Where the workspace is served. Differs from the repository's working tree when the
    /// provider keeps written files elsewhere (the FUSE backing overlay).
    pub mountpoint: PathBuf,
    /// Whether the mount rejects writes. Such a mount answers only the commands that change
    /// nothing: it reports, it does not stage, commit or push.
    pub read_only: bool,
    /// Held by a command for its whole run, and by the provider for each change it makes to
    /// the filesystem or the staged state.
    pub gate: Arc<Mutex<()>>,
    pub provider: Arc<dyn Provider>,
}

type Listener = Box<dyn Send + Sync>;
type Start = fn(Arc<Owner>) -> Result<Listener, String>;
static START: OnceLock<Start> = OnceLock::new();

/// The CLI supplies its local IPC transport without making the revision engine
/// depend on the CLI's wire commands. Direct library mounts have no listener.
pub fn register(start: Start) {
    START.get_or_init(|| start);
}

#[must_use = "dropping this guard stops accepting mounted commands"]
pub struct ServedWorkspace {
    _listener: Option<Listener>,
}

pub fn open(owner: Owner) -> Result<ServedWorkspace, String> {
    let listener = START
        .get()
        .map(|start| start(Arc::new(owner)))
        .transpose()?;
    Ok(ServedWorkspace {
        _listener: listener,
    })
}
