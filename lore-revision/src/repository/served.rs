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

use futures::future::BoxFuture;
use tokio::sync::Mutex;

use super::RepositoryContext;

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
