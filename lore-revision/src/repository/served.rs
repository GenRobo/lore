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

/// What a provider does around each command, with the command gate held.
pub trait Provider: Send + Sync + 'static {
    /// Bring the staged state up to date with the changes made through the mount, or refuse:
    /// a command must not run while the provider cannot tell what the filesystem holds.
    fn before(&self) -> BoxFuture<'_, Result<(), Refusal>>;
    /// Bring the projection up to date with the anchors the command left behind.
    fn after(&self) -> BoxFuture<'_, Result<(), String>>;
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
