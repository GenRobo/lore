// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Repository commands for a workspace another process is serving.
//!
//! `lore mount` holds the repository lock until it is unmounted, so no second process can
//! open the repository. The mounting process (the owner) instead listens on an endpoint
//! that only its own OS user can reach, named after the repository's location, and runs the
//! few working-tree commands in [`request`] on behalf of other CLI processes — against its
//! own stores and under its own lock, which is never released or handed over.
//!
//! This is separate from the optional general-purpose Lore service: nothing in a workspace
//! selects an endpoint, a security principal or an executable.
use std::sync::Arc;

use lore_revision::repository::served::Owner;

#[cfg(unix)]
#[path = "mounted/unix.rs"]
mod ipc;
#[cfg(windows)]
#[path = "mounted/windows.rs"]
mod ipc;
mod request;
mod session;

pub(crate) use session::connect;
pub(crate) use session::invoke;

pub(crate) fn start(owner: Arc<Owner>) -> Result<Box<dyn Send + Sync>, String> {
    session::start(owner)
        .map_err(|err| format!("starting mounted workspace command listener: {err}"))
}
