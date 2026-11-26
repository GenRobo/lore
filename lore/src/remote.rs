// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
pub mod call;
pub mod command;
pub mod connection;
pub mod message;
#[cfg(all(feature = "vfs", any(windows, target_os = "linux")))]
pub(crate) mod mounted;

pub mod network;

pub const LORE_SERVICE_SOCKET_NAME: &str = "lore_service";
