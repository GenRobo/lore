// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Unix transport: a socket in a directory only the mounting user can enter, with the
//! kernel's word for who is on the other end.
use std::fs;
use std::io;
use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

use tokio::net::UnixListener;
use tokio::net::UnixStream;

pub(super) type Client = UnixStream;
pub(super) type Server = UnixStream;

fn uid() -> u32 {
    // SAFETY: geteuid takes no pointers and cannot fail.
    unsafe { libc::geteuid() }
}

/// The directory holding this user's endpoints: `/tmp/lore-mount-<uid>`, mode 0700.
///
/// The base is fixed — never taken from the environment or from anything in a workspace.
/// A root-owned sticky `/tmp` means no other user can replace the directory between the
/// ownership check and the bind or connect that follows. macOS symlinks `/tmp`.
fn directory(create: bool) -> io::Result<PathBuf> {
    let base = fs::canonicalize("/tmp")?;
    let info = fs::metadata(&base)?;
    if !info.is_dir() || info.uid() != 0 || info.mode() & 0o1000 == 0 {
        return Err(io::Error::other(
            "no safe sticky /tmp for mounted workspace IPC",
        ));
    }
    let directory = base.join(format!("lore-mount-{}", uid()));
    if create {
        match fs::DirBuilder::new().mode(0o700).create(&directory) {
            Err(err) if err.kind() == ErrorKind::AlreadyExists => (),
            other => other?,
        }
    }
    let info = fs::symlink_metadata(&directory)?;
    if !info.is_dir() || info.uid() != uid() || info.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "unsafe mounted workspace IPC directory",
        ));
    }
    Ok(directory)
}

fn authenticate(stream: &UnixStream) -> io::Result<()> {
    if stream.peer_cred()?.uid() != uid() {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "mounted workspace IPC peer belongs to a different user",
        ));
    }
    Ok(())
}

pub(super) async fn connect(key: &str) -> io::Result<Client> {
    let path = directory(false)?.join(key);
    let info = fs::symlink_metadata(&path)?;
    if !info.file_type().is_socket() || info.uid() != uid() {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "unsafe mounted workspace socket",
        ));
    }
    let stream = UnixStream::connect(path).await?;
    authenticate(&stream)?;
    Ok(stream)
}

pub(super) struct Listener {
    socket: UnixListener,
    path: PathBuf,
}

impl Listener {
    pub(super) fn bind(key: &str) -> io::Result<Self> {
        let path = directory(true)?.join(key);
        if let Ok(info) = fs::symlink_metadata(&path) {
            // Whoever gets here holds the repository's exclusive lock, so a socket nobody
            // answers is a leftover of a mount that died. Remove nothing else: not a live
            // listener, a symlink, or an unrelated file.
            if !info.file_type().is_socket() || info.uid() != uid() {
                return Err(io::Error::other("unsafe stale mounted workspace socket"));
            }
            match std::os::unix::net::UnixStream::connect(&path) {
                Err(err) if err.kind() == ErrorKind::ConnectionRefused => fs::remove_file(&path)?,
                Err(err) => return Err(err),
                Ok(_) => {
                    return Err(io::Error::new(
                        ErrorKind::AddrInUse,
                        "mounted workspace already served",
                    ));
                }
            }
        }
        Ok(Self {
            socket: UnixListener::bind(&path)?,
            path,
        })
    }

    pub(super) async fn accept(&mut self) -> io::Result<Server> {
        let (stream, _) = self.socket.accept().await?;
        authenticate(&stream)?;
        Ok(stream)
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unique(name: &str) -> String {
        format!("test-{name}-{}", std::process::id())
    }

    #[test]
    fn the_endpoint_is_in_a_directory_only_this_user_can_enter() {
        let key = unique("private");
        crate::runtime().block_on(async {
            let _listener = Listener::bind(&key).expect("bind");
            let directory = directory(false).expect("directory");
            let info = fs::symlink_metadata(&directory).expect("directory metadata");
            assert!(info.is_dir());
            assert_eq!(info.uid(), uid());
            assert_eq!(info.mode() & 0o777, 0o700);
            assert_eq!(
                directory,
                fs::canonicalize("/tmp")
                    .expect("/tmp")
                    .join(format!("lore-mount-{}", uid()))
            );
            let socket = fs::symlink_metadata(directory.join(&key)).expect("socket metadata");
            assert!(socket.file_type().is_socket());
            assert_eq!(socket.uid(), uid());
        });
    }

    #[test]
    fn a_live_endpoint_is_not_replaced_and_a_dead_one_is() {
        let key = unique("stale");
        let path = directory(true).expect("directory").join(&key);
        crate::runtime().block_on(async {
            let live = Listener::bind(&key).expect("bind");
            let second = Listener::bind(&key).err().expect("already served");
            assert_eq!(second.kind(), ErrorKind::AddrInUse);
            assert!(connect(&key).await.is_ok());
            drop(live);
            assert!(!path.exists(), "a clean shutdown removes the endpoint");

            // A mount that died leaves its socket behind: nobody listens on it.
            drop(std::os::unix::net::UnixListener::bind(&path).expect("bind"));
            assert!(path.exists());
            assert_eq!(
                connect(&key).await.expect_err("nobody listens").kind(),
                ErrorKind::ConnectionRefused
            );
            let replaced = Listener::bind(&key).expect("rebind over a dead socket");
            assert!(connect(&key).await.is_ok());
            drop(replaced);
            assert!(!path.exists());
        });
    }

    #[test]
    fn something_that_is_not_our_socket_is_never_used_or_removed() {
        let key = unique("squatted");
        let path = directory(true).expect("directory").join(&key);
        fs::write(&path, b"not a socket").expect("write");
        crate::runtime().block_on(async {
            assert_eq!(
                connect(&key).await.expect_err("not a socket").kind(),
                ErrorKind::PermissionDenied
            );
            assert!(Listener::bind(&key).is_err());
        });
        assert_eq!(fs::read(&path).expect("still there"), b"not a socket");
        fs::remove_file(&path).expect("clean up");
    }
}
