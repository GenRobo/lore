// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Unix transport: a socket in a directory only the mounting user can enter, with the
//! kernel's word for who is on the other end.
//!
//! The socket goes in the first of these that is safe, and a caller looks in all of them:
//!
//! 1. `$XDG_RUNTIME_DIR/lore-mount/<key>`, when the variable names a directory the user owns
//!    with no access for anyone else;
//! 2. `<repository>/<dot directory>/mount-ipc/s`, when that path fits a socket address;
//! 3. `/tmp/lore-mount-<uid>/<key>`, when `/tmp` is root-owned and sticky.
//!
//! Each of the three directories is created 0700 and must be a real directory the user
//! owns. Where the socket is found is never what makes a peer trusted: both ends check the
//! other's uid on the connection itself. A place that fails these checks is skipped, so a
//! host with none of them has no endpoint — its mount works, and commands from other
//! processes meet the repository lock.
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::path::PathBuf;

use tokio::net::UnixListener;
use tokio::net::UnixStream;

pub(super) type Client = UnixStream;
pub(super) type Server = UnixStream;

/// The longest path a `sockaddr_un` holds on every supported Unix, without its NUL.
const SOCKET_PATH_MAX: usize = 103;

fn uid() -> u32 {
    // SAFETY: geteuid takes no pointers and cannot fail.
    unsafe { libc::geteuid() }
}

/// Whether `path` is a real directory this user owns that nobody else can enter.
fn private(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .is_ok_and(|info| info.is_dir() && info.uid() == uid() && info.mode() & 0o077 == 0)
}

/// The directory for sockets below `parent`: created 0700 when `create` is set, and usable
/// only if it then passes [`private`].
fn private_child(parent: &Path, name: &str, create: bool) -> Option<PathBuf> {
    let directory = parent.join(name);
    if create {
        let _ = fs::DirBuilder::new().mode(0o700).create(&directory);
    }
    private(&directory).then_some(directory)
}

/// The places a socket for the repository at `metadata` may be, best first. `runtime` is
/// the value of `XDG_RUNTIME_DIR` and `tmp` the system temporary directory; both are
/// parameters so the choice can be tested.
fn locations(
    key: &str,
    metadata: &Path,
    runtime: Option<&OsStr>,
    tmp: &Path,
    create: bool,
) -> Vec<PathBuf> {
    let mut found = Vec::new();
    // The session's own runtime directory: per user, and gone with the session.
    if let Some(runtime) = runtime.map(Path::new)
        && runtime.is_absolute()
        && private(runtime)
        && let Some(directory) = private_child(runtime, "lore-mount", create)
    {
        found.push(directory.join(key));
    }
    // Beside the repository's own metadata: there whenever the repository is.
    let dot =
        metadata.join(lore_revision::repository::RepositoryFormat::detect(metadata).dot_dir());
    let beside = dot.join("mount-ipc").join("s");
    if beside.as_os_str().as_bytes().len() <= SOCKET_PATH_MAX
        && let Some(directory) = private_child(&dot, "mount-ipc", create)
    {
        found.push(directory.join("s"));
    }
    // A root-owned sticky /tmp: no other user can replace this user's directory in it
    // between the ownership check and the bind or connect that follows. macOS symlinks it.
    if let Ok(base) = fs::canonicalize(tmp)
        && fs::metadata(&base)
            .is_ok_and(|info| info.is_dir() && info.uid() == 0 && info.mode() & 0o1000 != 0)
        && let Some(directory) = private_child(&base, &format!("lore-mount-{}", uid()), create)
    {
        found.push(directory.join(key));
    }
    found.retain(|path| path.as_os_str().as_bytes().len() <= SOCKET_PATH_MAX);
    found
}

fn system_locations(key: &str, metadata: &Path, create: bool) -> Vec<PathBuf> {
    let runtime = std::env::var_os("XDG_RUNTIME_DIR");
    locations(key, metadata, runtime.as_deref(), Path::new("/tmp"), create)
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

async fn connect_at(path: &Path) -> io::Result<Client> {
    let info = fs::symlink_metadata(path)?;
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

/// Connect to the owner of the repository at `metadata`, wherever it placed its socket.
pub(super) async fn connect(key: &str, metadata: &Path) -> io::Result<Client> {
    let mut last = io::Error::new(ErrorKind::NotFound, "no mounted workspace endpoint");
    for path in system_locations(key, metadata, false) {
        match connect_at(&path).await {
            Ok(stream) => return Ok(stream),
            Err(err) => last = err,
        }
    }
    Err(last)
}

pub(super) struct Listener {
    socket: UnixListener,
    path: PathBuf,
}

impl Listener {
    /// Listen at the first safe location. Fails when there is none: the caller then
    /// serves no endpoint.
    pub(super) fn bind(key: &str, metadata: &Path) -> io::Result<Self> {
        Self::bind_at(
            system_locations(key, metadata, true)
                .first()
                .map(PathBuf::as_path),
        )
    }

    fn bind_at(path: Option<&Path>) -> io::Result<Self> {
        let path = path.ok_or_else(|| {
            io::Error::other(
                "no directory private to this user is available for the endpoint \
                 (XDG_RUNTIME_DIR, the repository's metadata directory, or a sticky /tmp)",
            )
        })?;
        if let Ok(info) = fs::symlink_metadata(path) {
            // Whoever gets here holds the repository's exclusive lock, so a socket nobody
            // answers is a leftover of a mount that died. Remove nothing else: not a live
            // listener, a symlink, or an unrelated file.
            if !info.file_type().is_socket() || info.uid() != uid() {
                return Err(io::Error::other("unsafe stale mounted workspace socket"));
            }
            match std::os::unix::net::UnixStream::connect(path) {
                Err(err) if err.kind() == ErrorKind::ConnectionRefused => fs::remove_file(path)?,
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
            socket: UnixListener::bind(path)?,
            path: path.to_owned(),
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
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    const KEY: &str = "0123456789abcdef0123456789abcdef";

    /// A repository directory, an `XDG_RUNTIME_DIR` and a stand-in for `/tmp` that is not
    /// root-owned and sticky, as in a container whose `/tmp` is a plain shared volume.
    struct Host {
        _dir: tempfile::TempDir,
        repository: PathBuf,
        runtime: PathBuf,
        unsafe_tmp: PathBuf,
    }

    fn host() -> Host {
        let dir = tempfile::tempdir().expect("tempdir");
        let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
        let host = Host {
            repository: base.join("r"),
            runtime: base.join("run"),
            unsafe_tmp: base.join("tmp"),
            _dir: dir,
        };
        fs::create_dir_all(host.repository.join(".lore")).expect("repository");
        fs::write(host.repository.join(".lore/id"), b"id").expect("id");
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&host.runtime)
            .expect("runtime directory");
        fs::create_dir(&host.unsafe_tmp).expect("tmp");
        fs::set_permissions(&host.unsafe_tmp, fs::Permissions::from_mode(0o777)).expect("chmod");
        host
    }

    fn mode(path: &Path) -> u32 {
        fs::symlink_metadata(path).expect("metadata").mode() & 0o777
    }

    #[test]
    fn the_runtime_directory_comes_first_then_the_repository_then_tmp() {
        let host = host();
        let runtime = Some(host.runtime.as_os_str());
        let found = locations(KEY, &host.repository, runtime, Path::new("/tmp"), true);
        let beside = host.repository.join(".lore/mount-ipc/s");
        assert_eq!(found[0], host.runtime.join("lore-mount").join(KEY));
        assert_eq!(found[1], beside);
        assert_eq!(mode(found[0].parent().expect("parent")), 0o700);
        assert_eq!(mode(beside.parent().expect("parent")), 0o700);
        // Whether the real /tmp qualifies depends on the host; when it does it is last.
        if let Some(tmp) = found.get(2) {
            assert!(tmp.ends_with(format!("lore-mount-{}/{KEY}", uid())));
            assert_eq!(mode(tmp.parent().expect("parent")), 0o700);
        }

        // Without a runtime directory the repository's own comes first.
        let found = locations(KEY, &host.repository, None, &host.unsafe_tmp, true);
        assert_eq!(found, [beside]);
    }

    #[test]
    fn a_place_that_is_not_private_to_the_user_is_skipped() {
        let host = host();
        // A runtime directory others can enter, and one that is only a symlink to ours.
        let open = host.runtime.with_file_name("open");
        fs::create_dir(&open).expect("directory");
        fs::set_permissions(&open, fs::Permissions::from_mode(0o755)).expect("chmod");
        let link = host.runtime.with_file_name("link");
        std::os::unix::fs::symlink(&host.runtime, &link).expect("symlink");
        for runtime in [
            open.as_os_str(),
            link.as_os_str(),
            OsStr::new("relative/run"),
        ] {
            let found = locations(KEY, &host.repository, Some(runtime), &host.unsafe_tmp, true);
            assert_eq!(found, [host.repository.join(".lore/mount-ipc/s")]);
        }
        // An endpoint directory someone else could have prepared is not used either.
        let prepared = host.repository.join(".lore/mount-ipc");
        fs::set_permissions(&prepared, fs::Permissions::from_mode(0o777)).expect("chmod");
        assert!(locations(KEY, &host.repository, None, &host.unsafe_tmp, true).is_empty());
    }

    // A container whose /tmp is a shared volume without the sticky bit, no session runtime
    // directory, and a repository path too long for a socket address: nowhere is safe.
    #[test]
    fn with_no_safe_directory_there_is_no_endpoint_and_nothing_to_connect_to() {
        let host = host();
        let deep = host.repository.join("d".repeat(SOCKET_PATH_MAX));
        fs::create_dir_all(deep.join(".lore")).expect("repository");
        assert!(locations(KEY, &deep, None, &host.unsafe_tmp, true).is_empty());
        assert!(!deep.join(".lore/mount-ipc").join("s").exists());

        crate::runtime().block_on(async {
            let refusal = Listener::bind_at(None).err().expect("no endpoint");
            assert!(
                refusal
                    .to_string()
                    .contains("no directory private to this user")
            );
        });
    }

    #[test]
    fn a_live_endpoint_is_not_replaced_and_a_dead_one_is() {
        let host = host();
        let path = locations(KEY, &host.repository, None, &host.unsafe_tmp, true).remove(0);
        crate::runtime().block_on(async {
            let live = Listener::bind_at(Some(&path)).expect("bind");
            let second = Listener::bind_at(Some(&path))
                .err()
                .expect("already served");
            assert_eq!(second.kind(), ErrorKind::AddrInUse);
            assert!(connect_at(&path).await.is_ok());
            drop(live);
            assert!(!path.exists(), "a clean shutdown removes the endpoint");

            // A mount that died leaves its socket behind: nobody listens on it.
            drop(std::os::unix::net::UnixListener::bind(&path).expect("bind"));
            assert!(path.exists());
            assert_eq!(
                connect_at(&path).await.expect_err("nobody listens").kind(),
                ErrorKind::ConnectionRefused
            );
            let replaced = Listener::bind_at(Some(&path)).expect("rebind over a dead socket");
            assert!(connect_at(&path).await.is_ok());
            drop(replaced);
            assert!(!path.exists());
        });
    }

    #[test]
    fn something_that_is_not_our_socket_is_never_used_or_removed() {
        let host = host();
        let path = locations(KEY, &host.repository, None, &host.unsafe_tmp, true).remove(0);
        fs::write(&path, b"not a socket").expect("write");
        crate::runtime().block_on(async {
            assert_eq!(
                connect_at(&path).await.expect_err("not a socket").kind(),
                ErrorKind::PermissionDenied
            );
            assert!(Listener::bind_at(Some(&path)).is_err());
        });
        assert_eq!(fs::read(&path).expect("still there"), b"not a socket");
    }
}
