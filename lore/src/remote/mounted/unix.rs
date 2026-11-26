// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Unix transport: a socket in a directory only the mounting user can enter, with the
//! kernel's word for who is on the other end.
//!
//! The socket goes in the first of these that is safe:
//!
//! 1. `<repository>/<dot directory>/mount-ipc/s`, when that path fits a socket address;
//! 2. `$XDG_RUNTIME_DIR/lore-mount/<key>`, when the variable names a directory the user owns
//!    with no access for anyone else;
//! 3. `/tmp/lore-mount-<uid>/<key>`, when `/tmp` is root-owned and sticky.
//!
//! Each of the three directories is created 0700 and must be a real directory the user
//! owns. A place that fails these checks is skipped, so a host with none of them has no
//! endpoint — its mount works, and commands from other processes meet the repository lock.
//!
//! The owner then records the path it bound in `<repository>/<dot directory>/mount-endpoint`,
//! and that record is the only thing a caller reads: finding the owner depends on where the
//! repository is, never on the caller's environment or working directory. The record is a
//! hint and nothing more. It must be a regular file of this user that nobody else can
//! read or write, the socket it names must be this user's, and both ends check the other's
//! uid on the connection itself; the owner then compares the repository the request names
//! with its own. A record left behind by a mount that died names a socket nobody answers.
use std::ffi::OsStr;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::io::ErrorKind;
use std::io::Read;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::path::PathBuf;

use tokio::net::UnixListener;
use tokio::net::UnixStream;

pub(super) type Client = UnixStream;
pub(super) type Server = UnixStream;

/// The longest path a `sockaddr_un` holds on every supported Unix, without its NUL.
const SOCKET_PATH_MAX: usize = 103;
/// The file in the repository's dot directory that names the bound socket.
const RECORD: &str = "mount-endpoint";

fn uid() -> u32 {
    // SAFETY: geteuid takes no pointers and cannot fail.
    unsafe { libc::geteuid() }
}

/// Whether `path` is a real directory this user owns that nobody else can enter.
fn private(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .is_ok_and(|info| info.is_dir() && info.uid() == uid() && info.mode() & 0o077 == 0)
}

/// The directory for sockets below `parent`: created 0700, and usable only if it then
/// passes [`private`].
fn private_child(parent: &Path, name: &str) -> Option<PathBuf> {
    let directory = parent.join(name);
    let _ = fs::DirBuilder::new().mode(0o700).create(&directory);
    private(&directory).then_some(directory)
}

fn dot_directory(metadata: &Path) -> PathBuf {
    metadata.join(lore_revision::repository::RepositoryFormat::detect(metadata).dot_dir())
}

/// Record `socket` as the endpoint of the repository at `metadata`: written whole under
/// another name and renamed into place, so a caller reads the old record, the new one or
/// none, and never a link someone else put there.
fn write_record(metadata: &Path, socket: &Path) -> io::Result<PathBuf> {
    let record = dot_directory(metadata).join(RECORD);
    let temporary = record.with_extension(std::process::id().to_string());
    let _ = fs::remove_file(&temporary);
    let written = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)
        .and_then(|mut file| {
            file.write_all(socket.as_os_str().as_bytes())?;
            file.sync_all()
        })
        .and_then(|()| fs::rename(&temporary, &record));
    if let Err(err) = written {
        let _ = fs::remove_file(&temporary);
        return Err(err);
    }
    Ok(record)
}

/// The socket the owner of the repository at `metadata` recorded. Read from the opened
/// file, which must be a regular file of this user that no one else can read or write.
fn read_record(metadata: &Path) -> io::Result<PathBuf> {
    let mut file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(dot_directory(metadata).join(RECORD))?;
    let info = file.metadata()?;
    if !info.is_file() || info.uid() != uid() || info.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "unsafe mounted workspace endpoint record",
        ));
    }
    let mut path = Vec::new();
    Read::by_ref(&mut file)
        .take(SOCKET_PATH_MAX as u64 + 1)
        .read_to_end(&mut path)?;
    let path = PathBuf::from(OsString::from_vec(path));
    if path.as_os_str().len() > SOCKET_PATH_MAX || !path.is_absolute() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid mounted workspace endpoint record",
        ));
    }
    Ok(path)
}

/// The places a socket for the repository at `metadata` may be, best first. `runtime` is
/// the value of `XDG_RUNTIME_DIR` and `tmp` the system temporary directory; both are
/// parameters so the choice can be tested.
fn locations(key: &str, metadata: &Path, runtime: Option<&OsStr>, tmp: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    // Beside the repository's own metadata: there whenever the repository is.
    let dot = dot_directory(metadata);
    let beside = dot.join("mount-ipc").join("s");
    if beside.as_os_str().as_bytes().len() <= SOCKET_PATH_MAX
        && let Some(directory) = private_child(&dot, "mount-ipc")
    {
        found.push(directory.join("s"));
    }
    // The session's own runtime directory: per user, and gone with the session.
    if let Some(runtime) = runtime.map(Path::new)
        && runtime.is_absolute()
        && private(runtime)
        && let Some(directory) = private_child(runtime, "lore-mount")
    {
        found.push(directory.join(key));
    }
    // A root-owned sticky /tmp: no other user can replace this user's directory in it
    // between the ownership check and the bind or connect that follows. macOS symlinks it.
    if let Ok(base) = fs::canonicalize(tmp)
        && fs::metadata(&base)
            .is_ok_and(|info| info.is_dir() && info.uid() == 0 && info.mode() & 0o1000 != 0)
        && let Some(directory) = private_child(&base, &format!("lore-mount-{}", uid()))
    {
        found.push(directory.join(key));
    }
    found.retain(|path| path.as_os_str().as_bytes().len() <= SOCKET_PATH_MAX);
    found
}

fn system_locations(key: &str, metadata: &Path) -> Vec<PathBuf> {
    let runtime = std::env::var_os("XDG_RUNTIME_DIR");
    locations(key, metadata, runtime.as_deref(), Path::new("/tmp"))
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

/// Connect to the owner of the repository at `metadata`, at the socket it recorded there.
pub(super) async fn connect(_key: &str, metadata: &Path) -> io::Result<Client> {
    connect_at(&read_record(metadata)?).await
}

pub(super) struct Listener {
    socket: UnixListener,
    path: PathBuf,
    /// The record naming `path`, when this listener serves a repository.
    record: Option<PathBuf>,
}

impl Listener {
    /// Listen at the first safe location. Fails when there is none: the caller then
    /// serves no endpoint.
    pub(super) fn bind(key: &str, metadata: &Path) -> io::Result<Self> {
        let mut listener = Self::bind_at(
            system_locations(key, metadata)
                .first()
                .map(PathBuf::as_path),
        )?;
        // Dropping the listener on failure removes the socket: an endpoint no caller can
        // find is not left behind.
        listener.record = Some(write_record(metadata, &listener.path)?);
        Ok(listener)
    }

    fn bind_at(path: Option<&Path>) -> io::Result<Self> {
        let path = path.ok_or_else(|| {
            io::Error::other(
                "no directory private to this user is available for the endpoint \
                 (the repository's metadata directory, XDG_RUNTIME_DIR, or a sticky /tmp)",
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
            record: None,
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
        if let Some(record) = &self.record {
            let _ = fs::remove_file(record);
        }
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
    fn the_repository_comes_first_then_the_runtime_directory_then_tmp() {
        let host = host();
        let runtime = Some(host.runtime.as_os_str());
        let found = locations(KEY, &host.repository, runtime, Path::new("/tmp"));
        let beside = host.repository.join(".lore/mount-ipc/s");
        assert_eq!(found[0], beside);
        assert_eq!(found[1], host.runtime.join("lore-mount").join(KEY));
        assert_eq!(mode(found[1].parent().expect("parent")), 0o700);
        assert_eq!(mode(beside.parent().expect("parent")), 0o700);
        // Whether the real /tmp qualifies depends on the host; when it does it is last.
        if let Some(tmp) = found.get(2) {
            assert!(tmp.ends_with(format!("lore-mount-{}/{KEY}", uid())));
            assert_eq!(mode(tmp.parent().expect("parent")), 0o700);
        }

        // A repository too deep for a socket address has its endpoint in the runtime
        // directory, and without one in a safe /tmp or nowhere.
        let deep = host.repository.join("d".repeat(SOCKET_PATH_MAX));
        fs::create_dir_all(deep.join(".lore")).expect("repository");
        let found = locations(KEY, &deep, runtime, &host.unsafe_tmp);
        assert_eq!(found, [host.runtime.join("lore-mount").join(KEY)]);
    }

    #[test]
    fn a_caller_finds_the_owner_through_the_record_alone() {
        let host = host();
        let deep = host.repository.join("d".repeat(SOCKET_PATH_MAX));
        fs::create_dir_all(deep.join(".lore")).expect("repository");
        let runtime = Some(host.runtime.as_os_str());
        let socket = locations(KEY, &deep, runtime, &host.unsafe_tmp).remove(0);
        crate::runtime().block_on(async {
            assert_eq!(
                connect(KEY, &deep).await.expect_err("no record").kind(),
                ErrorKind::NotFound
            );
            let mut listener = Listener::bind_at(Some(&socket)).expect("bind");
            let record = write_record(&deep, &socket).expect("record");
            listener.record = Some(record.clone());
            assert_eq!(record, deep.join(".lore/mount-endpoint"));
            assert_eq!(mode(&record), 0o600);
            // Nothing the caller is given names the runtime directory.
            assert!(connect(KEY, &deep).await.is_ok());
            drop(listener);
            assert!(!record.exists(), "a clean shutdown removes the record");

            // A mount that died leaves both behind: the record names a dead socket.
            drop(std::os::unix::net::UnixListener::bind(&socket).expect("bind"));
            write_record(&deep, &socket).expect("record");
            assert_eq!(
                connect(KEY, &deep).await.expect_err("stale").kind(),
                ErrorKind::ConnectionRefused
            );
        });
    }

    #[test]
    fn a_record_that_is_not_private_to_the_user_is_not_followed() {
        let host = host();
        let socket = locations(KEY, &host.repository, None, &host.unsafe_tmp).remove(0);
        let record = host.repository.join(".lore/mount-endpoint");
        crate::runtime().block_on(async {
            let _listener = Listener::bind_at(Some(&socket)).expect("bind");
            write_record(&host.repository, &socket).expect("record");
            assert!(connect(KEY, &host.repository).await.is_ok());

            // Readable or writable by others.
            fs::set_permissions(&record, fs::Permissions::from_mode(0o644)).expect("chmod");
            let refusal = connect(KEY, &host.repository).await.expect_err("open");
            assert_eq!(refusal.kind(), ErrorKind::PermissionDenied);

            // A link to a record, even a good one.
            let real = record.with_extension("real");
            fs::rename(&record, &real).expect("rename");
            fs::set_permissions(&real, fs::Permissions::from_mode(0o600)).expect("chmod");
            std::os::unix::fs::symlink(&real, &record).expect("symlink");
            assert!(connect(KEY, &host.repository).await.is_err());

            // A relative path, and one too long to be a socket address.
            fs::remove_file(&record).expect("remove");
            for content in ["mount-ipc/s".to_owned(), format!("/{}", "s".repeat(200))] {
                fs::write(&record, content).expect("write");
                fs::set_permissions(&record, fs::Permissions::from_mode(0o600)).expect("chmod");
                let refusal = connect(KEY, &host.repository).await.expect_err("invalid");
                assert_eq!(refusal.kind(), ErrorKind::InvalidData);
            }
        });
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
            let found = locations(KEY, &host.repository, Some(runtime), &host.unsafe_tmp);
            assert_eq!(found, [host.repository.join(".lore/mount-ipc/s")]);
            assert!(!Path::new(runtime).join("lore-mount").exists());
        }
        // An endpoint directory someone else could have prepared is not used either.
        let prepared = host.repository.join(".lore/mount-ipc");
        fs::set_permissions(&prepared, fs::Permissions::from_mode(0o777)).expect("chmod");
        assert!(locations(KEY, &host.repository, None, &host.unsafe_tmp).is_empty());
    }

    // A container whose /tmp is a shared volume without the sticky bit, no session runtime
    // directory, and a repository path too long for a socket address: nowhere is safe.
    #[test]
    fn with_no_safe_directory_there_is_no_endpoint_and_nothing_to_connect_to() {
        let host = host();
        let deep = host.repository.join("d".repeat(SOCKET_PATH_MAX));
        fs::create_dir_all(deep.join(".lore")).expect("repository");
        assert!(locations(KEY, &deep, None, &host.unsafe_tmp).is_empty());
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
        let path = locations(KEY, &host.repository, None, &host.unsafe_tmp).remove(0);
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
        let path = locations(KEY, &host.repository, None, &host.unsafe_tmp).remove(0);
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
