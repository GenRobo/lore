// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! Telling that the mountpoint was unmounted when the kernel does not.
//!
//! The kernel ends a FUSE session with the last mount of the filesystem, in whichever mount
//! namespace that one is. A namespace made while the filesystem is mounted gets a mount of
//! its own, and where unmounts do not propagate to it (below a private `/`, as in a
//! container and under WSL) unmounting here leaves that one behind. Any process can make
//! such a namespace at any moment without ever looking at the mount: a sandbox, a service
//! systemd starts with `PrivateMounts=` or `PrivateTmp=`. Until that process exits, the
//! one serving the filesystem would wait for requests on a mountpoint that is gone, with
//! the repository locked and nothing left to unmount.
//!
//! So the mount table of this process's own namespace is watched too. Once it holds no
//! mount of the filesystem and the kernel has not ended the session, the session is over:
//! whoever unmounted the workspace here gets the repository back. A mount another
//! namespace kept answers `ENOTCONN` from then on, and so does a file left open across a
//! lazy unmount, which the kernel treats the same way.
use std::fs::File;
use std::io;
use std::os::fd::AsFd;
use std::os::fd::AsRawFd;
use std::os::fd::BorrowedFd;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::thread;
use std::time::Duration;

/// The mounts of this process's namespace, one per line: mount id, parent id, device,
/// root, mount point, options, optional fields, `-`, filesystem type, source, options.
const MOUNTS: &str = "/proc/self/mountinfo";

/// How long the kernel is given to end the session once the last mount here is gone. When
/// that was the last mount anywhere it does so within the unmount itself.
const GRACE: Duration = Duration::from_secs(1);

/// The mount table is read again this often when the kernel reports no change to it: not
/// every `/proc` tells its readers of one.
const RECHECK: Duration = Duration::from_secs(5);

/// How many times in a row the mount table is read for two readings that agree.
const READINGS: usize = 8;

/// The mount table, as two readings in a row gave it. The kernel hands the table out a
/// page at a time, and a mount that comes or goes in between can cost a reading an entry
/// that was there all along (before Linux 5.8 it lost its place). The same table twice was
/// read whole. `None` when the table would not hold still: it is asked again at its next
/// change.
fn mount_table() -> io::Result<Option<Vec<u8>>> {
    let mut last = std::fs::read(MOUNTS)?;
    for _ in 1..READINGS {
        let next = std::fs::read(MOUNTS)?;
        if next == last {
            return Ok(Some(next));
        }
        last = next;
    }
    Ok(None)
}

/// A field of the mount table as the path it stands for: space, tab, newline and backslash
/// are written as a backslash and three octal digits.
fn unescape(field: &[u8]) -> Vec<u8> {
    let mut path = Vec::with_capacity(field.len());
    let mut rest = field;
    while let Some((&byte, tail)) = rest.split_first() {
        let escaped = (byte == b'\\')
            .then(|| tail.get(..3))
            .flatten()
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        if let Some(code) = escaped {
            path.push(code);
            rest = &tail[3..];
        } else {
            path.push(byte);
            rest = tail;
        }
    }
    path
}

/// The device of the FUSE filesystem mounted at `mountpoint`: of the last one, which
/// covers any mounted there before it. No two filesystems share a device.
fn device_at<'a>(mounts: &'a [u8], mountpoint: &Path) -> Option<&'a [u8]> {
    mounts
        .split(|byte| *byte == b'\n')
        .filter_map(|line| {
            let mut fields = line.split(|byte| *byte == b' ');
            let device = fields.nth(2)?;
            let at = fields.nth(1)?;
            let kind = fields.skip_while(|field| *field != b"-").nth(1)?;
            (kind.starts_with(b"fuse") && unescape(at) == mountpoint.as_os_str().as_bytes())
                .then_some(device)
        })
        .next_back()
}

/// Whether the filesystem on `device` is mounted anywhere in the table: where it was
/// mounted, or wherever it was moved or bound to since.
fn mounted(mounts: &[u8], device: &[u8]) -> bool {
    mounts
        .split(|byte| *byte == b'\n')
        .any(|line| line.split(|byte| *byte == b' ').nth(2) == Some(device))
}

enum Woken {
    /// The watch was dropped.
    Stopped,
    /// What was waited for happened.
    Ready,
    TimedOut,
}

/// Wait for `file` to report one of `events` or an error, for `stop` to be closed, or for
/// `limit` to pass.
fn wait(
    file: BorrowedFd<'_>,
    events: libc::c_short,
    stop: BorrowedFd<'_>,
    limit: Duration,
) -> Woken {
    let mut polled = [
        libc::pollfd {
            fd: stop.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: file.as_raw_fd(),
            events,
            revents: 0,
        },
    ];
    loop {
        // SAFETY: `polled` is two initialized `pollfd`s that outlive the call, and both
        // descriptors are borrowed for longer than it.
        let ready = unsafe { libc::poll(polled.as_mut_ptr(), 2, limit.as_millis() as libc::c_int) };
        return match ready {
            0 => Woken::TimedOut,
            1.. if polled[0].revents != 0 => Woken::Stopped,
            1.. => Woken::Ready,
            _ if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted => continue,
            // Nothing can be waited for: leave the session to the kernel.
            _ => Woken::Stopped,
        };
    }
}

/// Watch until the filesystem on `device` has no mount left in this namespace while the
/// kernel keeps its session, and then call `unmounted`; or until `stopped` is closed.
fn watch(
    changes: &File,
    device: &[u8],
    session: BorrowedFd<'_>,
    stopped: BorrowedFd<'_>,
    unmounted: impl FnOnce(),
) {
    loop {
        loop {
            match mount_table() {
                Ok(Some(mounts)) if !mounted(&mounts, device) => break,
                Ok(_) => {}
                // Nothing can be told from here on: leave the session to the kernel.
                Err(_) => return,
            }
            if let Woken::Stopped = wait(changes.as_fd(), libc::POLLPRI, stopped, RECHECK) {
                return;
            }
        }
        // The kernel reports the end of a session as an error on its connection.
        match wait(session, 0, stopped, GRACE) {
            Woken::TimedOut => {}
            Woken::Ready | Woken::Stopped => return,
        }
        // The session outlived the mount. Before it is ended for that, the table is asked
        // once more.
        match mount_table() {
            Ok(Some(mounts)) if !mounted(&mounts, device) => {
                unmounted();
                return;
            }
            Ok(_) => {}
            Err(_) => return,
        }
    }
}

/// Watches the mount table for as long as it lives.
pub(super) struct Watch {
    /// Closing this end stops the watch.
    stop: Option<OwnedFd>,
    watcher: Option<thread::JoinHandle<()>>,
}

impl Watch {
    /// Call `unmounted`, once, when the filesystem just mounted at `mountpoint` has no
    /// mount left in this namespace and the kernel has not ended its session, whose device
    /// connection is `session`.
    pub(super) fn start(
        mountpoint: &Path,
        session: BorrowedFd<'_>,
        unmounted: impl FnOnce() + Send + 'static,
    ) -> io::Result<Self> {
        // Opened before the table is read: the kernel then reports every change after
        // what was read.
        let changes = File::open(MOUNTS)?;
        let device = mount_table()?
            .as_deref()
            .and_then(|mounts| device_at(mounts, mountpoint))
            .ok_or_else(|| io::Error::other("the mount is not in the mount table"))?
            .to_owned();
        let session = session.try_clone_to_owned()?;
        let (stopped, stop) = io::pipe()?;
        let watcher = thread::Builder::new()
            .name("lore-fuse-unmount".into())
            .spawn(move || {
                watch(
                    &changes,
                    &device,
                    session.as_fd(),
                    stopped.as_fd(),
                    unmounted,
                );
            })?;
        Ok(Self {
            stop: Some(stop.into()),
            watcher: Some(watcher),
        })
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(watcher) = self.watcher.take() {
            let _ = watcher.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE: &[u8] = b"\
26 1 8:80 / / rw,relatime - ext4 /dev/sdf rw,discard\n\
178 26 0:32 / /mnt/wsl rw,relatime shared:1 - tmpfs none rw\n\
301 26 0:138 / /tmp/work/view rw,nosuid,nodev,relatime - fuse lore rw,user_id=1000,group_id=1000\n\
302 26 0:139 / /tmp/with\\040space/view rw,nosuid,nodev shared:7 master:2 - fuse lore rw\n\
303 26 0:140 / /tmp/work/other rw - fuse.sshfs host:/ rw\n\
304 26 0:141 / /tmp/work/plain rw - tmpfs none rw\n\
305 301 0:142 / /tmp/work/view rw,nosuid,nodev,relatime - fuse lore rw\n";

    #[test]
    fn the_filesystem_is_the_last_one_mounted_at_the_mountpoint() {
        assert_eq!(
            device_at(TABLE, Path::new("/tmp/work/view")),
            Some(&b"0:142"[..])
        );
        assert_eq!(
            device_at(TABLE, Path::new("/tmp/work/other")),
            Some(&b"0:140"[..])
        );
        assert_eq!(device_at(TABLE, Path::new("/tmp/work")), None);
    }

    #[test]
    fn a_mount_point_is_compared_as_the_path_it_stands_for() {
        assert_eq!(
            device_at(TABLE, Path::new("/tmp/with space/view")),
            Some(&b"0:139"[..])
        );
        assert_eq!(unescape(b"a\\011b\\134c\\012"), b"a\tb\\c\n");
        // Not an escape: left as it is.
        assert_eq!(unescape(b"a\\9b\\04"), b"a\\9b\\04");
    }

    #[test]
    fn only_a_fuse_filesystem_is_taken_for_the_mount() {
        assert_eq!(device_at(TABLE, Path::new("/tmp/work/plain")), None);
        assert_eq!(device_at(TABLE, Path::new("/")), None);
    }

    #[test]
    fn a_filesystem_is_mounted_wherever_its_device_is() {
        assert!(mounted(TABLE, b"0:138"));
        // Moved or bound elsewhere, it is still mounted here.
        let moved = String::from_utf8_lossy(TABLE).replace("/tmp/work/view", "/srv/elsewhere");
        assert!(mounted(moved.as_bytes(), b"0:138"));
        assert!(!mounted(TABLE, b"0:13"));
        assert!(!mounted(TABLE, b"0:1380"));
        assert!(!mounted(b"", b"0:138"));
    }
}
