// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(all(target_os = "linux", feature = "vfs"))]
// The CLI's own output macros are the CLI's; a test says on stderr why it was skipped.
#![allow(clippy::disallowed_macros)]

//! Repository commands against a workspace that a `lore mount` process is serving.
//!
//! Every test runs the real CLI twice over: one process mounts the repository over FUSE and
//! keeps serving it, and separate processes run the commands. The mount is never interrupted
//! to let a command through. Skipped when FUSE is unavailable (no `/dev/fuse` or no
//! `fusermount3`).

use std::fs;
use std::io::Read;
use std::io::Write;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixListener;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

const LORE: &str = env!("CARGO_BIN_EXE_lore");
const LOCKED: &str = "is in use by another process";
const CLEAN: &str = "No tracked changes";
/// How long a `lore mount` process may take to exit once its mountpoint is unmounted. It
/// takes a moment; the bound is for a machine busy with every other test.
const ENDS_WITHIN: Duration = Duration::from_secs(30);

fn fuse_available() -> bool {
    let available = Path::new("/dev/fuse").exists()
        && Command::new("fusermount3")
            .arg("-V")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
    if !available {
        eprintln!("skipping: FUSE is not available (/dev/fuse and fusermount3 are required)");
    }
    available
}

fn is_mounted(mountpoint: &Path) -> bool {
    let mounts = fs::read_to_string("/proc/self/mounts").unwrap_or_default();
    mounts.lines().any(|line| {
        let mut fields = line.split_whitespace();
        fields.next().is_some()
            && fields.next() == mountpoint.to_str()
            && fields.next().is_some_and(|kind| kind.starts_with("fuse"))
    })
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The endpoint of the repository at `repository`, derived here independently of the CLI:
/// a socket in a directory of the repository's own metadata.
fn endpoint(repository: &Path) -> (PathBuf, PathBuf) {
    let directory = repository.join(".lore/mount-ipc");
    let socket = directory.join("s");
    (directory, socket)
}

/// Where the owner of the repository at `repository` records the socket it bound.
fn record(repository: &Path) -> PathBuf {
    repository.join(".lore/mount-endpoint")
}

/// The endpoint of a repository whose path is too long for a socket address, when the
/// session has a runtime directory: a socket there, named after the canonical repository
/// directory.
fn runtime_endpoint(runtime: &Path, repository: &Path) -> PathBuf {
    let canonical = fs::canonicalize(repository).expect("canonical repository");
    let name = blake3::hash(canonical.as_os_str().as_encoded_bytes()).to_hex()[..32].to_owned();
    runtime.join("lore-mount").join(name)
}

/// A repository with one seed revision, a mountpoint, and the process serving it.
struct Workspace {
    dir: tempfile::TempDir,
    repository: PathBuf,
    view: PathBuf,
    elsewhere: PathBuf,
    provider: Option<Child>,
    /// The `XDG_RUNTIME_DIR` the CLI runs with; none unless a test sets one.
    runtime: Option<PathBuf>,
}

impl Workspace {
    /// `None` when FUSE is unavailable and the test must be skipped.
    fn seeded(files: &[(&str, &str)]) -> Option<Self> {
        Self::seeded_at("repository", files)
    }

    /// The same, with the repository in the directory `name`.
    fn seeded_at(name: &str, files: &[(&str, &str)]) -> Option<Self> {
        Self::seeded_in(name, "view", files)
    }

    /// The same, with the repository in the directory `name` and the mountpoint at `view`.
    fn seeded_in(name: &str, view: &str, files: &[(&str, &str)]) -> Option<Self> {
        if !fuse_available() {
            return None;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
        let workspace = Self {
            repository: base.join(name),
            view: base.join(view),
            elsewhere: base.join("elsewhere"),
            provider: None,
            runtime: None,
            dir,
        };
        for directory in [
            &workspace.repository,
            &workspace.view,
            &workspace.elsewhere,
            &base.join("home"),
        ] {
            fs::create_dir_all(directory).expect("create directory");
        }
        workspace.ok(
            &workspace.repository,
            &["repository", "create", "mounted-commands"],
        );
        let mut stage = vec!["file", "stage"];
        for (path, content) in files {
            let target = workspace.repository.join(path);
            fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
            fs::write(target, content).expect("write seed file");
            stage.push(path);
        }
        workspace.ok(&workspace.repository, &stage);
        workspace.ok(&workspace.repository, &["commit", "seed"]);
        Some(workspace)
    }

    fn base(&self) -> PathBuf {
        fs::canonicalize(self.dir.path()).expect("canonical tempdir")
    }

    /// The CLI, isolated from the developer's own configuration, with no server to reach.
    fn command(&self, cwd: &Path) -> Command {
        let base = self.base();
        let mut command = Command::new(LORE);
        command
            .current_dir(cwd)
            .env("HOME", base.join("home"))
            .env("LORE_GLOBAL_PATH", base.join("global"))
            .env("LORE_SERVER_URL", "lore://127.0.0.1:1")
            .env("LORE_LOCK_TIMEOUT_SECS", "1")
            .env("NO_COLOR", "1")
            .env_remove("LORE_USE_SERVICE")
            .env_remove("LORE_VFS_BACKING")
            .env_remove("XDG_RUNTIME_DIR")
            .arg("--offline")
            .arg("--repository")
            .arg(&self.repository);
        if let Some(runtime) = &self.runtime {
            command.env("XDG_RUNTIME_DIR", runtime);
        }
        command
    }

    fn run(&self, cwd: &Path, args: &[&str]) -> Output {
        self.command(cwd).args(args).output().expect("run lore")
    }

    /// Run a command that must succeed; returns what it printed.
    fn ok(&self, cwd: &Path, args: &[&str]) -> String {
        let output = self.run(cwd, args);
        let text = text(&output);
        assert!(output.status.success(), "lore {args:?} failed:\n{text}");
        text
    }

    /// Run a command that must fail; returns what it printed. A refused command may say
    /// many things, but never that the workspace is clean.
    fn refused(&self, cwd: &Path, args: &[&str]) -> String {
        let output = self.run(cwd, args);
        let text = text(&output);
        assert!(
            !output.status.success(),
            "lore {args:?} must be refused:\n{text}"
        );
        assert!(
            !text.contains(CLEAN),
            "a refused command reported a clean workspace:\n{text}"
        );
        text
    }

    /// The revision the workspace is at, as the GRID hooks read it.
    fn revision(&self) -> String {
        let output = self.ok(&self.repository, &["--json", "status", "--revision-only"]);
        output
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|event| event["tagName"] == "repositoryStatusRevision")
            .and_then(|event| event["data"]["revision"].as_str().map(str::to_owned))
            .unwrap_or_else(|| panic!("no revision in:\n{output}"))
    }

    /// The branch the workspace is on, as `lore status` names it.
    fn branch(&self) -> String {
        let status = self.ok(&self.repository, &["status"]);
        status
            .lines()
            .find_map(|line| line.strip_prefix("On branch "))
            .and_then(|rest| rest.split_whitespace().next())
            .unwrap_or_else(|| panic!("no branch in:\n{status}"))
            .to_owned()
    }

    /// Record everything changed through the mount as one revision; returns it.
    fn commit(&self, message: &str) -> String {
        self.ok(&self.repository, &["stage", "."]);
        self.ok(&self.repository, &["commit", message]);
        self.revision()
    }

    fn overlay_has(&self, backing: &str, path: &str) -> bool {
        self.backing(backing).join(path).symlink_metadata().is_ok()
    }

    /// What a process that has nothing to do with this one reads through the mount.
    fn read_afresh(&self, path: &str) -> String {
        let output = Command::new("cat")
            .arg(self.view.join(path))
            .output()
            .expect("run cat");
        assert!(output.status.success(), "cat {path}: {}", text(&output));
        String::from_utf8(output.stdout).expect("utf-8")
    }

    fn scan(&self) -> String {
        self.ok(&self.repository, &["status", "--scan"])
    }

    fn backing(&self, name: &str) -> PathBuf {
        self.base().join(name)
    }

    fn mount(&mut self, backing: &str, options: &[&str]) {
        assert!(self.provider.is_none(), "already mounted");
        let log = fs::File::create(self.base().join("provider.log")).expect("provider log");
        let mut provider = self
            .command(&self.repository)
            .arg("mount")
            .arg(&self.view)
            .arg("--backing")
            .arg(self.backing(backing))
            .args(options)
            .stdout(log.try_clone().expect("provider log"))
            .stderr(log)
            .spawn()
            .expect("spawn lore mount");
        let deadline = Instant::now() + Duration::from_secs(30);
        while !is_mounted(&self.view) {
            let exited = provider.try_wait().expect("provider status").is_some();
            assert!(
                !exited && Instant::now() < deadline,
                "lore mount did not serve {}:\n{}",
                self.view.display(),
                fs::read_to_string(self.base().join("provider.log")).unwrap_or_default()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        self.provider = Some(provider);
        // The mount is in the table before the kernel has finished its handshake with the
        // provider. A first request waits for it; unmounting before that fails the mount.
        fs::read_dir(&self.view).expect("list the mount");
    }

    /// Take the mountpoint away as `lore unmount` does or, with `lazy`, even while a file
    /// is open through it.
    fn fusermount(&self, lazy: bool) {
        // The tests run as threads of one process and each starts other processes. A child
        // forked by another test holds this test's descriptors and mappings from its fork
        // to its exec, and the kernel calls the mount busy for that moment.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let output = Command::new("fusermount3")
                .arg("-u")
                .args(lazy.then_some("-z"))
                .arg(&self.view)
                .output()
                .expect("fusermount3");
            if output.status.success() {
                break;
            }
            let reason = text(&output);
            assert!(
                reason.contains("busy") && Instant::now() < deadline,
                "unmount failed: {reason}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The process that served the mountpoint, which was just unmounted, must exit within
    /// [`ENDS_WITHIN`], and successfully. Returns what it logged.
    fn ended(&mut self) -> String {
        let mut provider = self.provider.take().expect("mounted");
        let log = self.base().join("provider.log");
        let deadline = Instant::now() + ENDS_WITHIN;
        let status = loop {
            if let Some(status) = provider.try_wait().expect("provider status") {
                break status;
            }
            if Instant::now() >= deadline {
                // Left for `drop` to stop.
                self.provider = Some(provider);
                panic!(
                    "lore mount is still running {ENDS_WITHIN:?} after its mountpoint was \
                     unmounted:\n{}",
                    fs::read_to_string(log).unwrap_or_default()
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let log = fs::read_to_string(log).unwrap_or_default();
        assert!(status.success(), "lore mount exited with {status}:\n{log}");
        log
    }

    fn unmount(&mut self) {
        self.fusermount(false);
        self.ended();
    }

    fn write(&self, path: &str, content: &str) {
        let target = self.view.join(path);
        fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
        fs::write(target, content).expect("write through the mount");
    }

    fn read(&self, path: &str) -> String {
        fs::read_to_string(self.view.join(path)).expect("read through the mount")
    }

    /// Every file the mount shows, with its content.
    fn tree(&self) -> Vec<(String, String)> {
        fn walk(root: &Path, directory: &Path, files: &mut Vec<(String, String)>) {
            for entry in fs::read_dir(directory).expect("list through the mount") {
                let path = entry.expect("directory entry").path();
                if path.is_dir() {
                    walk(root, &path, files);
                } else {
                    let relative = path.strip_prefix(root).expect("under the mount");
                    files.push((
                        relative.to_str().expect("utf-8").to_owned(),
                        fs::read_to_string(&path).expect("read through the mount"),
                    ));
                }
            }
        }
        let mut files = Vec::new();
        walk(&self.view, &self.view, &mut files);
        files.sort();
        files
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        if let Some(mut provider) = self.provider.take() {
            let _ = Command::new("fusermount3")
                .args(["-u", "-z"])
                .arg(&self.view)
                .status();
            let _ = provider.kill();
            let _ = provider.wait();
        }
    }
}

fn pairs(files: &[(&str, &str)]) -> Vec<(String, String)> {
    files
        .iter()
        .map(|(path, content)| ((*path).to_owned(), (*content).to_owned()))
        .collect()
}

/// Whether another process holds the repository's exclusive lock right now; `None` when
/// the repository is gone (a failed test has removed it).
fn lock_is_held(repository: &Path) -> Option<bool> {
    let lock = fs::File::open(repository.join(".lore/lock")).ok()?;
    // SAFETY: flock on a file descriptor this function owns.
    let acquired = unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0;
    Some(!acquired)
}

/// A process in a mount namespace of its own, made while the workspace was mounted: it
/// has a mount of the workspace that unmounting here does not take down.
struct OtherNamespace(Child);

impl OtherNamespace {
    /// `None` where this user cannot make a mount namespace.
    fn holding(mountpoint: &Path) -> Option<Self> {
        // Private: whatever this host propagates, nothing reaches the new namespace.
        let unshare = |command: &[&str]| {
            let mut unshare = Command::new("unshare");
            unshare
                .args(["--user", "--map-root-user", "--mount"])
                .args(["--propagation", "private"])
                .args(command)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            unshare
        };
        if !unshare(&["true"])
            .status()
            .is_ok_and(|status| status.success())
        {
            eprintln!("skipping: this user cannot make a mount namespace (unshare --user --mount)");
            return None;
        }
        let holder = Self(unshare(&["sleep", "600"]).spawn().expect("unshare"));
        let process = PathBuf::from(format!("/proc/{}", holder.0.id()));
        let here = fs::read_link("/proc/self/ns/mnt").expect("this mount namespace");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let elsewhere =
                fs::read_link(process.join("ns/mnt")).is_ok_and(|theirs| theirs != here);
            let mounts = fs::read_to_string(process.join("mountinfo")).unwrap_or_default();
            let holds = mounts.lines().any(|line| {
                line.split(' ').nth(4) == mountpoint.to_str() && line.contains(" - fuse ")
            });
            if elsewhere && holds {
                return Some(holder);
            }
            assert!(
                Instant::now() < deadline,
                "the other mount namespace has no mount of {}:\n{mounts}",
                mountpoint.display()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for OtherNamespace {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// The workflow of GenRobo/GRID#3670: read, check the revision, edit, see the edit, record
// it, and read it back — without the mount ever going away, and without the unrelated file
// ever being fetched into the overlay.
#[test]
fn a_separate_process_checks_edits_and_commits_through_a_live_mount() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("edit.bin", "original bytes\n"),
        ("cold.bin", "unrelated bytes\n"),
    ]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let seed = workspace.revision();
    assert_eq!(workspace.read("edit.bin"), "original bytes\n");
    assert!(workspace.scan().contains(CLEAN));

    workspace.write("edit.bin", "edited through the mount\n");
    let dirty = workspace.scan();
    assert!(dirty.contains("M edit.bin"), "{dirty}");
    assert!(dirty.contains("Tracked changes: 1 modified"), "{dirty}");
    assert!(!dirty.contains(CLEAN), "{dirty}");
    assert_eq!(workspace.revision(), seed, "a scan records nothing");

    workspace.ok(&workspace.elsewhere, &["file", "stage", "edit.bin"]);
    workspace.ok(&workspace.repository, &["commit", "edit"]);
    let recorded = workspace.revision();
    assert_ne!(recorded, seed);
    assert!(workspace.scan().contains(CLEAN));
    assert_eq!(workspace.read("edit.bin"), "edited through the mount\n");

    // Scanning hashed the edit, not the file nobody touched.
    assert!(!workspace.backing("overlay").join("cold.bin").exists());

    // The recorded revision holds the edited bytes: a mount with nothing in its overlay
    // serves them, next to the untouched file.
    workspace.unmount();
    workspace.mount("fresh-overlay", &[]);
    assert_eq!(workspace.revision(), recorded);
    assert_eq!(
        workspace.tree(),
        pairs(&[
            ("cold.bin", "unrelated bytes\n"),
            ("edit.bin", "edited through the mount\n")
        ])
    );
    assert!(!workspace.backing("fresh-overlay").join("cold.bin").exists());
    workspace.unmount();
}

#[test]
fn adds_renames_and_deletes_through_the_mount_are_staged_as_made() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("keep.bin", "keep\n"),
        ("edit.bin", "before\n"),
        ("gone.bin", "gone\n"),
        ("old-name.bin", "renamed content\n"),
        ("sub/cold-gone.bin", "never read\n"),
        ("sub/keep.bin", "nested keep\n"),
    ]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let seed = workspace.revision();

    workspace.write("edit.bin", "after\n");
    workspace.write("new.bin", "new\n");
    workspace.write("sub/fresh/deep.bin", "deep\n");
    fs::remove_file(workspace.view.join("gone.bin")).expect("delete through the mount");
    // Deleted without ever having been read: it was never in the overlay.
    fs::remove_file(workspace.view.join("sub/cold-gone.bin")).expect("delete a cold file");
    fs::rename(
        workspace.view.join("old-name.bin"),
        workspace.view.join("new-name.bin"),
    )
    .expect("rename through the mount");

    let status = workspace.scan();
    for change in [
        "M edit.bin",
        "A new.bin",
        "A sub/fresh/deep.bin",
        "D gone.bin",
        "D sub/cold-gone.bin",
        "D old-name.bin",
        "A new-name.bin",
    ] {
        assert!(status.contains(change), "missing `{change}` in:\n{status}");
    }
    assert!(!status.contains("keep.bin"), "{status}");

    // What GRID's `git lore-commit` runs: scan, stage everything marked, commit.
    workspace.ok(&workspace.repository, &["stage", "."]);
    workspace.ok(&workspace.repository, &["commit", "changes"]);
    assert_ne!(workspace.revision(), seed);
    assert!(workspace.scan().contains(CLEAN));

    let expected = pairs(&[
        ("edit.bin", "after\n"),
        ("keep.bin", "keep\n"),
        ("new-name.bin", "renamed content\n"),
        ("new.bin", "new\n"),
        ("sub/fresh/deep.bin", "deep\n"),
        ("sub/keep.bin", "nested keep\n"),
    ]);
    assert_eq!(
        workspace.tree(),
        expected,
        "the live mount after the commit"
    );
    workspace.unmount();
    workspace.mount("fresh-overlay", &[]);
    assert_eq!(workspace.tree(), expected, "the recorded revision");
    workspace.unmount();
}

// A scan of the overlay cannot see a deletion: the file is absent from it either way. The
// deletion the mount recorded must still make the workspace dirty.
#[test]
fn a_deletion_alone_is_never_reported_clean() {
    let Some(mut workspace) = Workspace::seeded(&[("keep.bin", "keep\n"), ("gone.bin", "gone\n")])
    else {
        return;
    };
    workspace.mount("overlay", &[]);
    fs::remove_file(workspace.view.join("gone.bin")).expect("delete through the mount");

    let status = workspace.scan();
    assert!(status.contains("D gone.bin"), "{status}");
    assert!(status.contains("Tracked changes: 1 deleted"), "{status}");
    assert!(!status.contains(CLEAN), "{status}");
    // And it stays so: a second scan must not forget what the first one reported.
    assert!(workspace.scan().contains("D gone.bin"));

    workspace.ok(&workspace.repository, &["stage", "."]);
    workspace.ok(&workspace.repository, &["commit", "delete"]);
    assert_eq!(workspace.tree(), pairs(&[("keep.bin", "keep\n")]));
    workspace.unmount();
}

// The files deleted from a directory stay deleted when the directory itself is deleted and
// then created again, whatever commands ran in between.
#[test]
fn a_directory_deleted_and_created_again_comes_back_empty() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("keep.bin", "keep\n"),
        ("dir/a.bin", "a\n"),
        ("dir/b.bin", "b\n"),
    ]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let directory = workspace.view.join("dir");

    // A directory with projected files in it is not empty.
    assert!(fs::remove_dir(&directory).is_err());
    fs::remove_file(directory.join("a.bin")).expect("delete through the mount");
    fs::remove_file(directory.join("b.bin")).expect("delete through the mount");
    fs::remove_dir(&directory).expect("remove the emptied directory");
    let status = workspace.scan();
    // A deleted directory stands for everything that was in it.
    assert!(status.contains("D dir/"), "{status}");
    assert!(!status.contains(CLEAN), "{status}");
    assert!(!directory.exists());

    fs::create_dir(&directory).expect("create the directory again");
    let listed = fs::read_dir(&directory).expect("list").count();
    assert_eq!(listed, 0, "deleted files came back with their directory");
    workspace.scan();
    assert_eq!(fs::read_dir(&directory).expect("list").count(), 0);

    workspace.write("dir/c.bin", "c\n");
    workspace.scan();
    workspace.ok(&workspace.repository, &["stage", "."]);
    workspace.ok(&workspace.repository, &["commit", "replace the directory"]);
    let expected = pairs(&[("dir/c.bin", "c\n"), ("keep.bin", "keep\n")]);
    assert_eq!(
        workspace.tree(),
        expected,
        "the live mount after the commit"
    );
    workspace.unmount();
    workspace.mount("fresh-overlay", &[]);
    assert_eq!(workspace.tree(), expected, "the recorded revision");
    workspace.unmount();
}

#[test]
fn paths_are_taken_as_the_caller_sees_them() {
    let Some(mut workspace) = Workspace::seeded(&[("sub/a.bin", "a\n"), ("cold.bin", "cold\n")])
    else {
        return;
    };
    workspace.mount("overlay", &[]);
    workspace.write("sub/a.bin", "a edited\n");
    workspace.write("sub/b.bin", "b\n");
    workspace.write("top.bin", "top\n");

    // From inside the mountpoint, relative to where the caller stands.
    workspace.ok(&workspace.view.join("sub"), &["file", "stage", "a.bin"]);
    // By its absolute path under the mountpoint.
    let top = workspace.view.join("top.bin");
    workspace.ok(
        &workspace.elsewhere,
        &["file", "stage", top.to_str().expect("utf-8")],
    );
    let staged = workspace.ok(&workspace.repository, &["status"]);
    let (staged, unstaged) = staged
        .split_once("Untracked files:")
        .unwrap_or_else(|| panic!("sub/b.bin must still be unstaged:\n{staged}"));
    assert!(staged.contains("M sub/a.bin"), "{staged}");
    assert!(staged.contains("A top.bin"), "{staged}");
    assert!(unstaged.contains("A sub/b.bin"), "{unstaged}");

    // Nothing outside the workspace, and nothing the overlay cannot vouch for.
    let outside = workspace.refused(&workspace.elsewhere, &["file", "stage", "/etc/hostname"]);
    assert!(
        outside.contains("outside the mounted workspace"),
        "{outside}"
    );
    let escape = workspace.refused(&workspace.view, &["file", "stage", "../elsewhere/x"]);
    assert!(escape.contains("workspace"), "{escape}");
    let metadata = workspace.refused(&workspace.view, &["file", "stage", ".lore/id"]);
    assert!(metadata.contains("reserved workspace path"), "{metadata}");
    // A file nobody wrote is absent from the overlay. That is not a deletion to stage.
    let cold = workspace.run(&workspace.view, &["file", "stage", "cold.bin"]);
    assert!(!text(&cold).contains("1 deleted"), "{}", text(&cold));
    workspace.ok(&workspace.repository, &["commit", "paths"]);
    assert_eq!(workspace.read("cold.bin"), "cold\n");
    workspace.unmount();
}

// The owner keeps its lock for the whole life of the mount. Commands it does not accept
// meet that lock, before and after the commands it does accept; nothing ever opens the
// repository a second time.
#[test]
fn the_repository_lock_is_held_from_mount_to_unmount() {
    let Some(mut workspace) = Workspace::seeded(&[("edit.bin", "original\n")]) else {
        return;
    };
    workspace.mount("overlay", &[]);

    let stop = Arc::new(AtomicBool::new(false));
    let probes = Arc::new(AtomicUsize::new(0));
    let released = Arc::new(AtomicUsize::new(0));
    let prober = std::thread::spawn({
        let (stop, probes, released) = (stop.clone(), probes.clone(), released.clone());
        let repository = workspace.repository.clone();
        move || {
            while !stop.load(Ordering::Relaxed) {
                match lock_is_held(&repository) {
                    Some(true) => {}
                    Some(false) => {
                        released.fetch_add(1, Ordering::Relaxed);
                    }
                    None => return,
                }
                probes.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_micros(200));
            }
        }
    });

    for round in 0..3 {
        let unstage = workspace.refused(&workspace.repository, &["unstage", "edit.bin"]);
        assert!(unstage.contains(LOCKED), "{unstage}");
        workspace.write("edit.bin", &format!("round {round}\n"));
        assert!(workspace.scan().contains("M edit.bin"));
        workspace.ok(&workspace.repository, &["stage", "."]);
        workspace.ok(&workspace.repository, &["commit", "round"]);
        let branches = workspace.ok(&workspace.repository, &["--json", "branch", "list"]);
        assert!(branches.contains("branchListEntry"), "{branches}");
        let verified = workspace.ok(&workspace.repository, &["--json", "repository", "verify"]);
        assert!(verified.contains("repositoryVerifyStateEnd"), "{verified}");
    }
    // Not admitted through the mount, whatever its options: a scan cannot stage a sparse
    // overlay, and the owner runs none of the other commands.
    let scan = workspace.refused(&workspace.repository, &["file", "stage", "--scan", "."]);
    assert!(
        scan.contains("A scan cannot stage through a live FUSE mount"),
        "{scan}"
    );
    let reset = workspace.refused(&workspace.repository, &["status", "--reset"]);
    assert!(
        reset.contains("not supported through a mounted workspace"),
        "{reset}"
    );
    let selective = workspace.refused(&workspace.repository, &["sync", "--root-file", "a"]);
    assert!(
        selective.contains("not supported through a mounted workspace"),
        "{selective}"
    );
    for command in [
        &["reset", "edit.bin"][..],
        &["branch", "archive", "main"],
        &["file", "unstage", "edit.bin"],
    ] {
        let refusal = workspace.refused(&workspace.repository, command);
        assert!(refusal.contains(LOCKED), "{command:?}: {refusal}");
    }

    stop.store(true, Ordering::Relaxed);
    prober.join().expect("lock prober");
    assert!(
        probes.load(Ordering::Relaxed) > 100,
        "the lock was barely probed"
    );
    assert_eq!(
        released.load(Ordering::Relaxed),
        0,
        "the repository lock was free at some point while the mount was live"
    );

    workspace.unmount();
    assert_eq!(lock_is_held(&workspace.repository), Some(false));
    // With the mount gone the same command opens the repository itself.
    assert!(
        !text(&workspace.run(&workspace.repository, &["unstage", "edit.bin"])).contains(LOCKED)
    );
}

// The kernel ends a FUSE session with the last mount of the filesystem, wherever that is.
// A mount namespace made while the workspace is mounted has one of its own, and nothing
// says its owner ever looks at it: a service or a sandbox started at that moment is enough.
// Unmounting must give the repository back all the same, not when that process exits.
#[test]
fn a_mount_another_mount_namespace_holds_ends_when_it_is_unmounted() {
    let Some(mut workspace) = Workspace::seeded(&[("edit.bin", "original\n")]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    assert_eq!(workspace.read("edit.bin"), "original\n");
    let Some(_first) = OtherNamespace::holding(&workspace.view) else {
        return;
    };
    workspace.write("edit.bin", "edited\n");

    workspace.fusermount(false);
    let log = workspace.ended();
    assert!(log.contains("was unmounted here"), "{log}");
    assert_eq!(lock_is_held(&workspace.repository), Some(false));
    let recorded = workspace.revision();

    // The same again with a caller connected that the owner has not answered yet. The
    // first namespace is still there, with its mount of a filesystem nobody serves.
    workspace.mount("overlay", &[]);
    assert_eq!(workspace.read("edit.bin"), "edited\n");
    assert!(workspace.scan().contains("M edit.bin"));
    assert_eq!(workspace.revision(), recorded);
    let _second = OtherNamespace::holding(&workspace.view).expect("a second mount namespace");
    let socket = fs::read_to_string(record(&workspace.repository)).expect("endpoint record");
    let mut caller = UnixStream::connect(socket).expect("connect to the owner");
    caller
        .set_read_timeout(Some(ENDS_WITHIN))
        .expect("read timeout");

    workspace.fusermount(false);
    let log = workspace.ended();
    assert!(log.contains("was unmounted here"), "{log}");
    assert_eq!(lock_is_held(&workspace.repository), Some(false));
    // The owner hung up: the caller is not left waiting for an answer.
    let mut unanswered = Vec::new();
    caller
        .read_to_end(&mut unanswered)
        .expect("the owner closed the connection");
    assert_eq!(workspace.revision(), recorded);
}

// A lazy unmount takes the mountpoint away under a file that is open through it, and the
// kernel keeps the session for that file. The mount ends all the same: the commands it
// was running or had queued get an answer that is true or a failure, and the file fails
// from then on rather than being written where nothing records it.
#[test]
fn a_mount_unmounted_under_an_open_file_ends_and_its_commands_fail_closed() {
    let Some(mut workspace) = Workspace::seeded(&[("edit.bin", "original\n")]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let mut open = fs::OpenOptions::new()
        .write(true)
        .open(workspace.view.join("edit.bin"))
        .expect("open through the mount");
    open.write_all(b"written before\n")
        .expect("write through the mount");

    // One behind the other: the owner gives the writer a moment to close its file before
    // it refuses each of them, so the unmount finds one in flight and the others queued.
    let callers: Vec<Child> = (0..3)
        .map(|_| {
            workspace
                .command(&workspace.repository)
                .env("LORE_LOCK_TIMEOUT_SECS", "20")
                .args(["status", "--scan"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn lore status")
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));

    workspace.fusermount(true);
    let log = workspace.ended();
    assert!(log.contains("was unmounted here"), "{log}");
    assert_eq!(lock_is_held(&workspace.repository), Some(false));

    for caller in callers {
        let output = caller.wait_with_output().expect("lore status");
        let said = text(&output);
        assert!(
            !said.contains(CLEAN),
            "a command reported a clean workspace:\n{said}"
        );
        // Refused for the open file, cut off with the owner, or run by the caller itself
        // once the mount had ended.
        assert!(
            output.status.success()
                || said.contains("open for writing")
                || said.contains("Mounted workspace command failed"),
            "{said}"
        );
    }
    assert!(
        open.write_all(b"written after\n").is_err(),
        "a write through a mount that has ended was accepted"
    );
    drop(open);

    workspace.mount("overlay", &[]);
    assert_eq!(workspace.read("edit.bin"), "written before\n");
    assert!(workspace.scan().contains("M edit.bin"));
    workspace.unmount();
}

// A result is reported only once it is durable in the owner's stores: killing the owner
// the moment the commit returns must not lose the revision.
#[test]
fn a_commit_acknowledged_through_the_mount_survives_the_owner() {
    let Some(mut workspace) = Workspace::seeded(&[("edit.bin", "original\n")]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let seed = workspace.revision();
    workspace.write("edit.bin", "must survive\n");
    workspace.ok(&workspace.repository, &["file", "stage", "edit.bin"]);
    workspace.ok(&workspace.repository, &["commit", "durable"]);

    let mut provider = workspace.provider.take().expect("mounted");
    provider.kill().expect("kill the owner");
    provider.wait().expect("owner exit");
    let _ = Command::new("fusermount3")
        .args(["-u", "-z"])
        .arg(&workspace.view)
        .status();
    assert_eq!(lock_is_held(&workspace.repository), Some(false));

    let recorded = workspace.revision();
    assert_ne!(recorded, seed);
    workspace.mount("fresh-overlay", &[]);
    assert_eq!(workspace.read("edit.bin"), "must survive\n");
    workspace.unmount();
}

#[test]
fn a_read_only_mount_reports_and_records_nothing() {
    let Some(mut workspace) = Workspace::seeded(&[("edit.bin", "original\n")]) else {
        return;
    };
    // An earlier writable mount left an edit in the overlay.
    workspace.mount("overlay", &[]);
    workspace.write("edit.bin", "edited\n");
    workspace.unmount();
    let seed = workspace.revision();

    workspace.mount("overlay", &["--read-only"]);
    assert_eq!(workspace.read("edit.bin"), "edited\n");
    assert!(fs::write(workspace.view.join("edit.bin"), "again\n").is_err());

    // What a pin check and a dirty check need is answered...
    assert_eq!(workspace.revision(), seed);
    assert!(workspace.scan().contains("M edit.bin"));
    let branches = workspace.ok(&workspace.repository, &["--json", "branch", "list"]);
    assert!(branches.contains("branchListEntry"), "{branches}");
    let history = workspace.ok(&workspace.repository, &["--json", "history", "10"]);
    assert!(history.contains(&seed), "{history}");
    let verified = workspace.ok(&workspace.repository, &["--json", "repository", "verify"]);
    assert!(verified.contains("repositoryVerifyStateEnd"), "{verified}");
    let heal = workspace.refused(&workspace.repository, &["repository", "verify", "--heal"]);
    assert!(
        heal.contains("not supported through a mounted workspace"),
        "{heal}"
    );
    // ...and nothing is recorded through it.
    for command in [
        &["sync"][..],
        &["branch", "create", "other"],
        &["branch", "switch", "main"],
        &["file", "stage", "edit.bin"],
        &["stage", "."],
        &["commit", "from a read-only mount"],
        &["push"],
        &["sync"],
        &["branch", "create", "other"],
        &["branch", "switch", "main"],
    ] {
        let refusal = workspace.refused(&workspace.repository, command);
        assert!(
            refusal.contains("mounted read-only"),
            "{command:?}: {refusal}"
        );
    }
    let unstage = workspace.refused(&workspace.repository, &["unstage", "edit.bin"]);
    assert!(unstage.contains(LOCKED), "{unstage}");
    workspace.unmount();
    assert_eq!(workspace.revision(), seed, "nothing was recorded");
    assert!(workspace.scan().contains("M edit.bin"));
}

// A file deleted through the mount is staged by the name it had, from wherever the caller
// stands: nothing is left at that path to find.
#[test]
fn a_deleted_file_is_staged_by_name() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("keep.bin", "keep\n"),
        ("gone.bin", "gone\n"),
        ("sub/cold-gone.bin", "never read\n"),
    ]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    fs::remove_file(workspace.view.join("gone.bin")).expect("delete through the mount");
    fs::remove_file(workspace.view.join("sub/cold-gone.bin")).expect("delete a cold file");

    workspace.ok(&workspace.elsewhere, &["file", "stage", "gone.bin"]);
    workspace.ok(
        &workspace.view.join("sub"),
        &["file", "stage", "cold-gone.bin"],
    );
    let staged = workspace.ok(&workspace.repository, &["status"]);
    assert!(staged.contains("Changes staged for commit:"), "{staged}");
    assert!(staged.contains("D gone.bin"), "{staged}");
    assert!(staged.contains("D sub/cold-gone.bin"), "{staged}");
    // A name that was never a file here is not a deletion.
    let unknown = workspace.run(&workspace.elsewhere, &["file", "stage", "never.bin"]);
    assert!(!text(&unknown).contains("1 deleted"), "{}", text(&unknown));

    workspace.ok(&workspace.repository, &["commit", "delete by name"]);
    assert_eq!(workspace.tree(), pairs(&[("keep.bin", "keep\n")]));
    workspace.unmount();
}

// Finding the owner depends on where the repository is and on nothing else. Here the
// repository's path is too long for a socket address, so the owner binds in its session's
// runtime directory; a caller with another runtime directory, or none, in another working
// directory, reaches it through the record in the repository's metadata.
#[test]
fn a_caller_needs_only_the_repository_to_find_the_owner() {
    let Some(mut workspace) = Workspace::seeded_at(&"r".repeat(100), &[("edit.bin", "original\n")])
    else {
        return;
    };
    let runtime = workspace.base().join("run");
    let other = workspace.base().join("other-run");
    for directory in [&runtime, &other] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .expect("runtime directory");
    }
    workspace.runtime = Some(runtime.clone());
    workspace.mount("overlay", &[]);

    let socket = runtime_endpoint(&runtime, &workspace.repository);
    let info = fs::symlink_metadata(&socket).expect("endpoint in the runtime directory");
    assert!(info.file_type().is_socket());
    let directory = fs::symlink_metadata(socket.parent().expect("parent")).expect("directory");
    assert_eq!(directory.mode() & 0o777, 0o700);
    assert!(!endpoint(&workspace.repository).1.exists());
    let recorded = record(&workspace.repository);
    let info = fs::symlink_metadata(&recorded).expect("endpoint record");
    assert!(info.is_file());
    assert_eq!(info.mode() & 0o777, 0o600);
    assert_eq!(
        fs::read(&recorded).expect("record"),
        socket.as_os_str().as_encoded_bytes()
    );

    workspace.write("edit.bin", "edited\n");
    for caller in [None, Some(other.clone()), Some(runtime.clone())] {
        workspace.runtime = caller;
        for cwd in [&workspace.elsewhere, &workspace.view, &workspace.repository] {
            let scan = workspace.ok(cwd, &["status", "--scan"]);
            // The path is shown as that caller would name it.
            assert!(
                scan.contains("edit.bin") && scan.contains("1 modified"),
                "{scan}"
            );
        }
    }
    assert!(!other.join("lore-mount").exists());

    workspace.unmount();
    assert!(!socket.exists());
    assert!(!recorded.exists(), "the record goes away with the mount");
}

// A record that outlives its owner names a socket nobody answers, and one that names the
// owner of another repository gets the caller nothing from it: no state of that
// repository, and no second store of this one.
#[test]
fn a_stale_endpoint_record_fails_closed() {
    let Some(mut served) = Workspace::seeded(&[("served.bin", "served\n")]) else {
        return;
    };
    let Some(mut other) = Workspace::seeded(&[("other.bin", "other\n")]) else {
        return;
    };
    served.mount("overlay", &[]);
    served.write("served.bin", "edited\n");
    let live = fs::read(record(&served.repository)).expect("record");

    // The record of the other repository names the served one's owner.
    fs::write(record(&other.repository), &live).expect("write record");
    fs::set_permissions(
        record(&other.repository),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .expect("chmod");
    for command in [&["status", "--scan"][..], &["commit", "elsewhere"]] {
        let refusal = other.refused(&other.repository, command);
        assert!(
            refusal.contains("repository mismatch"),
            "{command:?}: {refusal}"
        );
        assert!(!refusal.contains("served.bin"), "{refusal}");
    }
    assert!(served.scan().contains("M served.bin"));

    // The owner dies without cleaning up: its record and its socket stay.
    let mut provider = served.provider.take().expect("mounted");
    provider.kill().expect("kill the owner");
    provider.wait().expect("owner exit");
    let _ = Command::new("fusermount3")
        .args(["-u", "-z"])
        .arg(&served.view)
        .status();
    assert_eq!(fs::read(record(&served.repository)).expect("record"), live);
    // Nobody answers at either record: both callers open their repository themselves,
    // under its lock, as if there had never been a mount.
    assert!(other.scan().contains(CLEAN));
    assert_eq!(lock_is_held(&served.repository), Some(false));
    let revision = served.ok(&served.repository, &["--json", "status", "--revision-only"]);
    assert!(revision.contains("repositoryStatusRevision"), "{revision}");

    // The next mount replaces the record with its own.
    other.mount("overlay", &[]);
    assert_ne!(fs::read(record(&other.repository)).expect("record"), live);
    assert!(other.scan().contains(CLEAN));
    other.unmount();
}

// An open write handle can change a file after a command hashed it. The owner refuses
// rather than report, stage or commit a state it cannot vouch for.
#[test]
fn commands_are_refused_while_a_file_is_open_for_writing() {
    let Some(mut workspace) = Workspace::seeded(&[("edit.bin", "original\n")]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let seed = workspace.revision();

    let mut writer = fs::OpenOptions::new()
        .append(true)
        .open(workspace.view.join("edit.bin"))
        .expect("open for writing through the mount");
    writer.write_all(b"half of an edit, ").expect("write");
    for command in [
        &["status", "--scan"][..],
        &["--json", "status", "--revision-only"],
        &["file", "stage", "edit.bin"],
        &["commit", "torn"],
    ] {
        let refusal = workspace.refused(&workspace.repository, command);
        assert!(
            refusal.contains("files open for writing (edit.bin)"),
            "{command:?}: {refusal}"
        );
    }
    // The writer was not disturbed, and once it is done the whole edit is seen.
    writer.write_all(b"and the other half\n").expect("write");
    drop(writer);
    assert!(workspace.scan().contains("M edit.bin"));
    assert_eq!(workspace.revision(), seed);
    workspace.ok(&workspace.repository, &["stage", "."]);
    workspace.ok(&workspace.repository, &["commit", "whole"]);
    assert_eq!(
        workspace.read("edit.bin"),
        "original\nhalf of an edit, and the other half\n"
    );
    workspace.unmount();
}

#[test]
fn the_endpoint_is_private_to_the_user_and_named_after_the_repository() {
    let Some(mut workspace) = Workspace::seeded(&[("edit.bin", "original\n")]) else {
        return;
    };
    let (directory, socket) = endpoint(&workspace.repository);
    assert!(!socket.exists());
    workspace.mount("overlay", &[]);

    // SAFETY: geteuid takes no pointers and cannot fail.
    let uid = unsafe { libc::geteuid() };
    let info = fs::symlink_metadata(&directory).expect("endpoint directory");
    assert!(info.is_dir());
    assert_eq!(info.uid(), uid);
    assert_eq!(info.mode() & 0o777, 0o700, "only the owner may enter");
    let info = fs::symlink_metadata(&socket).expect("endpoint");
    assert!(info.file_type().is_socket());
    assert_eq!(info.uid(), uid);

    // The record names that socket, and only its owner can read it.
    let recorded = record(&workspace.repository);
    let info = fs::symlink_metadata(&recorded).expect("endpoint record");
    assert!(info.is_file());
    assert_eq!(info.uid(), uid);
    assert_eq!(info.mode() & 0o777, 0o600);
    assert_eq!(
        fs::read(&recorded).expect("record"),
        socket.as_os_str().as_encoded_bytes()
    );

    workspace.unmount();
    assert!(!socket.exists(), "the endpoint goes away with the mount");
    assert!(!recorded.exists(), "the record goes away with the mount");
}

// A peer that is not this build gets nothing: the command fails, says why, and reports no
// repository state. Here the "owner" is a listener that answers as another build.
#[test]
fn an_owner_of_another_build_fails_the_command() {
    let Some(workspace) = Workspace::seeded(&[("edit.bin", "original\n")]) else {
        return;
    };
    let (directory, socket) = endpoint(&workspace.repository);
    match fs::DirBuilder::new().mode(0o700).create(&directory) {
        Err(err) if err.kind() != std::io::ErrorKind::AlreadyExists => panic!("{err}"),
        _ => {}
    }
    let listener = UnixListener::bind(&socket).expect("bind the endpoint");
    fs::write(
        record(&workspace.repository),
        socket.as_os_str().as_encoded_bytes(),
    )
    .expect("record the endpoint");
    fs::set_permissions(
        record(&workspace.repository),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .expect("chmod");
    let impostor = std::thread::spawn(move || {
        let mut sent_anything = false;
        for _ in 0..3 {
            let (mut stream, _) = listener.accept().expect("accept");
            let hello = br#""lore-mounted/1/0000000000000000000000000000000000000000""#;
            stream
                .write_all(&(hello.len() as u32).to_be_bytes())
                .expect("hello length");
            stream.write_all(hello).expect("hello");
            let mut request = Vec::new();
            let _ = stream.read_to_end(&mut request);
            sent_anything |= !request.is_empty();
        }
        sent_anything
    });

    for command in [
        &["status", "--scan"][..],
        &["--json", "status", "--revision-only"],
        &["commit", "to another build"],
    ] {
        let refusal = workspace.refused(&workspace.repository, command);
        assert!(
            refusal.contains("different Lore build"),
            "{command:?}: {refusal}"
        );
    }
    assert!(
        !impostor.join().expect("impostor"),
        "a request was sent to a peer of another build"
    );
    fs::remove_file(&socket).expect("remove the endpoint");
    fs::remove_file(record(&workspace.repository)).expect("remove the record");

    // With no endpoint the command opens the repository itself, as it always did.
    assert!(workspace.scan().contains(CLEAN));
}

/// A file of the mount mapped into this process, with no descriptor left open on it.
struct Mapping {
    address: *mut libc::c_void,
    len: usize,
}

impl Mapping {
    fn of(path: &Path, len: usize) -> Self {
        let file = fs::File::open(path).expect("open for mapping");
        // SAFETY: a private read-only mapping of a file this function has open; the
        // result is checked, and unmapped exactly once in `drop`.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                file.as_raw_fd(),
                0,
            )
        };
        assert_ne!(address, libc::MAP_FAILED, "mmap through the mount");
        Self { address, len }
    }

    fn bytes(&self) -> &[u8] {
        // SAFETY: the mapping is `len` readable bytes until `drop`.
        unsafe { std::slice::from_raw_parts(self.address.cast::<u8>(), self.len) }
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: the address and length are those `mmap` returned.
        unsafe { libc::munmap(self.address, self.len) };
    }
}

// `lore sync <revision>` through the mount: backward, then forward. After each, every read
// through the mount is of the revision the workspace moved to — of a file that was read
// before the move, of one that never was, from this process and from a fresh one — and the
// files that changed are not fetched into the overlay to get there.
#[test]
fn a_live_mount_moves_between_revisions_and_serves_each_ones_bytes() {
    let seed = [
        ("read.bin", "read at one\n"),
        ("cold.bin", "cold at one\n"),
        ("same.bin", "the same in both\n"),
        ("gone/old.bin", "only in one\n"),
    ];
    let Some(mut workspace) = Workspace::seeded(&seed) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let one = workspace.revision();
    workspace.write("read.bin", "read at two, and longer than it was\n");
    workspace.write("cold.bin", "cold at two\n");
    workspace.write("new/added.bin", "only in two\n");
    fs::remove_file(workspace.view.join("gone/old.bin")).expect("delete through the mount");
    let two = workspace.commit("two");
    assert_ne!(one, two);
    let at_two = [
        ("cold.bin", "cold at two\n"),
        ("new/added.bin", "only in two\n"),
        ("read.bin", "read at two, and longer than it was\n"),
        ("same.bin", "the same in both\n"),
    ];
    assert_eq!(workspace.tree(), pairs(&at_two));

    // Backward. The overlay's copies of revision two would hide revision one: they go.
    workspace.ok(&workspace.repository, &["sync", &one]);
    assert_eq!(workspace.revision(), one);
    assert_eq!(workspace.read("read.bin"), "read at one\n");
    assert_eq!(workspace.read_afresh("read.bin"), "read at one\n");
    assert_eq!(workspace.read("gone/old.bin"), "only in one\n");
    assert!(!workspace.view.join("new/added.bin").exists());
    for path in ["read.bin", "cold.bin", "new/added.bin", "new"] {
        assert!(!workspace.overlay_has("overlay", path), "{path} stayed");
    }
    assert!(workspace.scan().contains(CLEAN));

    // Forward, with `read.bin` in the page cache from the reads above and `cold.bin` not
    // read at this revision at all.
    workspace.ok(&workspace.repository, &["sync", &two]);
    assert_eq!(workspace.revision(), two);
    assert_eq!(
        workspace.read("read.bin"),
        "read at two, and longer than it was\n"
    );
    assert_eq!(
        workspace.read_afresh("read.bin"),
        "read at two, and longer than it was\n"
    );
    assert_eq!(workspace.read("cold.bin"), "cold at two\n");
    assert_eq!(workspace.read_afresh("cold.bin"), "cold at two\n");
    assert!(!workspace.view.join("gone/old.bin").exists());
    assert_eq!(workspace.tree(), pairs(&at_two));
    assert!(workspace.scan().contains(CLEAN));
    // Nothing was materialized to get there.
    for (path, _) in at_two {
        assert!(
            !workspace.overlay_has("overlay", path),
            "{path} was fetched"
        );
    }

    // And back once more, now that everything was read at revision two.
    workspace.ok(&workspace.repository, &["sync", &one]);
    let mut at_one = pairs(&seed);
    at_one.sort();
    assert_eq!(workspace.tree(), at_one);
    workspace.unmount();

    // What the mount moved to is what the repository is at.
    assert_eq!(workspace.revision(), one);
}

// `lore branch create` and `lore branch switch` through the mount, as GRID's post-checkout
// hook runs them: the new branch is created where the workspace stands, and switching away
// and back changes the branch, the revision and the bytes together.
#[test]
fn a_live_mount_creates_a_branch_and_switches_between_branches() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("asset.bin", "asset on main\n"),
        ("other.bin", "untouched\n"),
    ]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let main = workspace.revision();
    assert_eq!(workspace.branch(), "main");

    workspace.ok(&workspace.repository, &["branch", "create", "feature"]);
    assert_eq!(workspace.branch(), "feature");
    // The hook then notes on the Lore branch which git branch it mirrors.
    let note = ["branch", "metadata", "set", "git-branch", "feature/x"];
    // Branch metadata lives on the server, and this test has none: the owner ran the
    // command and it failed for that reason, not on the repository lock.
    let noted = workspace.refused(&workspace.repository, &note);
    assert!(noted.contains("remote connection required"), "{noted}");
    assert!(!noted.contains(LOCKED), "{noted}");
    assert_eq!(workspace.revision(), main);
    assert_eq!(workspace.read("asset.bin"), "asset on main\n");
    workspace.write("asset.bin", "asset on feature\n");
    let feature = workspace.commit("on feature");
    assert_ne!(feature, main);

    workspace.ok(&workspace.repository, &["branch", "switch", "main"]);
    assert_eq!(workspace.branch(), "main");
    assert_eq!(workspace.revision(), main);
    assert_eq!(workspace.read("asset.bin"), "asset on main\n");
    assert_eq!(workspace.read_afresh("asset.bin"), "asset on main\n");
    assert!(!workspace.overlay_has("overlay", "asset.bin"));
    assert!(workspace.scan().contains(CLEAN));

    // Back, naming the revision as the hook does when it has a pin.
    workspace.ok(
        &workspace.repository,
        &["branch", "switch", "feature", &feature],
    );
    assert_eq!(workspace.branch(), "feature");
    assert_eq!(workspace.revision(), feature);
    assert_eq!(workspace.read("asset.bin"), "asset on feature\n");
    assert_eq!(workspace.read_afresh("asset.bin"), "asset on feature\n");
    assert_eq!(workspace.read("other.bin"), "untouched\n");

    // A branch that does not exist moves nothing.
    let missing = workspace.refused(&workspace.repository, &["branch", "switch", "nowhere"]);
    assert!(!missing.contains(LOCKED), "{missing}");
    assert_eq!(workspace.branch(), "feature");
    assert_eq!(workspace.revision(), feature);

    // Moving only the anchors would leave the mount serving the other branch's files.
    let bare = workspace.refused(
        &workspace.repository,
        &["branch", "switch", "main", "--bare"],
    );
    assert!(
        bare.contains("not supported through a mounted workspace"),
        "{bare}"
    );
    assert_eq!(workspace.branch(), "feature");
    workspace.unmount();
    assert_eq!(workspace.revision(), feature);
}

// Local changes and a move: a change the incoming revision also touches refuses the move,
// names the file, and changes nothing; every other local edit, addition and deletion is
// there afterwards exactly as it was, and still reported as a change.
#[test]
fn a_move_keeps_local_changes_or_is_refused_naming_them() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("both.bin", "both at one\n"),
        ("mine.bin", "mine at one\n"),
        ("theirs.bin", "theirs at one\n"),
        ("deleted.bin", "deleted locally\n"),
    ]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let one = workspace.revision();
    workspace.write("both.bin", "both at two\n");
    workspace.write("theirs.bin", "theirs at two\n");
    let two = workspace.commit("two");
    workspace.ok(&workspace.repository, &["sync", &one]);

    workspace.write("both.bin", "both, edited here\n");
    workspace.write("mine.bin", "mine, edited here\n");
    workspace.write("added.bin", "added here\n");
    fs::remove_file(workspace.view.join("deleted.bin")).expect("delete through the mount");
    let local = [
        ("added.bin", "added here\n"),
        ("both.bin", "both, edited here\n"),
        ("mine.bin", "mine, edited here\n"),
        ("theirs.bin", "theirs at one\n"),
    ];
    assert_eq!(workspace.tree(), pairs(&local));

    for command in [&["sync", &two][..], &["branch", "switch", "main", &two]] {
        let refusal = workspace.refused(&workspace.repository, command);
        assert!(
            refusal.contains("both.bin (modified locally and in the incoming revision)"),
            "{command:?}: {refusal}"
        );
        assert!(refusal.contains("Nothing was changed"), "{refusal}");
        assert!(!refusal.contains("mine.bin"), "{refusal}");
        assert_eq!(workspace.revision(), one);
        assert_eq!(workspace.tree(), pairs(&local));
    }

    // Give up the one edit that collides; the others ride along.
    workspace.write("both.bin", "both at one\n");
    workspace.ok(&workspace.repository, &["sync", &two]);
    assert_eq!(workspace.revision(), two);
    assert_eq!(
        workspace.tree(),
        pairs(&[
            ("added.bin", "added here\n"),
            ("both.bin", "both at two\n"),
            ("mine.bin", "mine, edited here\n"),
            ("theirs.bin", "theirs at two\n"),
        ])
    );
    assert_eq!(workspace.read_afresh("mine.bin"), "mine, edited here\n");
    assert!(!workspace.overlay_has("overlay", "both.bin"));
    let scan = workspace.scan();
    for change in ["M mine.bin", "A added.bin", "D deleted.bin"] {
        assert!(scan.contains(change), "{change} missing from:\n{scan}");
    }
    for unchanged in ["both.bin", "theirs.bin"] {
        assert!(!scan.contains(unchanged), "{unchanged} in:\n{scan}");
    }

    // The surviving changes are recorded on top of the revision the workspace moved to.
    let three = workspace.commit("three");
    assert_ne!(three, two);
    workspace.unmount();
    workspace.mount("fresh", &[]);
    assert_eq!(
        workspace.tree(),
        pairs(&[
            ("added.bin", "added here\n"),
            ("both.bin", "both at two\n"),
            ("mine.bin", "mine, edited here\n"),
            ("theirs.bin", "theirs at two\n"),
        ])
    );
    workspace.unmount();
}

// A file that is open while the workspace moves would be read across two revisions. If the
// move changes it, the move is refused and names it; a file the move leaves alone stays
// open and readable throughout. A mapping counts for as long as it exists, with or without
// a descriptor.
#[test]
fn a_move_is_refused_while_a_file_it_changes_is_open() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("changed.bin", "changed at one\n"),
        ("removed.bin", "removed in two\n"),
        ("same.bin", "the same in both\n"),
    ]) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let one = workspace.revision();
    workspace.write("changed.bin", "changed at two\n");
    fs::remove_file(workspace.view.join("removed.bin")).expect("delete through the mount");
    let two = workspace.commit("two");
    workspace.ok(&workspace.repository, &["sync", &one]);

    let refused = |workspace: &Workspace, named: &[&str]| {
        let refusal = workspace.refused(&workspace.repository, &["sync", &two]);
        assert!(
            refusal.contains("Files open through the mount would change"),
            "{refusal}"
        );
        for path in named {
            assert!(refusal.contains(path), "{path} not named in:\n{refusal}");
        }
        assert!(!refusal.contains("same.bin"), "{refusal}");
        assert!(refusal.contains("Nothing was changed"), "{refusal}");
        assert_eq!(workspace.revision(), one);
        assert_eq!(workspace.read("changed.bin"), "changed at one\n");
        assert_eq!(workspace.read("removed.bin"), "removed in two\n");
    };

    // Open for reading; one of them only as far as the first byte.
    let mut same = fs::File::open(workspace.view.join("same.bin")).expect("open");
    let mut first = [0u8; 1];
    same.read_exact(&mut first).expect("read");
    let changed = fs::File::open(workspace.view.join("changed.bin")).expect("open");
    let removed = fs::File::open(workspace.view.join("removed.bin")).expect("open");
    refused(&workspace, &["changed.bin", "removed.bin"]);
    drop(removed);
    refused(&workspace, &["changed.bin"]);
    drop(changed);

    // Mapped, and the descriptor closed.
    let mapped = Mapping::of(
        &workspace.view.join("changed.bin"),
        "changed at one\n".len(),
    );
    assert_eq!(mapped.bytes(), b"changed at one\n");
    refused(&workspace, &["changed.bin"]);
    assert_eq!(mapped.bytes(), b"changed at one\n");
    drop(mapped);

    // Open for writing, nothing written yet.
    let writer = fs::OpenOptions::new()
        .write(true)
        .open(workspace.view.join("changed.bin"))
        .expect("open for writing");
    let refusal = workspace.refused(&workspace.repository, &["sync", &two]);
    assert!(
        refusal.contains("Files open through the mount would change")
            && refusal.contains("changed.bin"),
        "{refusal}"
    );
    drop(writer);
    assert_eq!(workspace.revision(), one);

    // Only files the move leaves alone are open now: one read, one mapped, one being
    // written that no revision has.
    let kept = Mapping::of(&workspace.view.join("same.bin"), "the same in both\n".len());
    let mut note = fs::File::create(workspace.view.join("note.txt")).expect("create");
    note.write_all(b"written before, ").expect("write");
    workspace.ok(&workspace.repository, &["sync", &two]);
    assert_eq!(workspace.read("changed.bin"), "changed at two\n");
    assert!(!workspace.view.join("removed.bin").exists());
    let mut rest = Vec::new();
    #[allow(clippy::verbose_file_reads)] // the rest of a handle opened before the move
    same.read_to_end(&mut rest)
        .expect("read on across the move");
    assert_eq!(rest, b"he same in both\n");
    assert_eq!(kept.bytes(), b"the same in both\n");
    note.write_all(b"and after the move\n").expect("write");
    drop(note);
    assert_eq!(workspace.revision(), two);
    assert_eq!(
        workspace.read("note.txt"),
        "written before, and after the move\n"
    );
    assert!(workspace.scan().contains("A note.txt"));
    drop(kept);
    drop(same);
    workspace.unmount();
}

// The owner is killed while it moves the workspace. Whatever it had done by then, the next
// mount serves one revision — the one the repository says it is at — with the local edit
// intact, or says loudly that it cannot; and a move that was reported done is done.
#[test]
fn a_move_cut_short_leaves_one_revision_or_a_loud_refusal() {
    const FILES: usize = 48;
    let names: Vec<String> = (0..FILES)
        .map(|index| format!("many/{index:02}.bin"))
        .collect();
    let mut seed: Vec<(&str, &str)> = names.iter().map(|name| (name.as_str(), "one\n")).collect();
    seed.push(("mine.bin", "mine at one\n"));
    let Some(mut workspace) = Workspace::seeded(&seed) else {
        return;
    };
    workspace.mount("overlay", &[]);
    let one = workspace.revision();
    for name in &names {
        workspace.write(name, "two\n");
    }
    let two = workspace.commit("two");
    workspace.ok(&workspace.repository, &["sync", &one]);
    workspace.write("mine.bin", "mine, edited here\n");
    workspace.unmount();

    let mut outcomes = Vec::new();
    for delay in [0u64, 15, 30, 45, 60, 80, 100, 130, 160, 200] {
        workspace.mount("overlay", &[]);
        let at = workspace.revision();
        let (target, other) = if at == one {
            (&two, &one)
        } else {
            (&one, &two)
        };
        // Unmodified copies in the overlay, for the move to compare and remove.
        for name in &names {
            drop(
                fs::OpenOptions::new()
                    .write(true)
                    .open(workspace.view.join(name))
                    .expect("open for writing"),
            );
        }
        let mover = workspace
            .command(&workspace.repository)
            .args(["sync", target])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn lore sync");
        std::thread::sleep(Duration::from_millis(delay));
        let mut provider = workspace.provider.take().expect("mounted");
        provider.kill().expect("kill the owner");
        provider.wait().expect("owner exit");
        let moved = mover.wait_with_output().expect("lore sync");
        let _ = Command::new("fusermount3")
            .args(["-u", "-z"])
            .arg(&workspace.view)
            .status();

        // The repository on its own, then a fresh mount of it.
        let landed = workspace.revision();
        assert!(landed == *target || landed == *other, "at {landed}");
        if moved.status.success() {
            assert_eq!(landed, *target, "a move reported done was not");
        }
        workspace.mount("overlay", &[]);
        assert_eq!(workspace.revision(), landed);
        let content = if landed == one { "one\n" } else { "two\n" };
        for name in &names {
            assert_eq!(
                workspace.read(name),
                content,
                "{name} after a {delay} ms cut"
            );
        }
        assert_eq!(workspace.read("mine.bin"), "mine, edited here\n");
        let scan = workspace.scan();
        assert!(scan.contains("M mine.bin"), "{scan}");
        assert!(!scan.contains("many/"), "{scan}");
        workspace.unmount();
        outcomes.push((delay, moved.status.success(), landed == *target));
    }
    eprintln!("cuts (delay ms, reported done, landed on target): {outcomes:?}");
}

// Readers that come and go while the workspace moves back and forth. Each of them reads one
// revision's file from its first byte to its last, never part of one and part of the other,
// and once a move has been reported done no reader that starts afterwards sees the revision
// it left. A move that finds the file open is refused and tried again.
#[test]
fn readers_racing_a_move_see_one_revision_each() {
    let first = "1".repeat(300_000);
    let second = "2".repeat(450_000);
    let Some(mut workspace) = Workspace::seeded(&[("big.bin", &first), ("small.bin", "one\n")])
    else {
        return;
    };
    workspace.mount("overlay", &[]);
    let one = workspace.revision();
    workspace.write("big.bin", &second);
    workspace.write("small.bin", "two\n");
    let two = workspace.commit("two");

    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (stop, reads) = (stop.clone(), reads.clone());
            let path = workspace.view.join("big.bin");
            let (first, second) = (first.clone(), second.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let content = fs::read_to_string(&path).expect("read through the mount");
                    assert!(
                        content == first || content == second,
                        "a read of {} bytes starting with {:?} is neither revision's file",
                        content.len(),
                        &content[..content.len().min(8)]
                    );
                    reads.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(1));
                }
            })
        })
        .collect();

    let mut refusals = 0;
    for round in 0..12 {
        let (target, big, small) = if round % 2 == 0 {
            (&one, &first, "one\n")
        } else {
            (&two, &second, "two\n")
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let output = workspace.run(&workspace.repository, &["sync", target]);
            if output.status.success() {
                break;
            }
            let refusal = text(&output);
            assert!(
                refusal.contains("Files open through the mount would change")
                    && refusal.contains("big.bin"),
                "{refusal}"
            );
            assert!(Instant::now() < deadline, "the move never got through");
            refusals += 1;
        }
        // Reported done: nothing read from here on is the other revision.
        assert_eq!(workspace.read("small.bin"), small);
        assert_eq!(workspace.read_afresh("small.bin"), small);
        assert!(
            workspace.read("big.bin") == *big,
            "round {round}: stale big.bin"
        );
        assert!(
            workspace.read_afresh("big.bin") == *big,
            "round {round}: stale big.bin"
        );
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().expect("reader");
    }
    eprintln!(
        "{} racing reads, {refusals} moves refused for an open file",
        reads.load(Ordering::Relaxed)
    );
    assert!(
        reads.load(Ordering::Relaxed) > 50,
        "the move was barely raced"
    );
    workspace.unmount();
}

// `lore sync --reset` gives up every local change, as it does without a mount: the overlay
// is emptied and the mount shows the target revision as committed. A file whose local
// content would vanish that way is not taken from under a process that has it open.
#[test]
fn a_reset_discards_local_changes_but_not_under_an_open_file() {
    let Some(mut workspace) =
        Workspace::seeded(&[("both.bin", "both at one\n"), ("mine.bin", "mine at one\n")])
    else {
        return;
    };
    workspace.mount("overlay", &[]);
    let one = workspace.revision();
    workspace.write("both.bin", "both at two\n");
    let two = workspace.commit("two");
    workspace.ok(&workspace.repository, &["sync", &one]);
    workspace.write("both.bin", "both, edited here\n");
    workspace.write("mine.bin", "mine, edited here\n");
    workspace.write("added.bin", "added here\n");

    // `mine.bin` is the same in both revisions; what the reset discards is its edit.
    let reader = fs::File::open(workspace.view.join("mine.bin")).expect("open");
    let refusal = workspace.refused(&workspace.repository, &["sync", "--reset", &two]);
    assert!(
        refusal.contains("Files open through the mount would change")
            && refusal.contains("mine.bin"),
        "{refusal}"
    );
    assert_eq!(workspace.revision(), one);
    assert_eq!(workspace.read("both.bin"), "both, edited here\n");
    assert_eq!(workspace.read("mine.bin"), "mine, edited here\n");
    drop(reader);

    workspace.ok(&workspace.repository, &["sync", "--reset", &two]);
    assert_eq!(workspace.revision(), two);
    assert_eq!(
        workspace.tree(),
        pairs(&[("both.bin", "both at two\n"), ("mine.bin", "mine at one\n")])
    );
    assert_eq!(workspace.read_afresh("mine.bin"), "mine at one\n");
    assert!(workspace.scan().contains(CLEAN));
    for path in ["both.bin", "mine.bin", "added.bin"] {
        assert!(!workspace.overlay_has("overlay", path), "{path} stayed");
    }
    workspace.unmount();
}

/// GRID's layout: one tree holds source in git and assets in Lore. Git cannot keep its
/// database inside a FUSE mount, so the git working tree is `<base>/git` and the Lore
/// workspace is mounted at `<base>/git/lz`, with its repository and its overlay beside it
/// (ignored by git). The source files inside the workspace are written through the mount
/// and committed to git; the workspace is at the second of two asset revisions.
struct DualTree {
    workspace: Workspace,
    git: PathBuf,
    one: String,
    two: String,
}

const DUAL_OVERLAY: &str = "git/lz-overlay";
const ALLOWLIST: &str = "/*\n!/assets/\n";

impl DualTree {
    fn new(allowlist: bool) -> Option<Self> {
        let git_available = Command::new("git")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        if !git_available {
            eprintln!("skipping: git is not available");
            return None;
        }
        let mut workspace = Workspace::seeded_in(
            "git/lz.repo",
            "git/lz",
            &[("assets/a.bin", "a at one\n"), ("assets/note.txt", "one\n")],
        )?;
        let git = workspace.base().join("git");
        workspace.mount(DUAL_OVERLAY, &[]);
        let one = workspace.revision();
        workspace.write("assets/a.bin", "a at two\n");
        workspace.write("assets/b.bin", "b, new at two\n");
        let two = workspace.commit("two");

        workspace.write("src/app.py", "print(\"app\")\n");
        workspace.write("README.md", "readme\n");
        if allowlist {
            workspace.write(".loreignore", ALLOWLIST);
        }
        fs::write(
            git.join(".gitignore"),
            "/lz/assets/\n/lz.repo/\n/lz-overlay/\n",
        )
        .expect("write .gitignore");
        let tree = Self {
            workspace,
            git,
            one,
            two,
        };
        tree.git(&["init", "-q", "-b", "main", "."]);
        tree.git(&["add", "-A"]);
        tree.git(&["commit", "-q", "-m", "source"]);
        let tracked = tree.git(&["ls-files"]);
        assert!(tracked.contains("lz/src/app.py"), "{tracked}");
        assert!(!tracked.contains("assets"), "{tracked}");
        Some(tree)
    }

    fn git(&self, args: &[&str]) -> String {
        let output = Command::new("git")
            .current_dir(&self.git)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("HOME", self.workspace.base().join("home"))
            .args([
                "-c",
                "user.name=fixture",
                "-c",
                "user.email=fixture@localhost",
            ])
            .args(args)
            .output()
            .expect("run git");
        assert!(output.status.success(), "git {args:?}: {}", text(&output));
        text(&output)
    }

    /// What is on disk for a workspace path while nothing serves the mount.
    fn overlay(&self, path: &str) -> Option<String> {
        fs::read_to_string(self.workspace.backing(DUAL_OVERLAY).join(path)).ok()
    }

    /// The source git tracks inside the workspace is as git committed it.
    fn assert_source_intact(&self, mounted: bool) {
        for (path, content) in [
            ("src/app.py", "print(\"app\")\n"),
            ("README.md", "readme\n"),
        ] {
            assert_eq!(
                self.overlay(path).as_deref(),
                Some(content),
                "{path} in the overlay"
            );
            if mounted {
                assert_eq!(
                    self.workspace.read(path),
                    content,
                    "{path} through the mount"
                );
            }
        }
        if mounted {
            let status = self.git(&["status", "--porcelain", "--untracked-files=no"]);
            assert!(status.trim().is_empty(), "git sees changes:\n{status}");
        }
    }
}

const GIT_TRACKED: &str = "tracked by the git working tree covering this workspace";

// Lore must not take a path git tracks: a later sync would overwrite or delete git's file.
// A lazy workspace refuses it as a full checkout does, while its mount is served and while
// it is not, even though the file itself is in an overlay git was told to ignore.
#[test]
fn a_lazy_workspace_does_not_stage_what_git_tracks() {
    for allowlist in [false, true] {
        let Some(mut tree) = DualTree::new(allowlist) else {
            return;
        };
        let repository = tree.workspace.repository.clone();
        for mounted in [true, false] {
            if !mounted {
                tree.workspace.unmount();
            }
            let workspace = &tree.workspace;
            for path in ["src/app.py", "README.md"] {
                let output = workspace.run(&repository, &["stage", path]);
                let said = text(&output);
                // A path the allowlist excludes outright (`/*` names `README.md`, not
                // `src/app.py`) is passed over before git is asked, as in a full checkout.
                let ignored = allowlist && path == "README.md";
                if ignored {
                    assert!(said.contains("No changes staged"), "{path}: {said}");
                } else {
                    assert!(
                        !output.status.success() && said.contains(GIT_TRACKED),
                        "allowlist {allowlist}, mounted {mounted}, {path}: {said}"
                    );
                }
            }
        }
        // An asset is staged as ever: through the mount, and from the overlay without it.
        let workspace = &mut tree.workspace;
        workspace.mount(DUAL_OVERLAY, &[]);
        workspace.write("assets/note.txt", "edited\n");
        workspace.ok(&repository, &["stage", "assets/note.txt"]);
        workspace.unmount();
        fs::write(
            workspace.backing(DUAL_OVERLAY).join("assets/a.bin"),
            "a, edited\n",
        )
        .expect("write to the overlay");
        workspace.ok(&repository, &["dirty", "assets/a.bin"]);
        workspace.ok(&repository, &["stage", "assets/a.bin"]);
        let status = workspace.ok(&repository, &["status"]);
        for staged in ["assets/note.txt", "assets/a.bin"] {
            assert!(status.contains(staged), "{staged} missing from:\n{status}");
        }
        // Nothing of git's is among the staged changes, whatever else is listed.
        let staged = status.split("Untracked files:").next().unwrap_or_default();
        for foreign in ["app.py", "README.md"] {
            assert!(!staged.contains(foreign), "{foreign} staged:\n{status}");
        }
    }
}

// The `.loreignore` allowlist scopes what Lore sees of the shared tree. It is a file of the
// workspace like any other, written through the mount and kept in the overlay, and it
// applies to a lazy workspace's scans and to `stage .`, served or not.
#[test]
fn a_lazy_workspace_applies_the_ignore_allowlist() {
    let Some(mut tree) = DualTree::new(true) else {
        return;
    };
    let repository = tree.workspace.repository.clone();
    tree.workspace.write("assets/note.txt", "edited\n");
    tree.workspace
        .write("scratch/local.txt", "neither git nor lore\n");
    for mounted in [true, false] {
        if !mounted {
            tree.workspace.unmount();
        }
        let workspace = &tree.workspace;
        for command in [&["status", "--scan"][..], &["status"]] {
            let status = workspace.ok(&repository, command);
            assert!(status.contains("assets/note.txt"), "{command:?}:\n{status}");
            for ignored in ["README.md", "src", "app.py", ".loreignore", "scratch"] {
                assert!(
                    !status.contains(ignored),
                    "mounted {mounted}, {command:?} lists {ignored}:\n{status}"
                );
            }
        }
    }
    let workspace = &mut tree.workspace;
    workspace.mount(DUAL_OVERLAY, &[]);
    workspace.ok(&repository, &["status", "--scan"]);
    workspace.ok(&repository, &["stage", "."]);
    let status = workspace.ok(&repository, &["status"]);
    assert!(status.contains("assets/note.txt"), "{status}");
    for ignored in ["README.md", "src", "app.py", ".loreignore", "scratch"] {
        assert!(
            !status.contains(ignored),
            "stage . took {ignored}:\n{status}"
        );
    }
    let three = workspace.commit("three");
    assert_ne!(three, tree.two);

    // An allowlist taken away while the mount is served stops applying at once: the files
    // show up, and the ones git tracks still cannot be staged.
    fs::remove_file(workspace.view.join(".loreignore")).expect("delete through the mount");
    workspace.write("README.md", "readme, edited\n");
    let status = workspace.ok(&repository, &["status", "--scan"]);
    assert!(status.contains("README.md"), "{status}");
    let refusal = workspace.refused(&repository, &["stage", "."]);
    assert!(refusal.contains(GIT_TRACKED), "{refusal}");
    workspace.unmount();
}

// `lore sync --reset` discards what Lore owns and nothing else. In a lazy workspace the
// source git tracks, the allowlist and the files it excludes are in the same overlay as
// Lore's local changes; they stay, served or not, and an ordinary sync keeps them too.
#[test]
fn a_reset_of_a_lazy_workspace_keeps_what_lore_does_not_own() {
    let Some(mut tree) = DualTree::new(true) else {
        return;
    };
    let repository = tree.workspace.repository.clone();
    let (one, two) = (tree.one.clone(), tree.two.clone());
    tree.workspace
        .write("scratch/local.txt", "neither git nor lore\n");

    // An ordinary backward and forward sync, through the mount.
    tree.workspace.ok(&repository, &["sync", &one]);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at one\n");
    assert!(!tree.workspace.view.join("assets/b.bin").exists());
    tree.assert_source_intact(true);
    assert_eq!(tree.workspace.read(".loreignore"), ALLOWLIST);
    assert_eq!(
        tree.workspace.read("scratch/local.txt"),
        "neither git nor lore\n"
    );
    tree.workspace.ok(&repository, &["sync", &two]);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at two\n");
    tree.assert_source_intact(true);

    // A reset through the mount, with a local asset edit to discard.
    tree.workspace.write("assets/a.bin", "a, edited here\n");
    tree.workspace.ok(&repository, &["sync", "--reset", &one]);
    assert_eq!(tree.workspace.revision(), one);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at one\n");
    tree.assert_source_intact(true);
    assert_eq!(tree.workspace.read(".loreignore"), ALLOWLIST);
    assert_eq!(
        tree.workspace.read("scratch/local.txt"),
        "neither git nor lore\n"
    );
    assert!(tree.workspace.scan().contains(CLEAN));

    // The same with nothing serving the mount: an ordinary sync, then a reset.
    tree.workspace.write("assets/a.bin", "a, edited here\n");
    tree.workspace.unmount();
    let refusal = tree.workspace.refused(&repository, &["sync", &two]);
    assert!(refusal.contains("assets/a.bin"), "{refusal}");
    tree.assert_source_intact(false);
    tree.workspace.ok(&repository, &["sync", "--reset", &two]);
    assert_eq!(tree.workspace.revision(), two);
    tree.assert_source_intact(false);
    assert_eq!(tree.overlay(".loreignore").as_deref(), Some(ALLOWLIST));
    assert_eq!(
        tree.overlay("scratch/local.txt").as_deref(),
        Some("neither git nor lore\n")
    );
    assert_eq!(
        tree.overlay("assets/a.bin"),
        None,
        "the local edit was discarded"
    );
    tree.workspace.ok(&repository, &["sync", &one]);
    tree.assert_source_intact(false);

    tree.workspace.mount(DUAL_OVERLAY, &[]);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at one\n");
    assert_eq!(tree.workspace.read("assets/note.txt"), "one\n");
    tree.assert_source_intact(true);
    tree.workspace.unmount();
}

// Without an allowlist nothing says which files of the shared tree are Lore's, and a
// destructive sync is refused: through the mount and without it, changing nothing.
#[test]
fn a_reset_of_a_lazy_workspace_shared_with_git_needs_the_allowlist() {
    let Some(mut tree) = DualTree::new(false) else {
        return;
    };
    let repository = tree.workspace.repository.clone();
    let one = tree.one.clone();
    tree.workspace.write("assets/a.bin", "a, edited here\n");
    for mounted in [true, false] {
        if !mounted {
            tree.workspace.unmount();
        }
        for command in [
            &["sync", "--reset", &one][..],
            &["branch", "switch", "main", &one, "--reset"],
        ] {
            let refusal = tree.workspace.refused(&repository, command);
            assert!(
                refusal.contains("requires a .loreignore allowlist"),
                "mounted {mounted}, {command:?}: {refusal}"
            );
        }
        assert_eq!(tree.workspace.revision(), tree.two);
        assert_eq!(
            tree.overlay("assets/a.bin").as_deref(),
            Some("a, edited here\n")
        );
        tree.assert_source_intact(mounted);
    }

    // An ordinary sync needs no allowlist to leave git's files alone.
    fs::write(
        tree.workspace.backing(DUAL_OVERLAY).join("assets/a.bin"),
        "a at two\n",
    )
    .expect("restore in the overlay");
    tree.workspace.ok(&repository, &["sync", &one]);
    assert_eq!(tree.workspace.revision(), one);
    tree.assert_source_intact(false);
    tree.workspace.mount(DUAL_OVERLAY, &[]);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at one\n");
    tree.assert_source_intact(true);
    tree.workspace.unmount();
}
