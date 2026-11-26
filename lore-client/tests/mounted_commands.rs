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
        if !fuse_available() {
            return None;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
        let workspace = Self {
            repository: base.join(name),
            view: base.join("view"),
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

    fn unmount(&mut self) {
        let mut provider = self.provider.take().expect("mounted");
        let status = Command::new("fusermount3")
            .arg("-u")
            .arg(&self.view)
            .status()
            .expect("fusermount3");
        assert!(status.success(), "unmount failed");
        let status = provider.wait().expect("provider exit");
        assert!(
            status.success(),
            "lore mount exited with {status}:\n{}",
            fs::read_to_string(self.base().join("provider.log")).unwrap_or_default()
        );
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
        let sync = workspace.refused(&workspace.repository, &["sync"]);
        assert!(sync.contains(LOCKED), "{sync}");
        workspace.write("edit.bin", &format!("round {round}\n"));
        assert!(workspace.scan().contains("M edit.bin"));
        workspace.ok(&workspace.repository, &["stage", "."]);
        workspace.ok(&workspace.repository, &["commit", "round"]);
        let branches = workspace.ok(&workspace.repository, &["--json", "branch", "list"]);
        assert!(branches.contains("branchListEntry"), "{branches}");
    }
    // Not admitted through the mount, whatever its options: a scan cannot stage a sparse
    // overlay, and these commands change what the mount serves.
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
    for command in [
        &["sync"][..],
        &["branch", "create", "other"],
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
    assert!(!text(&workspace.run(&workspace.repository, &["sync"])).contains(LOCKED));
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
    // ...and nothing is recorded through it.
    for command in [
        &["file", "stage", "edit.bin"][..],
        &["stage", "."],
        &["commit", "from a read-only mount"],
        &["push"],
    ] {
        let refusal = workspace.refused(&workspace.repository, command);
        assert!(
            refusal.contains("mounted read-only"),
            "{command:?}: {refusal}"
        );
    }
    let sync = workspace.refused(&workspace.repository, &["sync"]);
    assert!(sync.contains(LOCKED), "{sync}");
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
