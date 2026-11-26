// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(all(target_family = "windows", feature = "vfs"))]
// The CLI's own output macros are the CLI's; a test says on stderr why it was skipped.
#![allow(clippy::disallowed_macros)]

//! Repository commands against a workspace that a `lore mount` process is serving with
//! `ProjFS`.
//!
//! Every test runs the real CLI twice over: one process mounts the repository and keeps
//! serving it, and separate processes run the commands. The mount is never interrupted to
//! let a command through. Skipped when `ProjFS` is not available (the optional Windows
//! feature is not enabled).
//!
//! What a `ProjFS` mountpoint holds on disk is checked where it matters: `0x1` is a
//! placeholder with no content, `0x3` one with its content, `0x8` a file written here.

use std::ffi::c_void;
use std::fs;
use std::io::Read;
use std::io::Write;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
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
const CLEAN: &str = "No tracked changes";

const PLACEHOLDER: u32 = 0x1;
const HYDRATED: u32 = 0x3;
const FULL: u32 = 0x8;

const SHARE_READ: u32 = 0x1;
const SHARE_WRITE: u32 = 0x2;
const SHARE_DELETE: u32 = 0x4;

#[link(name = "kernel32")]
unsafe extern "system" {
    fn LoadLibraryW(name: *const u16) -> *mut c_void;
    fn GetProcAddress(module: *mut c_void, name: *const u8) -> *mut c_void;
}

type GetOnDiskFileState = unsafe extern "system" fn(*const u16, *mut u32) -> i32;

fn wide(text: &std::ffi::OsStr) -> Vec<u16> {
    text.encode_wide().chain(Some(0)).collect()
}

/// `PrjGetOnDiskFileState`, when `ProjFS` is installed.
fn on_disk_state() -> Option<GetOnDiskFileState> {
    // SAFETY: plain Win32 calls with null-terminated names; the symbol has this signature.
    unsafe {
        let library = LoadLibraryW(wide("ProjectedFSLib.dll".as_ref()).as_ptr());
        if library.is_null() {
            return None;
        }
        let symbol = GetProcAddress(library, c"PrjGetOnDiskFileState".as_ptr().cast());
        (!symbol.is_null()).then(|| std::mem::transmute::<*mut c_void, GetOnDiskFileState>(symbol))
    }
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
    .replace("\r\n", "\n")
}

/// A repository with one seed revision, a mountpoint, and the process serving it.
struct Workspace {
    dir: tempfile::TempDir,
    repository: PathBuf,
    view: PathBuf,
    provider: Option<Child>,
    state: GetOnDiskFileState,
}

impl Workspace {
    /// `None` when `ProjFS` is unavailable and the test must be skipped.
    fn seeded(files: &[(&str, &str)]) -> Option<Self> {
        Self::seeded_at(files, false)
    }

    /// The same, to be mounted in place as a bare clone is: the mountpoint is the
    /// repository directory, and nothing of the seed revision is on disk.
    fn seeded_in_place(files: &[(&str, &str)]) -> Option<Self> {
        Self::seeded_at(files, true)
    }

    fn seeded_at(files: &[(&str, &str)], in_place: bool) -> Option<Self> {
        let Some(state) = on_disk_state() else {
            eprintln!("skipping: ProjFS is not available (ProjectedFSLib.dll)");
            return None;
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let base = dir.path().to_path_buf();
        let repository = base.join("repository");
        let workspace = Self {
            view: if in_place {
                repository.clone()
            } else {
                base.join("view")
            },
            repository,
            provider: None,
            state,
            dir,
        };
        let app_data = base.join("home").join("AppData");
        for directory in [
            &workspace.repository,
            &app_data.join("Local"),
            &app_data.join("Roaming"),
        ] {
            fs::create_dir_all(directory).expect("create directory");
        }
        workspace.ok(&["repository", "create", "mounted-commands"]);
        let mut stage = vec!["file", "stage"];
        for (path, content) in files {
            let target = workspace.repository.join(path);
            fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
            fs::write(target, content).expect("write seed file");
            stage.push(path);
        }
        workspace.ok(&stage);
        workspace.ok(&["commit", "seed"]);
        if in_place {
            // The payloads live only in the store from here on, as after `clone --bare`.
            for entry in fs::read_dir(&workspace.repository).expect("list the repository") {
                let path = entry.expect("directory entry").path();
                if path.file_name().is_some_and(|name| name == ".lore") {
                    continue;
                }
                if path.is_dir() {
                    fs::remove_dir_all(&path).expect("remove a seed directory");
                } else {
                    fs::remove_file(&path).expect("remove a seed file");
                }
            }
        }
        Some(workspace)
    }

    fn base(&self) -> PathBuf {
        self.dir.path().to_path_buf()
    }

    /// The CLI, isolated from the developer's own configuration, with no server to reach.
    fn command(&self) -> Command {
        let base = self.base();
        let mut command = Command::new(LORE);
        command
            .current_dir(&self.repository)
            // The CLI keeps its logs under the user's local application data: the test's own.
            .env("HOME", base.join("home"))
            .env("USERPROFILE", base.join("home"))
            .env(
                "LOCALAPPDATA",
                base.join("home").join("AppData").join("Local"),
            )
            .env("APPDATA", base.join("home").join("AppData").join("Roaming"))
            .env("LORE_GLOBAL_PATH", base.join("global"))
            .env("LORE_AUTH_PATH", base.join("auth"))
            .env("LORE_SERVER_URL", "lore://127.0.0.1:1")
            .env("LORE_LOCK_TIMEOUT_SECS", "1")
            .env("NO_COLOR", "1")
            .env_remove("LORE_USE_SERVICE")
            .arg("--offline")
            .arg("--repository")
            .arg(&self.repository);
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command().args(args).output().expect("run lore")
    }

    /// Run a command that must succeed; returns what it printed.
    fn ok(&self, args: &[&str]) -> String {
        let output = self.run(args);
        let text = text(&output);
        assert!(
            output.status.success(),
            "lore {args:?} failed:\n{text}\n--- provider\n{}",
            self.provider_log()
        );
        text
    }

    /// Run a command that must fail; returns what it printed. A refused command may say
    /// many things, but never that the workspace is clean.
    fn refused(&self, args: &[&str]) -> String {
        let output = self.run(args);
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
        let output = self.ok(&["--json", "status", "--revision-only"]);
        output
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|event| event["tagName"] == "repositoryStatusRevision")
            .and_then(|event| event["data"]["revision"].as_str().map(str::to_owned))
            .unwrap_or_else(|| panic!("no revision in:\n{output}"))
    }

    /// The branch the workspace is on, as `lore status` names it.
    fn branch(&self) -> String {
        let status = self.ok(&["status"]);
        status
            .lines()
            .find_map(|line| line.strip_prefix("On branch "))
            .and_then(|rest| rest.split_whitespace().next())
            .unwrap_or_else(|| panic!("no branch in:\n{status}"))
            .to_owned()
    }

    /// Record everything changed through the mount as one revision; returns it.
    fn commit(&self, message: &str) -> String {
        self.ok(&["stage", "."]);
        self.ok(&["commit", message]);
        self.revision()
    }

    fn scan(&self) -> String {
        self.ok(&["status", "--scan"])
    }

    fn provider_log(&self) -> String {
        fs::read_to_string(self.base().join("provider.log")).unwrap_or_default()
    }

    /// What `ProjFS` holds on disk for a path of the mount. Asking makes a placeholder of
    /// a path that had nothing on disk, as any open does.
    fn state(&self, path: &str) -> u32 {
        let mut state = 0;
        let target = wide(self.view.join(path).as_os_str());
        // SAFETY: a null-terminated path and a valid out pointer.
        let result = unsafe { (self.state)(target.as_ptr(), &mut state) };
        assert_eq!(result, 0, "PrjGetOnDiskFileState({path}) = {result:#x}");
        state
    }

    fn spawn_mount(&self, options: &[&str]) -> Child {
        let log = fs::File::create(self.base().join("provider.log")).expect("provider log");
        self.command()
            .arg("mount")
            .arg(&self.view)
            .args(options)
            .stdin(Stdio::null())
            .stdout(log.try_clone().expect("provider log"))
            .stderr(log)
            .spawn()
            .expect("spawn lore mount")
    }

    fn mount(&mut self) {
        assert!(self.provider.is_none(), "already mounted");
        let mut provider = self.spawn_mount(&[]);
        // Served once the owner answers a command: that is announced last.
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let exited = provider.try_wait().expect("provider status").is_some();
            assert!(
                !exited && Instant::now() < deadline,
                "lore mount did not serve {}:\n{}",
                self.view.display(),
                self.provider_log()
            );
            if self.provider_log().contains("Started ProjectedFS service")
                && self
                    .run(&["--json", "status", "--revision-only"])
                    .status
                    .success()
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        self.provider = Some(provider);
    }

    /// A mount that must fail to start; returns what it said.
    fn mount_refused(&self, options: &[&str]) -> String {
        let output = self
            .spawn_mount(options)
            .wait_with_output()
            .expect("provider exit");
        assert!(!output.status.success(), "lore mount {options:?} served");
        self.provider_log()
    }

    fn unmount(&mut self) {
        let mut provider = self.provider.take().expect("mounted");
        let output = Command::new(LORE)
            .arg("unmount")
            .arg(&self.view)
            .output()
            .expect("run lore unmount");
        assert!(output.status.success(), "unmount failed: {}", text(&output));
        let status = provider.wait().expect("provider exit");
        assert!(
            status.success(),
            "lore mount exited with {status}:\n{}",
            self.provider_log()
        );
    }

    fn write(&self, path: &str, content: &str) {
        let target = self.view.join(path);
        fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
        fs::write(target, content).expect("write through the mount");
    }

    fn read(&self, path: &str) -> String {
        fs::read_to_string(self.view.join(path))
            .unwrap_or_else(|err| panic!("read {path} through the mount: {err}"))
    }

    /// What a process that has nothing to do with this one reads through the mount.
    fn read_afresh(&self, path: &str) -> String {
        // `type` takes a forward slash for the start of an option.
        let target: PathBuf = std::iter::once(self.view.as_os_str())
            .chain(path.split('/').map(std::ffi::OsStr::new))
            .collect();
        let output = Command::new("cmd.exe")
            .args(["/d", "/c", "type"])
            .arg(target)
            .output()
            .expect("run type");
        assert!(output.status.success(), "type {path}: {}", text(&output));
        String::from_utf8(output.stdout).expect("utf-8")
    }

    /// Every file the mount shows, with its content. Neither Lore's dot directory nor
    /// git's is part of the workspace.
    fn tree(&self) -> Vec<(String, String)> {
        fn walk(root: &Path, directory: &Path, files: &mut Vec<(String, String)>) {
            for entry in fs::read_dir(directory).expect("list through the mount") {
                let path = entry.expect("directory entry").path();
                let name = path.file_name().and_then(|name| name.to_str());
                if directory == root && matches!(name, Some(".lore" | ".git")) {
                    continue;
                }
                if path.is_dir() {
                    walk(root, &path, files);
                } else {
                    let relative = path.strip_prefix(root).expect("under the mount");
                    files.push((
                        relative.to_str().expect("utf-8").replace('\\', "/"),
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
            let _ = Command::new(LORE).arg("unmount").arg(&self.view).output();
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline && provider.try_wait().ok().flatten().is_none() {
                std::thread::sleep(Duration::from_millis(50));
            }
            let _ = provider.kill();
            let _ = provider.wait();
        }
    }
}

fn pairs(files: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut files: Vec<(String, String)> = files
        .iter()
        .map(|(path, content)| ((*path).to_owned(), (*content).to_owned()))
        .collect();
    files.sort();
    files
}

/// Open a file as a program that reads it would, sharing it as `share` says.
fn open_shared(path: &Path, share: u32) -> fs::File {
    fs::OpenOptions::new()
        .read(true)
        .share_mode(share)
        .open(path)
        .unwrap_or_else(|err| panic!("open {}: {err}", path.display()))
}

// `lore sync <revision>` through the mount: backward, then forward. After each, every read
// through the mount is of the revision the workspace moved to: of a file whose old content
// was on disk, of one that was only a placeholder, of one that was never touched, from this
// process and from a fresh one.
#[test]
fn a_live_mount_moves_between_revisions_and_serves_each_ones_bytes() {
    let seed = [
        ("read.bin", "read at one\n"),
        ("cold.bin", "cold at one\n"),
        ("never.bin", "never touched at one\n"),
        ("same.bin", "the same in both\n"),
        ("gone/old.bin", "only in one\n"),
    ];
    let Some(mut workspace) = Workspace::seeded(&seed) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("read.bin", "read at two, and longer than it was\n");
    workspace.write("cold.bin", "cold at two\n");
    workspace.write("never.bin", "never touched at two\n");
    workspace.write("new/added.bin", "only in two\n");
    fs::remove_file(workspace.view.join("gone/old.bin")).expect("delete through the mount");
    let two = workspace.commit("two");
    assert_ne!(one, two);
    let at_two = [
        ("cold.bin", "cold at two\n"),
        ("never.bin", "never touched at two\n"),
        ("new/added.bin", "only in two\n"),
        ("read.bin", "read at two, and longer than it was\n"),
        ("same.bin", "the same in both\n"),
    ];
    assert_eq!(workspace.tree(), pairs(&at_two));
    assert_eq!(workspace.state("read.bin"), FULL);

    // Backward. The files written for revision two would hide revision one: they go, and
    // what was deleted for revision two is back.
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.revision(), one);
    assert_eq!(workspace.read("read.bin"), "read at one\n");
    assert_eq!(workspace.read_afresh("read.bin"), "read at one\n");
    assert_eq!(workspace.read("gone/old.bin"), "only in one\n");
    assert!(!workspace.view.join("new/added.bin").exists());
    assert!(!workspace.view.join("new").exists());
    assert!(workspace.scan().contains(CLEAN));

    // Forward, from three kinds of entry: a placeholder with the old content on disk, one
    // with none, and a path that has nothing on disk at all.
    assert_eq!(workspace.state("read.bin"), HYDRATED);
    assert_eq!(workspace.state("cold.bin"), PLACEHOLDER);
    assert_eq!(workspace.state("gone/old.bin"), HYDRATED);
    workspace.ok(&["sync", &two]);
    assert_eq!(workspace.revision(), two);
    assert_eq!(
        workspace.read_afresh("read.bin"),
        "read at two, and longer than it was\n"
    );
    assert_eq!(
        workspace.read("read.bin"),
        "read at two, and longer than it was\n"
    );
    assert_eq!(workspace.state("read.bin"), HYDRATED);
    assert_eq!(workspace.read("cold.bin"), "cold at two\n");
    assert_eq!(workspace.read_afresh("cold.bin"), "cold at two\n");
    assert_eq!(workspace.read("never.bin"), "never touched at two\n");
    assert!(!workspace.view.join("gone/old.bin").exists());
    assert_eq!(workspace.tree(), pairs(&at_two));
    assert!(workspace.scan().contains(CLEAN));

    // And back once more, now that everything was read at revision two.
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.tree(), pairs(&seed));
    assert!(workspace.scan().contains(CLEAN));
    workspace.unmount();

    // What the mount moved to is what the repository is at, and what the next mount serves.
    assert_eq!(workspace.revision(), one);
    workspace.mount();
    assert_eq!(workspace.tree(), pairs(&seed));
    workspace.unmount();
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
    workspace.mount();
    let main = workspace.revision();
    assert_eq!(workspace.branch(), "main");

    workspace.ok(&["branch", "create", "feature"]);
    assert_eq!(workspace.branch(), "feature");
    assert_eq!(workspace.revision(), main);
    assert_eq!(workspace.read("asset.bin"), "asset on main\n");
    workspace.write("asset.bin", "asset on feature\n");
    let feature = workspace.commit("on feature");
    assert_ne!(feature, main);

    workspace.ok(&["branch", "switch", "main"]);
    assert_eq!(workspace.branch(), "main");
    assert_eq!(workspace.revision(), main);
    assert_eq!(workspace.read("asset.bin"), "asset on main\n");
    assert_eq!(workspace.read_afresh("asset.bin"), "asset on main\n");
    assert!(workspace.scan().contains(CLEAN));

    // Back, naming the revision as the hook does when it has a pin.
    workspace.ok(&["branch", "switch", "feature", &feature]);
    assert_eq!(workspace.branch(), "feature");
    assert_eq!(workspace.revision(), feature);
    assert_eq!(workspace.read("asset.bin"), "asset on feature\n");
    assert_eq!(workspace.read_afresh("asset.bin"), "asset on feature\n");
    assert_eq!(workspace.read("other.bin"), "untouched\n");
    assert!(workspace.scan().contains(CLEAN));

    // A branch that does not exist moves nothing.
    workspace.refused(&["branch", "switch", "nowhere"]);
    assert_eq!(workspace.branch(), "feature");
    assert_eq!(workspace.revision(), feature);

    // Moving only the anchors would leave the mount serving the other branch's files.
    let bare = workspace.refused(&["branch", "switch", "main", "--bare"]);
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
        ("lost.bin", "lost at one\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("both.bin", "both at two\n");
    workspace.write("theirs.bin", "theirs at two\n");
    workspace.write("lost.bin", "lost at two\n");
    let two = workspace.commit("two");
    workspace.ok(&["sync", &one]);

    workspace.write("both.bin", "both, edited here\n");
    workspace.write("mine.bin", "mine, edited here\n");
    workspace.write("added.bin", "added here\n");
    fs::remove_file(workspace.view.join("deleted.bin")).expect("delete through the mount");
    fs::remove_file(workspace.view.join("lost.bin")).expect("delete through the mount");
    let local = [
        ("added.bin", "added here\n"),
        ("both.bin", "both, edited here\n"),
        ("mine.bin", "mine, edited here\n"),
        ("theirs.bin", "theirs at one\n"),
    ];
    assert_eq!(workspace.tree(), pairs(&local));

    for command in [&["sync", &two][..], &["branch", "switch", "main", &two]] {
        let refusal = workspace.refused(command);
        assert!(
            refusal.contains("both.bin (modified locally and in the incoming revision)"),
            "{command:?}: {refusal}"
        );
        assert!(
            refusal.contains("lost.bin (deleted locally, changed in the incoming revision)"),
            "{command:?}: {refusal}"
        );
        assert!(refusal.contains("Nothing was changed"), "{refusal}");
        assert!(!refusal.contains("mine.bin"), "{refusal}");
        assert_eq!(workspace.revision(), one);
        assert_eq!(workspace.tree(), pairs(&local));
    }

    // Give up the two changes that collide; the others ride along.
    workspace.write("both.bin", "both at one\n");
    workspace.write("lost.bin", "lost at one\n");
    workspace.ok(&["sync", &two]);
    assert_eq!(workspace.revision(), two);
    let moved = [
        ("added.bin", "added here\n"),
        ("both.bin", "both at two\n"),
        ("lost.bin", "lost at two\n"),
        ("mine.bin", "mine, edited here\n"),
        ("theirs.bin", "theirs at two\n"),
    ];
    assert_eq!(workspace.tree(), pairs(&moved));
    assert_eq!(workspace.read_afresh("mine.bin"), "mine, edited here\n");
    assert_eq!(workspace.state("mine.bin"), FULL);
    assert!(!workspace.view.join("deleted.bin").exists());
    let scan = workspace.scan();
    for change in ["M mine.bin", "A added.bin", "D deleted.bin"] {
        assert!(scan.contains(change), "{change} missing from:\n{scan}");
    }
    for unchanged in ["both.bin", "theirs.bin", "lost.bin"] {
        assert!(!scan.contains(unchanged), "{unchanged} in:\n{scan}");
    }

    // The surviving changes are recorded on top of the revision the workspace moved to.
    let three = workspace.commit("three");
    assert_ne!(three, two);
    workspace.ok(&["sync", &one]);
    workspace.ok(&["sync", &three]);
    assert_eq!(workspace.tree(), pairs(&moved));
    assert!(workspace.scan().contains(CLEAN));
    workspace.unmount();
}

// `lore sync --forward-changes` gives a local change precedence over the incoming revision
// at the path they collide on: the edit stays and is a change against the revision the
// workspace moved to, and so does a deletion that nothing had recorded yet.
#[test]
fn forward_changes_keeps_a_colliding_local_change_over_the_incoming_revision() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("both.bin", "both at one\n"),
        ("lost.bin", "lost at one\n"),
        ("theirs.bin", "theirs at one\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("both.bin", "both at two\n");
    workspace.write("lost.bin", "lost at two\n");
    workspace.write("theirs.bin", "theirs at two\n");
    let two = workspace.commit("two");
    workspace.ok(&["sync", &one]);

    workspace.write("both.bin", "both, edited here\n");
    fs::remove_file(workspace.view.join("lost.bin")).expect("delete through the mount");
    let refusal = workspace.refused(&["sync", &two]);
    assert!(
        refusal.contains("both.bin") && refusal.contains("lost.bin"),
        "{refusal}"
    );
    assert_eq!(workspace.revision(), one);

    workspace.ok(&["sync", "--forward-changes", &two]);
    assert_eq!(workspace.revision(), two);
    let kept = [
        ("both.bin", "both, edited here\n"),
        ("theirs.bin", "theirs at two\n"),
    ];
    assert_eq!(workspace.tree(), pairs(&kept));
    assert_eq!(workspace.read_afresh("both.bin"), "both, edited here\n");
    assert_eq!(workspace.read_afresh("theirs.bin"), "theirs at two\n");
    let scan = workspace.scan();
    for change in ["M both.bin", "D lost.bin"] {
        assert!(scan.contains(change), "{change} missing from:\n{scan}");
    }
    assert!(!scan.contains("theirs.bin"), "{scan}");

    // Recorded, the two changes are a revision on top of the one the workspace moved to.
    let three = workspace.commit("three");
    assert_ne!(three, two);
    workspace.ok(&["sync", &two]);
    assert_eq!(
        workspace.tree(),
        pairs(&[
            ("both.bin", "both at two\n"),
            ("lost.bin", "lost at two\n"),
            ("theirs.bin", "theirs at two\n"),
        ])
    );
    workspace.ok(&["sync", &three]);
    assert_eq!(workspace.tree(), pairs(&kept));
    assert!(workspace.scan().contains(CLEAN));
    workspace.unmount();
}

// A directory created here at a path where the incoming revision adds a directory of its
// own. The directory on disk is a local one, which the projection does not show through:
// after the move it has to show the revision's entries next to the local files, which stay
// and stay tracked. A file added on both sides with different content is a conflict.
#[test]
fn a_directory_created_here_joins_the_one_the_incoming_revision_adds() {
    let Some(mut workspace) = Workspace::seeded(&[("base.bin", "base\n")]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("shared/theirs.bin", "theirs at two\n");
    workspace.write("shared/deep/cold.bin", "cold at two\n");
    let two = workspace.commit("two");
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.tree(), pairs(&[("base.bin", "base\n")]));
    assert!(!workspace.view.join("shared").exists());

    workspace.write("shared/mine.bin", "mine, added here\n");
    workspace.write("shared/theirs.bin", "theirs, added here\n");
    let local = [
        ("base.bin", "base\n"),
        ("shared/mine.bin", "mine, added here\n"),
        ("shared/theirs.bin", "theirs, added here\n"),
    ];
    let refusal = workspace.refused(&["sync", &two]);
    assert!(refusal.contains("shared/theirs.bin"), "{refusal}");
    assert!(refusal.contains("Nothing was changed"), "{refusal}");
    assert!(!refusal.contains("mine.bin"), "{refusal}");
    assert_eq!(workspace.revision(), one);
    assert_eq!(workspace.tree(), pairs(&local));

    // Without the colliding file the two directories are one.
    fs::remove_file(workspace.view.join("shared/theirs.bin")).expect("delete a local file");
    workspace.ok(&["sync", &two]);
    assert_eq!(workspace.revision(), two);
    assert_eq!(workspace.state("shared/deep/cold.bin"), PLACEHOLDER);
    let joined = [
        ("base.bin", "base\n"),
        ("shared/deep/cold.bin", "cold at two\n"),
        ("shared/mine.bin", "mine, added here\n"),
        ("shared/theirs.bin", "theirs at two\n"),
    ];
    assert_eq!(workspace.tree(), pairs(&joined));
    assert_eq!(
        workspace.read_afresh("shared/theirs.bin"),
        "theirs at two\n"
    );
    assert_eq!(workspace.state("shared/theirs.bin"), HYDRATED);
    assert_eq!(workspace.state("shared/mine.bin"), FULL);
    let scan = workspace.scan();
    assert!(scan.contains("A shared/mine.bin"), "{scan}");
    for other in ["theirs.bin", "cold.bin", "base.bin", "D "] {
        assert!(!scan.contains(other), "{other} in:\n{scan}");
    }

    // The local file is recorded on top of the revision the workspace moved to.
    let three = workspace.commit("three");
    assert_ne!(three, two);
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.tree(), pairs(&[("base.bin", "base\n")]));
    workspace.ok(&["sync", &three]);
    assert_eq!(workspace.tree(), pairs(&joined));
    assert!(workspace.scan().contains(CLEAN));
    workspace.unmount();
}

// A placeholder that was renamed is a local file whose content ProjFS still fetches under
// the name it was created with. A move to a revision that no longer has that name brings
// the content to disk first: the file reads the same bytes afterwards, whether or not it
// had been read before it was renamed, and is recorded as an addition.
#[test]
fn a_renamed_placeholder_keeps_its_content_across_a_move() {
    let seed = [
        ("read.bin", "read at one\n"),
        ("cold.bin", "cold at one\n"),
        ("other.bin", "other at one\n"),
    ];
    let Some(mut workspace) = Workspace::seeded(&seed) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    fs::remove_file(workspace.view.join("read.bin")).expect("delete through the mount");
    fs::remove_file(workspace.view.join("cold.bin")).expect("delete through the mount");
    workspace.write("other.bin", "other at two\n");
    let two = workspace.commit("two");
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.tree().len(), seed.len());
    workspace.unmount();

    // A mount that has handed out nothing yet: one file is read before it is renamed, the
    // other is renamed as a placeholder with no content on disk.
    workspace.mount();
    assert_eq!(workspace.read("read.bin"), "read at one\n");
    fs::create_dir(workspace.view.join("moved")).expect("create a directory");
    for (from, to) in [("read.bin", "renamed.bin"), ("cold.bin", "moved/cold.bin")] {
        fs::rename(workspace.view.join(from), workspace.view.join(to))
            .unwrap_or_else(|err| panic!("rename {from} to {to} through the mount: {err}"));
    }

    workspace.ok(&["sync", &two]);
    assert_eq!(workspace.revision(), two);
    let moved = [
        ("moved/cold.bin", "cold at one\n"),
        ("other.bin", "other at two\n"),
        ("renamed.bin", "read at one\n"),
    ];
    assert_eq!(workspace.state("renamed.bin"), FULL);
    assert_eq!(workspace.state("moved/cold.bin"), FULL);
    assert_eq!(workspace.tree(), pairs(&moved));
    assert_eq!(workspace.read_afresh("renamed.bin"), "read at one\n");
    assert_eq!(workspace.read_afresh("moved/cold.bin"), "cold at one\n");
    let scan = workspace.scan();
    for change in ["A renamed.bin", "A moved/cold.bin"] {
        assert!(scan.contains(change), "{change} missing from:\n{scan}");
    }
    for other in ["read.bin", "other.bin", "D "] {
        assert!(!scan.contains(other), "{other} in:\n{scan}");
    }

    // Recorded, the two files are part of the revision like any other.
    let three = workspace.commit("three");
    assert_ne!(three, two);
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.tree(), pairs(&seed));
    workspace.ok(&["sync", &three]);
    assert_eq!(workspace.tree(), pairs(&moved));
    assert!(workspace.scan().contains(CLEAN));
    workspace.unmount();
}

// A file that is open while the workspace moves would be read across two revisions:
// ProjFS replaces a file beneath a handle that allows it, and the handle goes on reading
// the old content. If the move changes the file, the move is refused and names it; a file
// the move leaves alone stays open and readable throughout.
#[test]
fn a_move_is_refused_while_a_file_it_changes_is_open() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("changed.bin", "changed at one\n"),
        ("removed.bin", "removed in two\n"),
        ("kept.bin", "the same in both\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("changed.bin", "changed at two\n");
    fs::remove_file(workspace.view.join("removed.bin")).expect("delete through the mount");
    let two = workspace.commit("two");
    workspace.ok(&["sync", &one]);

    // An unrelated file open for reading does not stand in the way, however it is shared.
    let mut kept = open_shared(&workspace.view.join("kept.bin"), SHARE_READ);
    workspace.ok(&["sync", &two]);
    workspace.ok(&["sync", &one]);
    let mut content = String::new();
    kept.read_to_string(&mut content)
        .expect("read the open file");
    assert_eq!(content, "the same in both\n");

    for (path, share, content) in [
        // As most programs open a file: nobody may delete it meanwhile.
        ("changed.bin", SHARE_READ, "changed at one\n"),
        // As Rust, Git and the MSYS tools do: ProjFS would replace it under the reader.
        (
            "changed.bin",
            SHARE_READ | SHARE_WRITE | SHARE_DELETE,
            "changed at one\n",
        ),
        (
            "removed.bin",
            SHARE_READ | SHARE_WRITE | SHARE_DELETE,
            "removed in two\n",
        ),
    ] {
        let mut open = open_shared(&workspace.view.join(path), share);
        let mut first = [0u8; 4];
        open.read_exact(&mut first).expect("read the open file");
        for command in [&["sync", &two][..], &["branch", "switch", "main", &two]] {
            let refusal = workspace.refused(command);
            assert!(
                refusal.contains("Files open through the mount would change")
                    && refusal.contains(path),
                "{path} shared {share:#x}, {command:?}: {refusal}"
            );
            assert!(refusal.contains("Nothing was changed"), "{refusal}");
            assert!(!refusal.contains("kept.bin"), "{refusal}");
            assert_eq!(workspace.revision(), one);
        }
        // The reader goes on reading the revision it opened, and so does everyone else.
        let mut rest = String::new();
        open.read_to_string(&mut rest).expect("read the open file");
        assert_eq!(
            format!("{}{rest}", String::from_utf8_lossy(&first)),
            content
        );
        assert_eq!(workspace.read("changed.bin"), "changed at one\n");
        assert_eq!(workspace.read("removed.bin"), "removed in two\n");
    }

    // Closed: the move goes through, and every read is of the revision moved to.
    workspace.ok(&["sync", &two]);
    assert_eq!(workspace.revision(), two);
    assert_eq!(workspace.read("changed.bin"), "changed at two\n");
    assert!(!workspace.view.join("removed.bin").exists());
    assert!(workspace.scan().contains(CLEAN));

    // A directory someone is in is not removed from under them either.
    workspace.write("sub/inner.bin", "inner\n");
    let three = workspace.commit("three");
    let inside = fs::OpenOptions::new()
        .read(true)
        .share_mode(SHARE_READ | SHARE_WRITE)
        .custom_flags(0x0200_0000)
        .open(workspace.view.join("sub"))
        .expect("open the directory");
    let refusal = workspace.refused(&["sync", &one]);
    assert!(
        refusal.contains("Files open through the mount would change") && refusal.contains("sub"),
        "{refusal}"
    );
    assert_eq!(workspace.revision(), three);
    assert_eq!(workspace.read("sub/inner.bin"), "inner\n");
    drop(inside);
    workspace.ok(&["sync", &one]);
    assert!(!workspace.view.join("sub").exists());
    assert_eq!(workspace.read("changed.bin"), "changed at one\n");
    drop(kept);
    assert!(workspace.scan().contains(CLEAN));
    workspace.unmount();
}

// A file that cannot be replaced fails the move, loudly, with the workspace still at the
// revision it was at: nothing reports success over a stale file. A view of a file that is
// mapped with no handle left is such a case: nothing tells the provider of it, and the
// system will not delete the file beneath it.
#[test]
fn a_file_that_cannot_be_replaced_fails_the_move_where_it_stood() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("mapped.bin", "mapped at one\n"),
        ("other.bin", "other at one\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("mapped.bin", "mapped at two\n");
    workspace.write("other.bin", "other at two\n");
    let two = workspace.commit("two");
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.read("other.bin"), "other at one\n");

    let mapping = {
        let file = fs::File::open(workspace.view.join("mapped.bin")).expect("open");
        // SAFETY: the file is not written while it is mapped.
        unsafe { memmap2::Mmap::map(&file).expect("map") }
    };
    assert_eq!(&mapping[..], b"mapped at one\n");

    for command in [&["sync", &two][..], &["branch", "switch", "main", &two]] {
        let failure = workspace.refused(command);
        assert!(failure.contains("mapped.bin"), "{command:?}: {failure}");
        assert!(
            failure.contains("could not be replaced")
                || failure.contains("Files open through the mount would change"),
            "{command:?}: {failure}"
        );
        // Nothing moved, and nothing reads as the revision the move was heading for.
        assert_eq!(workspace.revision(), one);
        assert_eq!(&mapping[..], b"mapped at one\n");
        assert_eq!(workspace.read("mapped.bin"), "mapped at one\n");
        assert_eq!(workspace.read("other.bin"), "other at one\n");
        assert_eq!(workspace.read_afresh("other.bin"), "other at one\n");
        // The mount still serves, and still answers commands.
        assert!(workspace.scan().contains(CLEAN));
    }

    drop(mapping);
    workspace.ok(&["sync", &two]);
    assert_eq!(workspace.revision(), two);
    assert_eq!(workspace.read("mapped.bin"), "mapped at two\n");
    assert_eq!(workspace.read("other.bin"), "other at two\n");
    assert!(workspace.scan().contains(CLEAN));
    workspace.unmount();
}

// What is on disk of a revision the workspace has left is found when the mount starts: the
// anchors can move while nothing serves the mount, and a move can be cut short. The mount
// replaces it before it serves anything, or refuses to start while a program holds it.
#[test]
fn a_mount_replaces_what_another_revision_left_on_disk_or_refuses_to_start() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("stale.bin", "stale at one\n"),
        ("same.bin", "the same in both\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("stale.bin", "stale at two\n");
    workspace.write("local.bin", "written here, never committed\n");
    workspace.ok(&["stage", "stale.bin"]);
    workspace.ok(&["commit", "two"]);
    let two = workspace.revision();
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.read("stale.bin"), "stale at one\n");
    assert_eq!(workspace.read("same.bin"), "the same in both\n");
    assert_eq!(workspace.state("stale.bin"), HYDRATED);
    workspace.unmount();

    // The record of what the placeholders were made for no longer names the revision the
    // workspace is at: as after a move that was cut short once the anchors had moved.
    let record = workspace.view.join(".lore/projfs-revision");
    assert_eq!(fs::read_to_string(&record).expect("record").trim(), one);
    workspace.ok(&["branch", "switch", "main", &two, "--bare"]);
    assert_eq!(workspace.revision(), two);

    // A program that still holds the old file, and lets nobody delete it.
    let held = open_shared(&workspace.view.join("stale.bin"), SHARE_READ);
    let refusal = workspace.mount_refused(&[]);
    assert!(
        refusal.contains("files of another revision") && refusal.contains("stale.bin"),
        "{refusal}"
    );
    drop(held);

    workspace.mount();
    assert_eq!(workspace.revision(), two);
    assert_eq!(workspace.read("stale.bin"), "stale at two\n");
    assert_eq!(workspace.read_afresh("stale.bin"), "stale at two\n");
    assert_eq!(workspace.read("same.bin"), "the same in both\n");
    // What was written here is no placeholder: it is still there, and still a change.
    assert_eq!(
        workspace.read("local.bin"),
        "written here, never committed\n"
    );
    assert_eq!(fs::read_to_string(&record).expect("record").trim(), two);
    let scan = workspace.scan();
    assert!(scan.contains("A local.bin"), "{scan}");
    assert!(!scan.contains("stale.bin"), "{scan}");
    workspace.unmount();
}

// Readers that open, read and close a file while the workspace moves back and forth get
// the whole content of one revision each time, never a mix and never the revision the
// workspace has left. A reader that finds the file being replaced is turned away, as by any
// program that has a file to itself for a moment.
#[test]
fn readers_racing_a_move_see_one_revision_each() {
    let one_content = "one ".repeat(4096);
    let two_content = "TWO ".repeat(8192);
    let Some(mut workspace) = Workspace::seeded(&[("raced.bin", &one_content)]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("raced.bin", &two_content);
    let two = workspace.commit("two");

    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    // The revision the workspace is known to be at, when it is not moving: 1 or 2, else 0.
    let settled = Arc::new(AtomicUsize::new(2));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (stop, reads, settled) = (stop.clone(), reads.clone(), settled.clone());
            let path = workspace.view.join("raced.bin");
            let (one_content, two_content) = (one_content.clone(), two_content.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let before = settled.load(Ordering::SeqCst);
                    let Ok(mut file) = fs::File::open(&path) else {
                        continue;
                    };
                    let mut content = String::new();
                    if file.read_to_string(&mut content).is_err() {
                        continue;
                    }
                    drop(file);
                    let after = settled.load(Ordering::SeqCst);
                    let read = if content == one_content {
                        1
                    } else if content == two_content {
                        2
                    } else {
                        panic!("a read mixed two revisions: {} bytes", content.len());
                    };
                    // Opened and closed with the workspace at rest at one revision.
                    if before != 0 && before == after {
                        assert_eq!(read, before, "a read of the revision left behind");
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();

    let mut moved = 0;
    for round in 0..12 {
        let (target, number) = if round % 2 == 0 { (&one, 1) } else { (&two, 2) };
        settled.store(0, Ordering::SeqCst);
        let output = workspace.run(&["sync", target]);
        if output.status.success() {
            moved += 1;
            settled.store(number, Ordering::SeqCst);
            assert_eq!(
                workspace.read_afresh("raced.bin").len(),
                if number == 1 {
                    one_content.len()
                } else {
                    two_content.len()
                }
            );
        } else {
            // A reader held the file at that moment: refused, and nothing moved.
            let refusal = text(&output);
            assert!(refusal.contains("raced.bin"), "{refusal}");
            settled.store(3 - number, Ordering::SeqCst);
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().expect("a reader saw a wrong revision");
    }
    assert!(moved > 0, "no move went through");
    assert!(reads.load(Ordering::Relaxed) > 0, "no read went through");
    workspace.unmount();
}

// `lore sync --reset` discards every local change: edits, additions and deletions. The
// mount then shows exactly the target revision. It is refused, changing nothing, while a
// file it would discard is open.
#[test]
fn a_reset_discards_local_changes_but_not_under_an_open_file() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("edited.bin", "edited at one\n"),
        ("deleted.bin", "deleted locally\n"),
        ("moved.bin", "moved at one\n"),
        ("dir/inside.bin", "inside at one\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("moved.bin", "moved at two\n");
    let two = workspace.commit("two");

    workspace.write("edited.bin", "edited here\n");
    workspace.write("added.bin", "added here\n");
    workspace.write("made/deep/new.bin", "new here\n");
    fs::remove_file(workspace.view.join("deleted.bin")).expect("delete through the mount");
    fs::remove_dir_all(workspace.view.join("dir")).expect("delete a directory");
    fs::rename(
        workspace.view.join("moved.bin"),
        workspace.view.join("renamed.bin"),
    )
    .expect("rename through the mount");

    let open = open_shared(
        &workspace.view.join("added.bin"),
        SHARE_READ | SHARE_WRITE | SHARE_DELETE,
    );
    let refusal = workspace.refused(&["sync", "--reset", &one]);
    assert!(
        refusal.contains("Files open through the mount would change")
            && refusal.contains("added.bin"),
        "{refusal}"
    );
    assert_eq!(workspace.revision(), two);
    assert_eq!(workspace.read("edited.bin"), "edited here\n");
    drop(open);

    workspace.ok(&["sync", "--reset", &one]);
    assert_eq!(workspace.revision(), one);
    assert_eq!(
        workspace.tree(),
        pairs(&[
            ("deleted.bin", "deleted locally\n"),
            ("dir/inside.bin", "inside at one\n"),
            ("edited.bin", "edited at one\n"),
            ("moved.bin", "moved at one\n"),
        ])
    );
    assert!(workspace.scan().contains(CLEAN));

    // A reset where the workspace stands, too.
    workspace.write("edited.bin", "edited again\n");
    fs::remove_file(workspace.view.join("deleted.bin")).expect("delete through the mount");
    workspace.ok(&["sync", "--reset"]);
    assert_eq!(workspace.read("edited.bin"), "edited at one\n");
    assert_eq!(workspace.read("deleted.bin"), "deleted locally\n");
    assert!(workspace.scan().contains(CLEAN));
    workspace.unmount();
}

// A file that is still open for writing can change after it is hashed. Reporting and
// recording commands are refused while one is, and name it; once it is closed, what is
// committed is what the file holds.
#[test]
fn commands_are_refused_while_a_file_is_open_for_writing() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("written.bin", "written at one\n"),
        ("other.bin", "other\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();

    let mut writer = fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(workspace.view.join("written.bin"))
        .expect("open for writing");
    writer.write_all(b"first half, ").expect("write");
    writer.flush().expect("flush");
    for command in [
        &["status", "--scan"][..],
        &["--json", "status", "--revision-only"],
        &["stage", "."],
        &["stage", "written.bin"],
        &["commit", "torn"],
    ] {
        let refusal = workspace.refused(command);
        assert!(
            refusal.contains("open for writing") && refusal.contains("written.bin"),
            "{command:?}: {refusal}"
        );
    }
    // A command that neither reports nor records the working tree is answered throughout.
    workspace.ok(&["branch", "list"]);

    // The writer was not disturbed. Once it is done the whole edit is seen, and a file that
    // is merely open for reading does not get in a command's way.
    writer.write_all(b"second half\n").expect("write");
    drop(writer);
    assert_eq!(workspace.revision(), one);
    let reader = open_shared(
        &workspace.view.join("other.bin"),
        SHARE_READ | SHARE_WRITE | SHARE_DELETE,
    );
    let scan = workspace.scan();
    assert!(scan.contains("M written.bin"), "{scan}");
    let two = workspace.commit("two");
    assert_ne!(two, one);
    drop(reader);
    assert!(workspace.scan().contains(CLEAN));

    // What was committed is what the file held once it was closed: away and back, the
    // content comes from the store.
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.read("written.bin"), "written at one\n");
    workspace.ok(&["sync", &two]);
    assert_eq!(workspace.state("written.bin"), PLACEHOLDER);
    assert_eq!(workspace.read("written.bin"), "first half, second half\n");
    workspace.unmount();
}

// A program that keeps rewriting a file while commits are made: every commit that goes
// through holds the file as it was at one moment between two writes, never part of one.
#[test]
fn a_commit_never_records_part_of_a_write() {
    let Some(mut workspace) = Workspace::seeded(&[("busy.bin", "0\n")]) else {
        return;
    };
    workspace.mount();
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let stop = stop.clone();
        let path = workspace.view.join("busy.bin");
        std::thread::spawn(move || {
            let mut generation = 0usize;
            while !stop.load(Ordering::Relaxed) {
                generation += 1;
                // Truncated, then written in pieces: a reader in between sees a torn file.
                let Ok(mut file) = fs::OpenOptions::new()
                    .write(true)
                    .truncate(true)
                    .open(&path)
                else {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                };
                let line = format!("{generation} ").repeat(2000);
                for piece in line.as_bytes().chunks(997) {
                    file.write_all(piece).expect("write");
                }
                file.write_all(b"\n").expect("write");
                drop(file);
                std::thread::sleep(Duration::from_millis(15));
            }
        })
    };

    let mut committed = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(40);
    while committed.len() < 3 && Instant::now() < deadline {
        if workspace.run(&["stage", "busy.bin"]).status.success()
            && workspace.run(&["commit", "busy"]).status.success()
        {
            committed.push(workspace.revision());
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer");
    assert!(!committed.is_empty(), "no commit went through");

    // Record the last write, then look at what each revision holds.
    let last = workspace.commit("last");
    for revision in committed.iter().chain(Some(&last)) {
        workspace.ok(&["sync", revision]);
        let content = workspace.read("busy.bin");
        let mut words = content.split_whitespace();
        let generation = words.next().expect("a generation").to_owned();
        assert!(
            content.ends_with(" \n")
                && content.split_whitespace().count() == 2000
                && words.all(|word| word == generation),
            "revision {revision} holds part of a write: {} bytes",
            content.len()
        );
    }
    workspace.unmount();
}

// ProjFS has no read-only mount: it tells its provider of a new file only once the file
// exists and cannot take that back, and it reports nothing at all of a write to a file
// that already holds local content. `lore mount --read-only` therefore stays refused, with
// the reason, instead of serving a mount that lets some writes through.
#[test]
fn a_read_only_mount_is_refused_with_the_reason() {
    let Some(workspace) = Workspace::seeded(&[("asset.bin", "asset\n")]) else {
        return;
    };
    let refusal = workspace.mount_refused(&["--read-only"]);
    assert!(
        refusal.contains("--read-only is not supported on Windows")
            && refusal.contains("ProjFS")
            && refusal.contains("creation of a file"),
        "{refusal}"
    );
    // Nothing was mounted, and the repository is not held.
    assert!(!workspace.view.join("asset.bin").exists());
    workspace.ok(&["status"]);
}

/// GRID's layout on Windows: one tree holds source in git and assets in Lore, and git's
/// `.git` sits at the root of the workspace, next to the files Lore projects. The source
/// files are written through the mount and committed to git; the workspace is at the
/// second of two asset revisions.
struct DualTree {
    workspace: Workspace,
    one: String,
    two: String,
}

const ALLOWLIST: &str = "/*\n!/assets/\n";
const GIT_TRACKED: &str = "tracked by the git working tree covering this workspace";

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
        let mut workspace =
            Workspace::seeded(&[("assets/a.bin", "a at one\n"), ("assets/note.txt", "one\n")])?;
        workspace.mount();
        let one = workspace.revision();
        workspace.write("assets/a.bin", "a at two\n");
        workspace.write("assets/b.bin", "b, new at two\n");
        let two = workspace.commit("two");

        workspace.write("src/app.py", "print(\"app\")\n");
        workspace.write("README.md", "readme\n");
        if allowlist {
            workspace.write(".loreignore", ALLOWLIST);
        }
        workspace.write(".gitignore", "/assets/\n/.lore/\n/scratch/\n");
        let tree = Self {
            workspace,
            one,
            two,
        };
        tree.git(&["init", "-q", "-b", "main", "."]);
        tree.git(&["add", "-A"]);
        tree.git(&["commit", "-q", "-m", "source"]);
        let tracked = tree.git(&["ls-files"]);
        assert!(tracked.contains("src/app.py"), "{tracked}");
        assert!(!tracked.contains("assets"), "{tracked}");
        Some(tree)
    }

    fn git(&self, args: &[&str]) -> String {
        let output = Command::new("git")
            .current_dir(&self.workspace.view)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("HOME", self.workspace.base().join("home"))
            .args([
                "-c",
                "user.name=fixture",
                "-c",
                "user.email=fixture@localhost",
                "-c",
                "core.autocrlf=false",
            ])
            .args(args)
            .output()
            .expect("run git");
        assert!(output.status.success(), "git {args:?}: {}", text(&output));
        text(&output)
    }

    /// The source git tracks inside the workspace is as git committed it.
    fn assert_source_intact(&self) {
        for (path, content) in [
            ("src/app.py", "print(\"app\")\n"),
            ("README.md", "readme\n"),
        ] {
            assert_eq!(self.workspace.read(path), content, "{path}");
            assert_eq!(self.workspace.state(path), FULL, "{path}");
        }
        let status = self.git(&["status", "--porcelain", "--untracked-files=no"]);
        assert!(status.trim().is_empty(), "git sees changes:\n{status}");
    }
}

// Lore must not take a path git tracks: a later sync would overwrite or delete git's file.
// A workspace served by ProjFS refuses it as a full checkout does, while its mount is
// served and while it is not.
#[test]
fn a_projected_workspace_does_not_stage_what_git_tracks() {
    for allowlist in [false, true] {
        let Some(mut tree) = DualTree::new(allowlist) else {
            return;
        };
        for mounted in [true, false] {
            if !mounted {
                tree.workspace.unmount();
            }
            let workspace = &tree.workspace;
            for path in ["src/app.py", "README.md"] {
                let output = workspace.run(&["stage", path]);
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
        // An asset is staged as ever, and nothing of git's with it.
        let workspace = &mut tree.workspace;
        workspace.mount();
        workspace.write("assets/note.txt", "edited\n");
        workspace.ok(&["stage", "assets/note.txt"]);
        let status = workspace.ok(&["status"]);
        assert!(status.contains("assets/note.txt"), "{status}");
        let staged = status.split("Untracked files:").next().unwrap_or_default();
        for foreign in ["app.py", "README.md"] {
            assert!(!staged.contains(foreign), "{foreign} staged:\n{status}");
        }
        workspace.unmount();
    }
}

// The `.loreignore` allowlist scopes what Lore sees of the shared tree. It applies to the
// scans and to `stage .` of a workspace served by ProjFS, also while nothing serves it, and
// stops applying once it is taken away.
#[test]
fn a_projected_workspace_applies_the_ignore_allowlist() {
    let Some(mut tree) = DualTree::new(true) else {
        return;
    };
    tree.workspace.write("assets/note.txt", "edited\n");
    tree.workspace
        .write("scratch/local.txt", "neither git nor lore\n");
    for mounted in [true, false] {
        if !mounted {
            tree.workspace.unmount();
        }
        for command in [&["status", "--scan"][..], &["status"]] {
            let status = tree.workspace.ok(command);
            assert!(
                status.contains("assets/note.txt"),
                "mounted {mounted}, {command:?}:\n{status}"
            );
            for ignored in [
                "README.md",
                "src",
                "app.py",
                ".loreignore",
                "scratch",
                ".git",
            ] {
                assert!(
                    !status.contains(ignored),
                    "mounted {mounted}, {command:?} lists {ignored}:\n{status}"
                );
            }
            // What is not on disk while nothing serves the mount is not a deletion.
            assert!(!status.contains("D "), "mounted {mounted}:\n{status}");
        }
    }
    let workspace = &mut tree.workspace;
    workspace.mount();
    workspace.ok(&["stage", "."]);
    let status = workspace.ok(&["status"]);
    assert!(status.contains("assets/note.txt"), "{status}");
    for ignored in [
        "README.md",
        "src",
        "app.py",
        ".loreignore",
        "scratch",
        ".git",
    ] {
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
    let status = workspace.ok(&["status", "--scan"]);
    assert!(status.contains("README.md"), "{status}");
    let refusal = workspace.refused(&["stage", "."]);
    assert!(refusal.contains(GIT_TRACKED), "{refusal}");
    workspace.unmount();
}

// `lore sync --reset` discards what Lore owns and nothing else. In the shared tree the
// source git tracks, git's own directory, the allowlist and the files it excludes sit next
// to Lore's local changes; they stay, and an ordinary sync keeps them too.
#[test]
fn a_reset_of_a_projected_workspace_keeps_what_lore_does_not_own() {
    let Some(mut tree) = DualTree::new(true) else {
        return;
    };
    let (one, two) = (tree.one.clone(), tree.two.clone());
    tree.workspace
        .write("scratch/local.txt", "neither git nor lore\n");
    let head = tree.git(&["rev-parse", "HEAD"]);
    let intact = |tree: &DualTree| {
        tree.assert_source_intact();
        assert_eq!(tree.workspace.read(".loreignore"), ALLOWLIST);
        assert_eq!(
            tree.workspace.read("scratch/local.txt"),
            "neither git nor lore\n"
        );
        assert_eq!(tree.git(&["rev-parse", "HEAD"]), head);
        tree.git(&["fsck", "--no-progress"]);
    };

    // An ordinary backward and forward sync, through the mount.
    tree.workspace.ok(&["sync", &one]);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at one\n");
    assert!(!tree.workspace.view.join("assets/b.bin").exists());
    intact(&tree);
    tree.workspace.ok(&["sync", &two]);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at two\n");
    intact(&tree);

    // A reset through the mount, with a local asset edit to discard.
    tree.workspace.write("assets/a.bin", "a, edited here\n");
    tree.workspace.ok(&["sync", "--reset", &one]);
    assert_eq!(tree.workspace.revision(), one);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at one\n");
    intact(&tree);
    assert!(tree.workspace.scan().contains(CLEAN));

    // With nothing serving the mount a sync is refused outright: the tree on disk is
    // partial. Nothing of git's is touched by the refusal either.
    tree.workspace.write("assets/a.bin", "a, edited here\n");
    tree.workspace.unmount();
    for command in [
        &["sync", &two][..],
        &["sync", "--reset", &two],
        &["--force", "sync", &two],
    ] {
        let refusal = tree.workspace.refused(command);
        assert!(refusal.contains("not currently mounted"), "{refusal}");
    }
    assert_eq!(tree.workspace.revision(), one);
    tree.workspace.mount();
    assert_eq!(tree.workspace.read("assets/a.bin"), "a, edited here\n");
    intact(&tree);
    tree.workspace.unmount();
}

// Without an allowlist nothing says which files of the shared tree are Lore's, and a
// destructive sync is refused, changing nothing: with `--reset`, and with `--force`, which
// the mount takes with a sync and with no other command.
#[test]
fn a_reset_of_a_projected_workspace_shared_with_git_needs_the_allowlist() {
    let Some(mut tree) = DualTree::new(false) else {
        return;
    };
    let one = tree.one.clone();
    tree.workspace.write("assets/a.bin", "a, edited here\n");
    for mounted in [true, false] {
        if !mounted {
            tree.workspace.unmount();
        }
        for command in [
            &["sync", "--reset", &one][..],
            &["branch", "switch", "main", &one, "--reset"],
            &["--force", "sync", &one],
            &["--force", "branch", "switch", "main", &one],
        ] {
            let refusal = tree.workspace.refused(command);
            // With nothing serving the mount no sync is made at all.
            let reason = if !mounted {
                "not currently mounted"
            } else if command[..2] == ["--force", "branch"] {
                "--force is not supported through a mounted workspace"
            } else {
                "requires a .loreignore allowlist"
            };
            assert!(
                refusal.contains(reason),
                "mounted {mounted}, {command:?}: {refusal}"
            );
        }
        assert_eq!(tree.workspace.revision(), tree.two);
    }
    tree.workspace.mount();
    assert_eq!(tree.workspace.read("assets/a.bin"), "a, edited here\n");
    tree.assert_source_intact();

    // An ordinary sync needs no allowlist to leave git's files alone.
    tree.workspace.write("assets/a.bin", "a at two\n");
    tree.workspace.ok(&["sync", &one]);
    assert_eq!(tree.workspace.revision(), one);
    assert_eq!(tree.workspace.read("assets/a.bin"), "a at one\n");
    tree.assert_source_intact();
    tree.workspace.unmount();
}

fn git(directory: &Path, home: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(directory)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", home)
        .args([
            "-c",
            "user.name=fixture",
            "-c",
            "user.email=fixture@localhost",
            "-c",
            "core.autocrlf=false",
        ])
        .args(args)
        .output()
        .expect("run git");
    assert!(output.status.success(), "git {args:?}: {}", text(&output));
    text(&output)
}

// The layout GRID uses on Windows: a bare clone mounted in place, so the mountpoint is the
// repository directory and Lore's dot directory, git's and the projected files share one
// root. The mount moves between revisions like any other. Once ProjFS has made the
// directory a virtualization root it stays a partial tree: with nothing serving it, a file
// that is not on disk is not a deleted file, no sync writes into it, and the guards of the
// shared tree hold as they do while it is served.
#[test]
fn a_workspace_mounted_in_place_is_a_partial_tree_while_nothing_serves_it() {
    let git_available = Command::new("git")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if !git_available {
        eprintln!("skipping: git is not available");
        return;
    }
    let Some(mut workspace) = Workspace::seeded_in_place(&[
        ("assets/a.bin", "a at one\n"),
        ("assets/never.bin", "never read\n"),
        ("assets/deep/cold.bin", "cold\n"),
    ]) else {
        return;
    };
    assert!(!workspace.view.join("assets").exists());
    workspace.mount();
    let one = workspace.revision();
    assert_eq!(workspace.read("assets/a.bin"), "a at one\n");
    workspace.write("assets/a.bin", "a at two\n");
    let two = workspace.commit("two");
    workspace.ok(&["sync", &one]);
    assert_eq!(workspace.read("assets/a.bin"), "a at one\n");
    assert_eq!(workspace.state("assets/a.bin"), HYDRATED);
    workspace.ok(&["sync", &two]);
    assert_eq!(workspace.read("assets/a.bin"), "a at two\n");
    assert_eq!(workspace.read_afresh("assets/a.bin"), "a at two\n");
    assert!(workspace.scan().contains(CLEAN));

    // Source that git tracks, next to the projected assets, and the allowlist that scopes
    // what Lore sees of the shared root.
    workspace.write("src/app.py", "print(\"app\")\n");
    workspace.write(".loreignore", ALLOWLIST);
    workspace.write(".gitignore", "/assets/\n/.lore/\n");
    let home = workspace.base().join("home");
    git(&workspace.view, &home, &["init", "-q", "-b", "main", "."]);
    git(&workspace.view, &home, &["add", "-A"]);
    git(&workspace.view, &home, &["commit", "-q", "-m", "source"]);
    let tracked = git(&workspace.view, &home, &["ls-files"]);
    assert!(
        tracked.contains("src/app.py") && !tracked.contains("assets"),
        "{tracked}"
    );
    assert!(workspace.scan().contains(CLEAN));
    workspace.write("assets/a.bin", "a, edited here\n");

    for mounted in [true, false] {
        if !mounted {
            workspace.unmount();
        }
        assert_eq!(workspace.revision(), two);
        // The edit is seen; nothing that was never read is taken for deleted.
        let scan = workspace.scan();
        assert!(
            scan.contains("M assets/a.bin"),
            "mounted {mounted}:\n{scan}"
        );
        for other in [
            "D ",
            "never.bin",
            "cold.bin",
            "app.py",
            ".git",
            ".loreignore",
        ] {
            assert!(!scan.contains(other), "mounted {mounted}, {other}:\n{scan}");
        }
        let refusal = workspace.refused(&["stage", "src/app.py"]);
        assert!(
            refusal.contains(GIT_TRACKED),
            "mounted {mounted}: {refusal}"
        );
    }

    // With nothing serving it, no sync is made: it would write into a tree the provider
    // has handed out placeholders in, or take what is missing from it for deleted.
    for command in [
        &["sync", &one][..],
        &["sync", "--reset", &one],
        &["--force", "sync", &one],
        &["--force", "sync", "--reset", &one],
        &["branch", "switch", "main", &one],
    ] {
        let refusal = workspace.refused(command);
        assert!(
            refusal.contains("not currently mounted") && refusal.contains("lore mount"),
            "{command:?}: {refusal}"
        );
    }
    assert_eq!(workspace.revision(), two);

    // Mounted again, it is where it was: the edit, git's source, and files never read.
    workspace.mount();
    assert_eq!(workspace.read("assets/a.bin"), "a, edited here\n");
    assert_eq!(workspace.read("src/app.py"), "print(\"app\")\n");
    assert_eq!(workspace.state("assets/never.bin"), PLACEHOLDER);
    assert_eq!(workspace.read("assets/deep/cold.bin"), "cold\n");
    let three = workspace.commit("three");
    assert_ne!(three, two);
    workspace.ok(&["sync", "--reset", &one]);
    assert_eq!(workspace.read("assets/a.bin"), "a at one\n");
    assert_eq!(workspace.read("src/app.py"), "print(\"app\")\n");
    let status = git(
        &workspace.view,
        &home,
        &["status", "--porcelain", "--untracked-files=no"],
    );
    assert!(status.trim().is_empty(), "git sees changes:\n{status}");
    workspace.unmount();
}

// `lore branch reset <revision>` and `lore sync --reset --force` through the mount: the way
// to give up a local commit and what is not committed. Each is a move of the workspace and
// takes its rules here as a `sync <revision>` does: a file it would change that is open
// fails it, named; the reset keeps a local edit it does not touch, and the forced sync with
// `--reset` discards it. A file nobody read stays a placeholder with no content.
#[test]
fn a_live_mount_resets_its_branch_and_drops_local_changes() {
    let Some(mut workspace) = Workspace::seeded(&[
        ("dropped.bin", "dropped at one\n"),
        ("edited.bin", "edited at one\n"),
        ("cold.bin", "never read\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let one = workspace.revision();
    workspace.write("dropped.bin", "dropped at two\n");
    let two = workspace.commit("two");
    workspace.write("edited.bin", "edited here\n");
    assert_eq!(workspace.state("cold.bin"), PLACEHOLDER);

    let refusal = workspace.refused(&["--force", "branch", "reset", &one]);
    assert!(
        refusal.contains("--force is not supported through a mounted workspace"),
        "{refusal}"
    );
    let open = open_shared(
        &workspace.view.join("dropped.bin"),
        SHARE_READ | SHARE_WRITE | SHARE_DELETE,
    );
    let refusal = workspace.refused(&["branch", "reset", &one]);
    assert!(
        refusal.contains("Files open through the mount would change")
            && refusal.contains("dropped.bin"),
        "{refusal}"
    );
    assert_eq!(workspace.revision(), two);
    drop(open);

    workspace.ok(&["branch", "reset", &one]);
    assert_eq!(workspace.revision(), one);
    assert_eq!(workspace.read("dropped.bin"), "dropped at one\n");
    assert_eq!(workspace.read_afresh("dropped.bin"), "dropped at one\n");
    assert_eq!(workspace.read("edited.bin"), "edited here\n");
    assert!(workspace.scan().contains("M edited.bin"));

    let open = open_shared(
        &workspace.view.join("edited.bin"),
        SHARE_READ | SHARE_WRITE | SHARE_DELETE,
    );
    let refusal = workspace.refused(&["sync", "--reset", "--force"]);
    assert!(
        refusal.contains("Files open through the mount would change")
            && refusal.contains("edited.bin"),
        "{refusal}"
    );
    drop(open);
    assert_eq!(workspace.read("edited.bin"), "edited here\n");

    workspace.ok(&["sync", "--reset", "--force"]);
    assert_eq!(workspace.revision(), one);
    assert_eq!(workspace.read("edited.bin"), "edited at one\n");
    assert_eq!(workspace.read_afresh("edited.bin"), "edited at one\n");
    assert_eq!(workspace.read("dropped.bin"), "dropped at one\n");
    assert!(workspace.scan().contains(CLEAN));
    assert_eq!(workspace.state("cold.bin"), PLACEHOLDER);
    workspace.unmount();
    assert_eq!(workspace.revision(), one);
}

/// A read of a staged incoming path must not become a dirty edit: the bytes Windows
/// hydrates before commit belong to the current revision, not the staged node.
#[test]
fn a_projected_merge_scans_the_pinned_view_and_publishes_only_at_commit() {
    let Some(mut workspace) = Workspace::seeded_in_place(&[
        ("asset.bin", "\0seed"),
        ("read.txt", "read at seed"),
        ("incoming.txt", "cold at seed"),
        ("cold.bin", "never read"),
        ("before.txt", "original"),
        ("during.txt", "original"),
        ("robot.txt", "a\nb\nc\nd\ne\n"),
    ]) else {
        return;
    };
    workspace.mount();
    let seed = workspace.revision();
    assert_eq!(workspace.state("cold.bin"), PLACEHOLDER);

    workspace.ok(&["branch", "create", "feature"]);
    fs::write(workspace.view.join("asset.bin"), b"\xfffeature").unwrap();
    workspace.write("read.txt", "read changed");
    workspace.write("incoming.txt", "incoming is longer");
    workspace.write("more/only.txt", "only on feature");
    workspace.write("robot.txt", "a\nb\nc\nd\nwrist\n");
    let feature = workspace.commit("feature");
    workspace.ok(&["branch", "switch", "main"]);
    assert_eq!(workspace.revision(), seed);
    fs::write(workspace.view.join("asset.bin"), b"\xffmain").unwrap();
    workspace.write("robot.txt", "shoulder\nb\nc\nd\ne\n");
    let main = workspace.commit("main");
    workspace.unmount();
    let msg = workspace.refused(&["branch", "merge", "feature"]);
    assert!(msg.contains("not currently mounted"), "{msg}");
    workspace.mount();

    workspace.write("read.txt", "changed locally");
    let msg = workspace.refused(&["branch", "merge", "feature"]);
    assert!(msg.contains("read.txt"), "{msg}");
    assert_eq!(workspace.read("read.txt"), "changed locally");
    workspace.ok(&["sync", "--reset", &main]);
    workspace.write("before.txt", "before!!");
    assert_eq!(workspace.read("read.txt"), "read at seed");
    assert_eq!(workspace.state("read.txt"), HYDRATED);
    let start = ["branch", "merge", "feature"];
    let open = open_shared(
        &workspace.view.join("robot.txt"),
        SHARE_READ | SHARE_WRITE | SHARE_DELETE,
    );
    let msg = workspace.refused(&start);
    assert!(
        msg.contains("open through the mount") && msg.contains("robot.txt"),
        "{msg}"
    );
    drop(open);
    workspace.ok(&start);
    workspace.write("during.txt", "during!!");
    assert_eq!(workspace.revision(), main);
    assert_eq!(
        fs::read(workspace.view.join("asset.bin")).unwrap(),
        b"\xffmain"
    );
    assert_eq!(workspace.read("robot.txt"), "shoulder\nb\nc\nd\nwrist\n");
    assert!(!workspace.view.join("more/only.txt").exists());
    let status = workspace.scan();
    assert!(
        status.contains("Pending merge")
            && status.contains("M before.txt")
            && status.contains("M during.txt"),
        "{status}"
    );
    let events = workspace.ok(&["--json", "status", "--scan"]);
    let dirty: std::collections::BTreeSet<_> = events
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|e| e["tagName"] == "repositoryStatusFile" && e["data"]["flagDirty"] == true)
        .map(|e| e["data"]["path"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        dirty,
        ["before.txt".to_owned(), "during.txt".to_owned()].into(),
        "{events}"
    );
    assert_eq!(workspace.state("incoming.txt"), PLACEHOLDER);
    assert_eq!(workspace.state("cold.bin"), PLACEHOLDER);
    let msg = workspace.refused(&["commit", "premature"]);
    assert!(msg.contains("asset.bin is still in conflict"), "{msg}");
    workspace.ok(&["branch", "merge", "resolve", "mine", "asset.bin"]);
    workspace.ok(&["branch", "merge", "unresolve", "asset.bin"]);
    assert!(
        workspace
            .refused(&["commit", "unresolved"])
            .contains("asset.bin is still in conflict")
    );
    workspace.ok(&["branch", "merge", "resolve", "theirs", "asset.bin"]);
    assert_eq!(
        fs::read(workspace.view.join("asset.bin")).unwrap(),
        b"\xffmain"
    );
    // A write to the very same hydrated file is different from a read. It cannot be
    // silently discarded in order to publish the staged incoming bytes.
    workspace.write("read.txt", "locally held");
    let events = workspace.ok(&["--json", "status", "--scan"]);
    assert!(
        events
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .any(|e| e["tagName"] == "repositoryStatusFile"
                && e["data"]["path"] == "read.txt"
                && e["data"]["flagDirty"] == true),
        "{events}"
    );
    assert!(
        workspace
            .refused(&["commit", "collision"])
            .contains("read.txt")
    );
    assert_eq!(workspace.read("read.txt"), "locally held");
    workspace.write("read.txt", "read at seed");

    let open = open_shared(
        &workspace.view.join("robot.txt"),
        SHARE_READ | SHARE_WRITE | SHARE_DELETE,
    );
    let msg = workspace.refused(&["branch", "merge", "abort"]);
    assert!(
        msg.contains("open through the mount") && msg.contains("robot.txt"),
        "{msg}"
    );
    drop(open);
    workspace.ok(&["branch", "merge", "abort"]);
    assert_eq!(workspace.revision(), main);
    assert_eq!(
        fs::read(workspace.view.join("asset.bin")).unwrap(),
        b"\xffmain"
    );
    assert_eq!(workspace.read("robot.txt"), "shoulder\nb\nc\nd\ne\n");
    assert_eq!(workspace.read("before.txt"), "before!!");
    assert_eq!(workspace.read("during.txt"), "during!!");
    assert!(workspace.scan().contains("M during.txt"));

    workspace.ok(&start);
    workspace.ok(&["branch", "merge", "resolve", "theirs", "asset.bin"]);
    workspace.scan();
    let open = open_shared(
        &workspace.view.join("read.txt"),
        SHARE_READ | SHARE_WRITE | SHARE_DELETE,
    );
    let msg = workspace.refused(&["commit", "open"]);
    assert!(
        msg.contains("open through the mount") && msg.contains("read.txt"),
        "{msg}"
    );
    assert_eq!(workspace.revision(), main);
    assert!(workspace.ok(&["status"]).contains("Pending merge"));
    drop(open);
    workspace.ok(&["commit", "merge feature"]);
    let parents = workspace
        .ok(&["--json", "history", "1"])
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find(|e| e["tagName"] == "revisionHistoryEntry")
        .unwrap()["data"]["parent"]
        .clone();
    assert_eq!(parents, serde_json::json!([main, feature]));
    assert_eq!(
        fs::read(workspace.view.join("asset.bin")).unwrap(),
        b"\xfffeature"
    );
    assert_eq!(workspace.read_afresh("read.txt"), "read changed");
    assert_eq!(workspace.read("incoming.txt"), "incoming is longer");
    assert_eq!(workspace.read("more/only.txt"), "only on feature");
    assert_eq!(workspace.read("robot.txt"), "shoulder\nb\nc\nd\nwrist\n");
    let status = workspace.scan();
    assert!(
        status.contains("M before.txt") && status.contains("M during.txt"),
        "{status}"
    );
    assert_eq!(workspace.state("cold.bin"), PLACEHOLDER);
    workspace.unmount();
}

#[test]
fn a_projected_merge_can_commit_mine_and_auto_commit_without_conflicts() {
    let Some(mut ws) = Workspace::seeded_in_place(&[("a.bin", "\0seed"), ("cold.bin", "cold")])
    else {
        return;
    };
    ws.mount();
    ws.ok(&["branch", "create", "feature"]);
    fs::write(ws.view.join("a.bin"), b"\xfftheirs").unwrap();
    ws.commit("theirs");
    ws.ok(&["branch", "switch", "main"]);
    fs::write(ws.view.join("a.bin"), b"\xffmine").unwrap();
    ws.commit("mine");
    ws.ok(&["branch", "merge", "feature"]);
    ws.ok(&["branch", "merge", "resolve", "mine", "a.bin"]);
    ws.ok(&["commit", "keep mine"]);
    assert_eq!(fs::read(ws.view.join("a.bin")).unwrap(), b"\xffmine");
    ws.ok(&["branch", "create", "incoming"]);
    ws.write("new.txt", "incoming");
    ws.commit("incoming");
    ws.ok(&["branch", "switch", "main"]);
    ws.write("local.txt", "local");
    ws.commit("local");
    ws.ok(&["branch", "merge", "incoming"]);
    assert_eq!(ws.read("new.txt"), "incoming");
    assert_eq!(ws.read("local.txt"), "local");
    assert!(ws.scan().contains(CLEAN));
    assert_eq!(ws.state("cold.bin"), PLACEHOLDER);
    ws.unmount();
}
