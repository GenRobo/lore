// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(all(target_os = "linux", feature = "vfs"))]
// The CLI's own output macros are the CLI's; a test says on stderr why it was skipped.
#![allow(clippy::disallowed_macros)]

//! Merging in a lazy workspace: a bare clone whose files are served by `lore mount` over
//! FUSE, with the files written through the mount in a backing overlay.
//!
//! Every scenario runs twice. In `live` the mount serves from the first read to the last
//! assertion and the commands reach the repository through the process serving it. In
//! `unmounted` the mount is taken down around every command, which then runs on the overlay
//! alone, and is put up again for the files to be written and read.
//!
//! Everything is the real CLI, in separate processes, against a real `loreserver` that each
//! test starts for itself on a loopback port and stops when it ends. The server is found
//! next to the CLI under test, or where `LORESERVER` says; build it with `cargo build -p
//! lore-server --bin loreserver`. Skipped when FUSE is unavailable (no `/dev/fuse` or no
//! `fusermount3`).

use std::collections::BTreeSet;
use std::fs;
use std::io::Read;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

const LORE: &str = env!("CARGO_BIN_EXE_lore");
const CLEAN: &str = "No tracked changes";
const MEBIBYTE: u64 = 1024 * 1024;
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

/// The Lore source tree: the server's default configuration and its test certificate.
fn source_tree() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .to_owned()
}

/// The server binary: where `LORESERVER` says, or built next to the CLI under test, in its
/// own profile or the other one.
fn loreserver() -> PathBuf {
    if let Some(path) = std::env::var_os("LORESERVER") {
        return PathBuf::from(path);
    }
    let profile = Path::new(LORE).parent().expect("target profile directory");
    let target = profile.parent().expect("target directory");
    [
        profile.to_owned(),
        target.join("release"),
        target.join("debug"),
    ]
    .into_iter()
    .map(|directory| directory.join("loreserver"))
    .find(|candidate| candidate.is_file())
    .unwrap_or_else(|| {
        panic!(
            "these tests merge against a real server: build it with `cargo build -p lore-server \
             --bin loreserver` (looked beside {LORE} and in the release and debug profiles), or \
             set LORESERVER"
        )
    })
}

/// A port nothing listens on right now.
fn free_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .and_then(|listener| listener.local_addr())
        .expect("a free loopback port")
        .port()
}

/// Content no two calls with different seeds share, and that nothing takes for text: a
/// conflict in it is one between two files, not between lines.
fn bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut content = vec![0x00, 0xC0, 0x80, 0xFF];
    while content.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        content.extend_from_slice(&state.to_le_bytes());
    }
    content.truncate(len.max(4));
    content
}

/// One line of [`urdf`] as nobody has edited it.
fn joint(line: usize) -> String {
    format!("  <joint name=\"joint_{line}\" type=\"revolute\"/>")
}

/// A robot description with one joint on each of `lines` lines, the given ones (counted from
/// one, after the opening tag) replaced: a text file that two people edit.
fn urdf(lines: usize, edits: &[(usize, &str)]) -> Vec<u8> {
    let mut text = String::from("<robot name=\"arm\">\n");
    for line in 1..=lines {
        match edits.iter().find(|(at, _)| *at == line) {
            Some((_, replacement)) => text.push_str(replacement),
            None => text.push_str(&joint(line)),
        }
        text.push('\n');
    }
    text.push_str("</robot>\n");
    text.into_bytes()
}

/// What a merge leaves on a line both sides edited: both, around the line they started from.
fn marked(ours: &str, base: &str, theirs: &str) -> String {
    format!("<<<<<<< ours\n{ours}\n||||||| original\n{base}\n=======\n{theirs}\n>>>>>>> theirs")
}

/// The files a status reports as in conflict, sorted: `M  asset.bin (M)!`.
fn conflicts_in(status: &str) -> Vec<String> {
    let mut conflicts: Vec<String> = status
        .lines()
        .filter(|line| line.trim_end().ends_with('!'))
        .filter_map(|line| line.split_whitespace().nth(1))
        .map(str::to_owned)
        .collect();
    conflicts.sort();
    conflicts
}

fn directory_bytes(directory: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(directory) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| match entry.metadata() {
            Ok(metadata) if metadata.is_dir() => directory_bytes(&entry.path()),
            Ok(metadata) => metadata.len(),
            Err(_) => 0,
        })
        .sum()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    /// The mount is taken down around every repository command.
    Unmounted,
    /// The mount serves throughout; commands go through the process serving it.
    Live,
}

/// Held while a server picks its ports and until it listens on them, so that two servers of
/// this process never pick the same ones.
static PORTS: Mutex<()> = Mutex::new(());

/// A `loreserver` with its stores in a directory of its own, without authentication: it
/// listens on the loopback interface only.
struct Server {
    process: Child,
    address: String,
}

impl Server {
    fn start(base: &Path) -> Self {
        let source = source_tree();
        let config = base.join("server-config");
        let store = base.join("server-store");
        fs::create_dir_all(&config).expect("server configuration directory");
        fs::create_dir_all(&store).expect("server store directory");
        fs::copy(
            source.join("lore-server/config/default.toml"),
            config.join("default.toml"),
        )
        .expect("the server's default configuration");
        let test_data = source.join("lore-server/src/protocol/test_data");
        let _ports = PORTS.lock().unwrap_or_else(PoisonError::into_inner);
        // Another process may take a port between the moment it is found free and the
        // moment the server binds it: a server that loses that race is started again.
        for _ in 0..5 {
            let (port, http) = (free_port(), free_port());
            fs::write(
                config.join("local.toml"),
                format!(
                    "[server.quic]\nhost = \"127.0.0.1\"\nport = \
                     {port}\n[server.quic.certificate]\ncert_file = \"{cert}\"\npkey_file = \
                     \"{key}\"\n[server.grpc]\nhost = \"127.0.0.1\"\nport = \
                     {port}\n[server.http]\nhost = \"127.0.0.1\"\nport = \
                     {http}\n[immutable_store.local]\npath = \
                     \"{store}\"\n[mutable_store.local]\npath = \
                     \"{store}\"\n[topology]\nprovider = \"none\"\n",
                    cert = test_data.join("test_cert.pem").display(),
                    key = test_data.join("test_key.pem").display(),
                    store = store.display(),
                ),
            )
            .expect("server configuration");
            let log = fs::File::create(base.join("server.log")).expect("server log");
            let mut process = Command::new(loreserver())
                .current_dir(&source)
                .env("LORE_CONFIG_PATH", &config)
                .env("LORE_ENV", "local")
                .env_remove("LORE_SERVER_URL")
                .stdin(Stdio::null())
                .stdout(log.try_clone().expect("server log"))
                .stderr(log)
                .spawn()
                .expect("start loreserver");
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                if process.try_wait().expect("server status").is_some() {
                    break;
                }
                if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                    return Self {
                        process,
                        address: format!("lore://127.0.0.1:{port}"),
                    };
                }
                assert!(Instant::now() < deadline, "loreserver did not listen");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        panic!(
            "loreserver did not start:\n{}",
            fs::read_to_string(base.join("server.log")).unwrap_or_default()
        );
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// The CLI, isolated from the developer's own configuration.
fn lore(base: &Path, cwd: &Path) -> Command {
    let mut command = Command::new(LORE);
    command
        .current_dir(cwd)
        .env("HOME", base.join("home"))
        .env("LORE_GLOBAL_PATH", base.join("global"))
        .env("LORE_LOCK_TIMEOUT_SECS", "5")
        // The CLI under test and the server may come from different profiles of one tree.
        .env("LORE_ALLOW_BUILD_MISMATCH", "1")
        .env("NO_COLOR", "1")
        .env_remove("LORE_SERVER_URL")
        .env_remove("LORE_USE_SERVICE")
        .env_remove("LORE_VFS_BACKING")
        .env_remove("XDG_RUNTIME_DIR");
    command
}

/// A lazy workspace on one mountpoint: the bare clone, the overlay the mount keeps written
/// files in, and the process serving it, if one is.
struct Lazy {
    base: PathBuf,
    repository: PathBuf,
    view: PathBuf,
    overlay: PathBuf,
    provider: Option<Child>,
}

impl Lazy {
    fn clone_of(base: &Path, name: &str, url: &str) -> Self {
        Self::laid_out(base, name, url, None)
    }

    /// A clone with its three directories apart (`repository`, `view`, `overlay`), or, with
    /// a `suffix`, laid out as the tools lay a lazy workspace out: the mountpoint `ws`, the
    /// repository beside it as `ws<suffix>` and the overlay where `lore mount` puts it when
    /// it is not told, `ws-overlay`. There the name of the mountpoint starts the names of
    /// the other two.
    fn laid_out(base: &Path, name: &str, url: &str, suffix: Option<&str>) -> Self {
        let root = base.join(name);
        let lazy = match suffix {
            None => Self {
                base: base.to_owned(),
                repository: root.join("repository"),
                view: root.join("view"),
                overlay: root.join("overlay"),
                provider: None,
            },
            Some(suffix) => Self {
                base: base.to_owned(),
                repository: root.join(format!("ws{suffix}")),
                view: root.join("ws"),
                overlay: root.join("ws-overlay"),
                provider: None,
            },
        };
        fs::create_dir_all(&lazy.view).expect("mountpoint");
        let clone = lore(base, &root)
            .args(["clone", "--bare", url])
            .arg(&lazy.repository)
            .output()
            .expect("run lore clone");
        assert!(
            clone.status.success(),
            "lore clone --bare:\n{}",
            text(&clone)
        );
        lazy
    }

    fn mount(&mut self) {
        if self.provider.is_some() {
            return;
        }
        let log_path = self.repository.with_extension("provider.log");
        let log = fs::File::create(&log_path).expect("provider log");
        let mut provider = lore(&self.base, &self.repository)
            .arg("mount")
            .arg(&self.view)
            .arg("--backing")
            .arg(&self.overlay)
            .stdin(Stdio::null())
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
                fs::read_to_string(&log_path).unwrap_or_default()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        self.provider = Some(provider);
        // The mount is in the table before the kernel has finished its handshake with the
        // provider. A first request waits for it; unmounting before that fails the mount.
        fs::read_dir(&self.view).expect("list the mount");
    }

    fn unmount(&mut self) {
        if self.provider.is_none() {
            return;
        }
        // A child forked by another test holds this test's descriptors from its fork to its
        // exec, and the kernel calls the mount busy for that moment.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let output = Command::new("fusermount3")
                .arg("-u")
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
        let mut provider = self.provider.take().expect("mounted");
        let log = self.repository.with_extension("provider.log");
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
        assert!(
            status.success(),
            "lore mount exited with {status}:\n{}",
            fs::read_to_string(log).unwrap_or_default()
        );
    }

    /// What a process that has nothing to do with this one reads through the mount: the
    /// content, or `None` for a path the mount has no file at.
    fn read(&mut self, path: &str) -> Option<Vec<u8>> {
        self.mount();
        let output = Command::new("cat")
            .arg(self.view.join(path))
            .output()
            .expect("run cat");
        if output.status.success() {
            return Some(output.stdout);
        }
        let reason = text(&output);
        assert!(
            reason.contains("No such file or directory"),
            "cat {path}: {reason}"
        );
        None
    }

    /// The files the overlay holds, sorted.
    fn overlay_files(&self) -> Vec<String> {
        fn walk(root: &Path, directory: &Path, files: &mut BTreeSet<String>) {
            let Ok(entries) = fs::read_dir(directory) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, files);
                } else {
                    let relative = path.strip_prefix(root).expect("under the overlay");
                    files.insert(relative.to_str().expect("utf-8").to_owned());
                }
            }
        }
        let mut files = BTreeSet::new();
        walk(&self.overlay, &self.overlay, &mut files);
        files.into_iter().collect()
    }
}

impl Drop for Lazy {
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

/// A server, a repository on it, the full checkout of the developer who seeded it and who
/// plays "the other side", and the lazy workspace under test.
struct Lab {
    mode: Mode,
    // Dropped in this order: the mount goes before the server it reads from, and both
    // before the directory they live in.
    lazy: Lazy,
    _server: Server,
    url: String,
    author: PathBuf,
    verified: usize,
    base: PathBuf,
    _dir: tempfile::TempDir,
}

impl Lab {
    /// `None` when FUSE is unavailable and the test must be skipped.
    fn seeded(mode: Mode, files: &[(&str, &[u8])]) -> Option<Self> {
        Self::seeded_beside(mode, files, None)
    }

    /// The same, with the lazy workspace laid out as [`Lazy::laid_out`] says for `suffix`.
    fn seeded_beside(mode: Mode, files: &[(&str, &[u8])], suffix: Option<&str>) -> Option<Self> {
        if !fuse_available() {
            return None;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
        let author = base.join("author");
        for directory in [&author, &base.join("home")] {
            fs::create_dir_all(directory).expect("create directory");
        }
        let server = Server::start(&base);
        let url = format!("{}/merge", server.address);
        let run = |args: &[&str]| {
            let output = lore(&base, &author).args(args).output().expect("run lore");
            assert!(
                output.status.success(),
                "lore {args:?} failed:\n{}",
                text(&output)
            );
        };
        // The server accepts connections a moment before it answers on them.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let create = lore(&base, &author)
                .args(["repository", "create", &url])
                .output()
                .expect("run lore");
            if create.status.success() {
                break;
            }
            let reason = text(&create);
            assert!(
                reason.contains("Disconnected from server") && Instant::now() < deadline,
                "lore repository create failed:\n{reason}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        for (path, content) in files {
            let target = author.join(path);
            fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
            fs::write(target, content).expect("write seed file");
        }
        run(&["stage", "--scan", "."]);
        run(&["commit", "seed"]);
        run(&["push"]);
        let mut lazy = Lazy::laid_out(&base, "lazy", &url, suffix);
        lazy.mount();
        Some(Self {
            mode,
            lazy,
            _server: server,
            url,
            author,
            verified: 0,
            base,
            _dir: dir,
        })
    }

    fn run(&mut self, args: &[&str]) -> Output {
        if self.mode == Mode::Unmounted {
            self.lazy.unmount();
        } else {
            self.lazy.mount();
        }
        lore(&self.base, &self.lazy.repository)
            .args(args)
            .output()
            .expect("run lore")
    }

    /// Run a command in the lazy workspace that must succeed; returns what it printed.
    fn ok(&mut self, args: &[&str]) -> String {
        let output = self.run(args);
        let text = text(&output);
        assert!(output.status.success(), "lore {args:?} failed:\n{text}");
        text
    }

    /// Run a command in the lazy workspace that must fail; returns what it printed.
    fn refused(&mut self, args: &[&str]) -> String {
        let output = self.run(args);
        let text = text(&output);
        assert!(
            !output.status.success(),
            "lore {args:?} must be refused:\n{text}"
        );
        text
    }

    fn write(&mut self, path: &str, content: &[u8]) {
        self.lazy.mount();
        let target = self.lazy.view.join(path);
        fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
        fs::write(target, content).expect("write through the mount");
    }

    fn remove(&mut self, path: &str) {
        self.lazy.mount();
        fs::remove_file(self.lazy.view.join(path)).expect("delete through the mount");
    }

    fn read(&mut self, path: &str) -> Option<Vec<u8>> {
        self.lazy.read(path)
    }

    /// Record everything changed through the mount as one revision; returns it.
    fn commit(&mut self, message: &str) -> String {
        self.ok(&["status", "--scan"]);
        self.ok(&["stage", "."]);
        self.ok(&["commit", message]);
        self.revision()
    }

    fn revision(&mut self) -> String {
        self.history()[0].0.clone()
    }

    /// The parents of the revision the workspace is at.
    fn parents(&mut self) -> Vec<String> {
        self.history()[0].1.clone()
    }

    /// The newest revisions of the current branch, each with its parents.
    fn history(&mut self) -> Vec<(String, Vec<String>)> {
        let output = self.ok(&["--offline", "--json", "history", "4"]);
        let entries: Vec<_> = output
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["tagName"] == "revisionHistoryEntry")
            .map(|event| {
                let zero = "0".repeat(64);
                let parents = event["data"]["parent"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|parent| parent.as_str())
                    .filter(|parent| *parent != zero)
                    .map(str::to_owned)
                    .collect();
                (
                    event["data"]["revision"]
                        .as_str()
                        .expect("revision")
                        .to_owned(),
                    parents,
                )
            })
            .collect();
        assert!(!entries.is_empty(), "no history in:\n{output}");
        entries
    }

    /// The head of a branch on the server.
    fn remote_head(&mut self, branch: &str) -> String {
        let output = self.ok(&["--remote", "--json", "branch", "list"]);
        output
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|event| {
                event["tagName"] == "branchListEntry"
                    && event["data"]["location"] == "remote"
                    && event["data"]["name"] == branch
            })
            .and_then(|event| event["data"]["latest"].as_str().map(str::to_owned))
            .unwrap_or_else(|| panic!("no remote branch {branch} in:\n{output}"))
    }

    /// What the workspace reports as changed, one entry per line, sorted: `M a.bin`.
    fn changes(&mut self) -> Vec<String> {
        let scan = self.ok(&["status", "--scan"]);
        let mut changes: Vec<String> = scan
            .lines()
            .map(str::trim)
            .filter(|line| {
                let mut words = line.split_whitespace();
                matches!(words.next(), Some("M" | "A" | "D" | "R")) && words.next().is_some()
            })
            .map(str::to_owned)
            .collect();
        changes.sort();
        changes
    }

    /// The other developer changes files (`None` deletes one), commits and pushes; returns
    /// the pushed revision.
    fn author_pushes(&mut self, files: &[(&str, Option<&[u8]>)], message: &str) -> String {
        for (path, content) in files {
            let target = self.author.join(path);
            match content {
                Some(content) => fs::write(target, content).expect("write in the checkout"),
                None => fs::remove_file(target).expect("delete in the checkout"),
            }
        }
        let run = |args: &[&str]| self.author_ok(args);
        run(&["stage", "--scan", "."]);
        run(&["commit", message]);
        run(&["push"]);
        let status = run(&["--offline", "--json", "status", "--revision-only"]);
        status
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|event| event["tagName"] == "repositoryStatusRevision")
            .and_then(|event| event["data"]["revision"].as_str().map(str::to_owned))
            .unwrap_or_else(|| panic!("no revision in:\n{status}"))
    }

    /// Run a command in the other developer's full checkout that must succeed; returns what
    /// it printed.
    fn author_ok(&self, args: &[&str]) -> String {
        let output = lore(&self.base, &self.author)
            .args(args)
            .output()
            .expect("run lore");
        let text = text(&output);
        assert!(output.status.success(), "lore {args:?} failed:\n{text}");
        text
    }

    /// What a fresh lazy clone of the server's `main`, on a mount of its own, reads.
    fn fresh_clone_reads(&mut self, paths: &[&str]) -> Vec<Option<Vec<u8>>> {
        self.verified += 1;
        let mut fresh = Lazy::clone_of(&self.base, &format!("fresh-{}", self.verified), &self.url);
        let contents = paths.iter().map(|path| fresh.read(path)).collect();
        assert_eq!(
            fresh.overlay_files(),
            Vec::<String>::new(),
            "reading copies nothing into the overlay"
        );
        fresh.unmount();
        contents
    }

    /// Bytes on disk of everything the lazy workspace keeps: its stores and its overlay.
    fn kept_bytes(&self) -> u64 {
        directory_bytes(&self.lazy.repository) + directory_bytes(&self.lazy.overlay)
    }

    /// Make the local branch and the server's diverge: a local revision that changes
    /// `local`, and one pushed by the other developer that changes `remote`. Returns the
    /// two revisions.
    fn diverge(
        &mut self,
        local: &[(&str, &[u8])],
        remote: &[(&str, Option<&[u8]>)],
    ) -> (String, String) {
        for (path, content) in local {
            self.write(path, content);
        }
        let ours = self.commit("local change");
        let theirs = self.author_pushes(remote, "remote change");
        let push = self.refused(&["push"]);
        assert!(push.contains("diverged"), "{push}");
        (ours, theirs)
    }

    /// Two branches of the lazy workspace that both carry a revision of their own, both
    /// pushed: `feature`, then `main`, which the workspace is left on. A `None` deletes
    /// the file. Returns the two heads, `main` first.
    fn branch_out(
        &mut self,
        feature: &[(&str, Option<&[u8]>)],
        main: &[(&str, Option<&[u8]>)],
    ) -> (String, String) {
        self.ok(&["branch", "create", "feature"]);
        self.ok(&["branch", "switch", "feature"]);
        let theirs = self.change_and_push(feature, "feature change");
        self.ok(&["branch", "switch", "main"]);
        let ours = self.change_and_push(main, "main change");
        (ours, theirs)
    }

    fn change_and_push(&mut self, files: &[(&str, Option<&[u8]>)], message: &str) -> String {
        for (path, content) in files {
            match content {
                Some(content) => self.write(path, content),
                None => self.remove(path),
            }
        }
        let revision = self.commit(message);
        self.ok(&["push"]);
        revision
    }

    /// The status of a merge that is staged and waiting: which files are in conflict.
    fn conflicts(&mut self) -> Vec<String> {
        let status = self.ok(&["status"]);
        assert!(status.contains("Pending merge"), "{status}");
        conflicts_in(&status)
    }

    fn assert_no_merge(&mut self) {
        let status = self.ok(&["status"]);
        assert!(!status.contains("Pending merge"), "{status}");
        assert!(!status.contains("Changes in conflict"), "{status}");
    }
}

/// Each scenario as two tests: on an unmounted lazy workspace, and through a live mount.
macro_rules! in_both_modes {
    ($($scenario:ident)*) => {
        mod unmounted {
            $(
                #[test]
                fn $scenario() {
                    super::$scenario(super::Mode::Unmounted);
                }
            )*
        }
        mod live {
            $(
                #[test]
                fn $scenario() {
                    super::$scenario(super::Mode::Live);
                }
            )*
        }
    };
}

in_both_modes! {
    a_diverged_branch_syncs_by_merging_what_each_side_changed
    a_sync_that_conflicts_resolves_to_the_local_revision
    a_sync_that_conflicts_resolves_to_the_remote_revision
    a_feature_branch_merges_with_its_conflict_resolved_to_theirs
    a_feature_branch_merges_with_its_conflict_resolved_to_mine
    a_local_change_the_merge_collides_with_refuses_it_and_others_survive_it
    a_file_deleted_on_one_side_and_edited_on_the_other_resolves_to_theirs
    a_file_deleted_on_one_side_and_edited_on_the_other_resolves_to_mine
    a_file_added_on_both_sides_conflicts_unless_it_is_the_same
    an_aborted_merge_leaves_the_workspace_as_it_was
    a_conflict_resolved_by_hand_commits_what_was_written
    a_change_made_while_a_merge_is_staged_stays_out_of_it
    a_text_file_edited_on_different_lines_merges_without_a_conflict
    a_sync_marks_a_text_file_both_edited_on_the_same_line
    a_text_file_edited_on_the_same_line_is_marked_and_resolved_by_hand
    a_marked_text_file_resolves_to_theirs
    a_marked_text_file_resolves_to_mine
    a_text_file_both_sides_changed_identically_is_no_conflict
    an_aborted_text_merge_leaves_the_workspace_as_it_was
    a_binary_both_sides_changed_is_left_in_conflict_without_its_content
    a_lazy_merge_gives_what_a_full_checkout_gives
    a_path_typed_from_a_repository_named_ws_dot_repo_names_the_workspace_file
    a_path_typed_from_a_repository_named_ws_dash_repo_names_the_workspace_file
    a_diverged_branch_is_reset_to_the_remote_head_and_its_local_changes_dropped
}

// GenRobo/GRID#3295, matrix row VFS13: a lazy workspace commits while the remote branch
// moves. `sync` merges the two, by the tree alone: the file only the remote changed is not
// fetched, the file nobody changed is not fetched, and nothing but the local edit is in the
// overlay. The merge has both parents, is pushed, and a fresh lazy clone reads both sides.
fn a_diverged_branch_syncs_by_merging_what_each_side_changed(mode: Mode) {
    let (ours_before, theirs_before, cold) = (bytes(1, 4096), bytes(2, 4096), bytes(3, 3 << 20));
    let Some(mut lab) = Lab::seeded(
        mode,
        &[
            ("ours.bin", &ours_before),
            ("theirs.bin", &theirs_before),
            ("assets/cold.bin", &cold),
        ],
    ) else {
        return;
    };
    // Read before the merge: under a live mount the kernel now holds the old bytes.
    assert_eq!(lab.read("theirs.bin").as_deref(), Some(&theirs_before[..]));

    let (ours, theirs_after) = (bytes(4, 5000), bytes(5, 3 << 20));
    let (local, remote) = lab.diverge(
        &[("ours.bin", &ours)],
        &[("theirs.bin", Some(&theirs_after))],
    );

    let kept = lab.kept_bytes();
    let sync = lab.ok(&["sync"]);
    assert!(sync.contains("nothing is materialized"), "{sync}");
    let fetched = lab.kept_bytes().saturating_sub(kept);
    assert!(
        fetched < MEBIBYTE,
        "the merge fetched {fetched} bytes: the incoming file and the untouched one are 3 MiB \
         each"
    );
    assert_eq!(lab.lazy.overlay_files(), ["ours.bin"]);

    let merged = lab.revision();
    assert_eq!(lab.parents(), [remote.clone(), local.clone()]);
    assert_eq!(lab.changes(), Vec::<String>::new());
    lab.assert_no_merge();
    assert_eq!(lab.read("ours.bin").as_deref(), Some(&ours[..]));
    assert_eq!(lab.read("theirs.bin").as_deref(), Some(&theirs_after[..]));
    assert_eq!(lab.read("assets/cold.bin").as_deref(), Some(&cold[..]));
    assert_eq!(
        lab.lazy.overlay_files(),
        ["ours.bin"],
        "reading copies nothing"
    );

    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), merged);
    assert_eq!(
        lab.fresh_clone_reads(&["ours.bin", "theirs.bin", "assets/cold.bin"]),
        [Some(ours), Some(theirs_after), Some(cold)]
    );
    assert!(lab.ok(&["status", "--scan"]).contains(CLEAN));
}

/// A sync that meets a conflict: both sides changed `shared.bin`. Returns the lab with the
/// merge staged, and the local and the remote content and revision.
fn conflicting_sync(mode: Mode) -> Option<(Lab, [Vec<u8>; 2], [String; 2])> {
    let mut lab = Lab::seeded(
        mode,
        &[
            ("shared.bin", &bytes(10, 4096)),
            ("other.bin", &bytes(11, 4096)),
        ],
    )?;
    let (ours, theirs, alongside) = (bytes(12, 6000), bytes(13, 7000), bytes(14, 2000));
    let (local, remote) = lab.diverge(
        &[("shared.bin", &ours)],
        &[
            ("shared.bin", Some(&theirs)),
            ("alongside.bin", Some(&alongside)),
        ],
    );

    // The sync itself succeeds: it staged the merge, and says which files it left in
    // conflict and how each side is named.
    let sync = lab.ok(&["sync"]);
    assert!(sync.contains("Files in conflict:\nshared.bin\n"), "{sync}");
    assert!(
        sync.contains("resolve mine <path>` takes the remote"),
        "{sync}"
    );
    assert_eq!(lab.conflicts(), ["shared.bin"]);
    assert_eq!(lab.revision(), local, "a merge in conflict records nothing");
    // Until it is resolved the file in conflict reads as the workspace had it, whole; what
    // only the other side changed is already there.
    assert_eq!(lab.read("shared.bin").as_deref(), Some(&ours[..]));
    assert_eq!(lab.read("alongside.bin").as_deref(), Some(&alongside[..]));
    let commit = lab.refused(&["commit", "too early"]);
    assert!(
        commit.contains("shared.bin is still in conflict"),
        "{commit}"
    );
    assert_eq!(lab.revision(), local);
    Some((lab, [ours, theirs], [local, remote]))
}

/// Commit a merge whose conflicts are resolved, push it, and read it back from a fresh
/// clone: `shared.bin` must be `expected` everywhere.
fn finish_sync(mut lab: Lab, expected: &[u8], [local, remote]: [String; 2]) {
    lab.assert_resolved();
    assert_eq!(lab.read("shared.bin").as_deref(), Some(expected));
    lab.ok(&["commit", "merge the remote branch"]);
    let merged = lab.revision();
    // A merge of a branch with its own remote keeps the remote history as the main line.
    assert_eq!(lab.parents(), [remote, local]);
    lab.assert_no_merge();
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.read("shared.bin").as_deref(), Some(expected));
    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), merged);
    assert_eq!(
        lab.fresh_clone_reads(&["shared.bin"]),
        [Some(expected.to_vec())]
    );
}

impl Lab {
    fn assert_resolved(&mut self) {
        assert_eq!(self.conflicts(), Vec::<String>::new());
    }
}

// In a merge of a branch with its own remote the first parent is the remote revision, so
// `resolve theirs` names the second one: the local revision, as in a full checkout.
fn a_sync_that_conflicts_resolves_to_the_local_revision(mode: Mode) {
    let Some((mut lab, [ours, _theirs], revisions)) = conflicting_sync(mode) else {
        return;
    };
    lab.ok(&["branch", "merge", "resolve", "theirs", "shared.bin"]);
    finish_sync(lab, &ours, revisions);
}

fn a_sync_that_conflicts_resolves_to_the_remote_revision(mode: Mode) {
    let Some((mut lab, [_ours, theirs], revisions)) = conflicting_sync(mode) else {
        return;
    };
    lab.ok(&["branch", "merge", "resolve", "mine", "shared.bin"]);
    assert_eq!(
        lab.lazy.overlay_files(),
        Vec::<String>::new(),
        "the local copy of the file would mask the side that was chosen"
    );
    finish_sync(lab, &theirs, revisions);
}

/// GenRobo/GRID#3295, matrix row CL4: two branches changed the same binary. Returns the lab
/// with `lore branch merge feature` staged on `main`, the content of `asset.bin` on `main`
/// and on `feature`, the file only `feature` has, and the two heads.
fn conflicting_branches(mode: Mode) -> Option<(Lab, [Vec<u8>; 3], [String; 2])> {
    let mut lab = Lab::seeded(
        mode,
        &[
            ("asset.bin", &bytes(20, 300_000)),
            ("other.bin", &bytes(21, 4096)),
        ],
    )?;
    let (ours, theirs, added) = (bytes(22, 300_000), bytes(23, 300_000), bytes(24, 9000));
    let (main, feature) = lab.branch_out(
        &[
            ("asset.bin", Some(&theirs)),
            ("feature/only.bin", Some(&added)),
        ],
        &[("asset.bin", Some(&ours))],
    );
    assert_eq!(lab.read("feature/only.bin"), None);

    let kept = lab.kept_bytes();
    let merge = lab.ok(&["branch", "merge", "feature"]);
    assert!(merge.contains("Files in conflict"), "{merge}");
    assert!(merge.contains("asset.bin"), "{merge}");
    assert_eq!(lab.conflicts(), ["asset.bin"]);
    assert_eq!(lab.revision(), main);
    assert!(
        lab.kept_bytes().saturating_sub(kept) < 64 * 1024,
        "a merge fetches no content"
    );
    assert_eq!(
        lab.lazy.overlay_files(),
        ["asset.bin"],
        "the merge writes no file: not the incoming one, and no copy of either side"
    );
    assert_eq!(lab.read("asset.bin").as_deref(), Some(&ours[..]));
    assert_eq!(lab.read("feature/only.bin").as_deref(), Some(&added[..]));
    let commit = lab.refused(&["commit", "too early"]);
    assert!(
        commit.contains("asset.bin is still in conflict"),
        "{commit}"
    );
    Some((lab, [ours, theirs, added], [main, feature]))
}

fn finish_branch_merge(mut lab: Lab, expected: &[u8], added: &[u8], [main, feature]: [String; 2]) {
    lab.assert_resolved();
    assert_eq!(lab.read("asset.bin").as_deref(), Some(expected));
    lab.ok(&["commit", "merge feature"]);
    let merged = lab.revision();
    assert_eq!(lab.parents(), [main, feature]);
    lab.assert_no_merge();
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.read("asset.bin").as_deref(), Some(expected));
    assert_eq!(lab.read("feature/only.bin").as_deref(), Some(added));
    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), merged);
    assert_eq!(
        lab.fresh_clone_reads(&["asset.bin", "feature/only.bin"]),
        [Some(expected.to_vec()), Some(added.to_vec())]
    );
}

fn a_feature_branch_merges_with_its_conflict_resolved_to_theirs(mode: Mode) {
    let Some((mut lab, [_ours, theirs, added], heads)) = conflicting_branches(mode) else {
        return;
    };
    let kept = lab.kept_bytes();
    lab.ok(&["branch", "merge", "resolve", "theirs", "asset.bin"]);
    assert_eq!(
        lab.lazy.overlay_files(),
        Vec::<String>::new(),
        "this side's copy would mask the side that was chosen"
    );
    assert!(
        lab.kept_bytes() < kept,
        "choosing a side fetches nothing, and drops the copy of the other"
    );
    finish_branch_merge(lab, &theirs, &added, heads);
}

fn a_feature_branch_merges_with_its_conflict_resolved_to_mine(mode: Mode) {
    let Some((mut lab, [ours, _theirs, added], heads)) = conflicting_branches(mode) else {
        return;
    };
    lab.ok(&["branch", "merge", "resolve", "mine", "asset.bin"]);
    finish_branch_merge(lab, &ours, &added, heads);
}

// Changes that are not committed: an edit, an added file and a deleted one. Where the merge
// brings in another version of the edited file it is refused, naming the file, and nothing
// has changed. Once that one is out of the way the merge goes through, and the others are
// still there after it, uncommitted, with the bytes they had.
fn a_local_change_the_merge_collides_with_refuses_it_and_others_survive_it(mode: Mode) {
    let collides = bytes(31, 4096);
    let Some(mut lab) = Lab::seeded(
        mode,
        &[
            ("committed.bin", &bytes(30, 4096)),
            ("collides.bin", &collides),
            ("edited.bin", &bytes(32, 4096)),
            ("deleted.bin", &bytes(33, 4096)),
            ("untouched.bin", &bytes(34, 4096)),
        ],
    ) else {
        return;
    };
    let (incoming, arrived) = (bytes(35, 5000), bytes(36, 5000));
    let (local, remote) = lab.diverge(
        &[("committed.bin", &bytes(37, 4096))],
        &[
            ("collides.bin", Some(&incoming)),
            ("arrived.bin", Some(&arrived)),
        ],
    );
    let (collision, edit, added) = (bytes(38, 4000), bytes(39, 4000), bytes(40, 4000));
    lab.write("collides.bin", &collision);
    lab.write("edited.bin", &edit);
    lab.write("added.bin", &added);
    lab.remove("deleted.bin");
    let changes = lab.changes();
    assert_eq!(
        changes,
        [
            "A added.bin",
            "D deleted.bin",
            "M collides.bin",
            "M edited.bin"
        ]
    );
    let overlay = lab.lazy.overlay_files();

    let refusal = lab.refused(&["sync"]);
    assert!(refusal.contains("collides.bin"), "{refusal}");
    assert!(refusal.contains("Nothing was changed"), "{refusal}");
    for other in ["edited.bin", "added.bin", "deleted.bin"] {
        assert!(!refusal.contains(other), "{other} named in:\n{refusal}");
    }
    assert_eq!(lab.revision(), local);
    lab.assert_no_merge();
    assert_eq!(lab.changes(), changes);
    assert_eq!(lab.lazy.overlay_files(), overlay);
    assert_eq!(lab.read("collides.bin").as_deref(), Some(&collision[..]));
    assert_eq!(lab.read("arrived.bin"), None);
    assert_eq!(lab.read("deleted.bin"), None);

    // The file as the revision has it is no local change, and the merge supersedes it.
    lab.write("collides.bin", &collides);
    lab.ok(&["sync"]);
    assert_eq!(lab.parents(), [remote, local]);
    lab.assert_no_merge();
    assert_eq!(lab.read("collides.bin").as_deref(), Some(&incoming[..]));
    assert_eq!(lab.read("arrived.bin").as_deref(), Some(&arrived[..]));
    assert_eq!(lab.read("edited.bin").as_deref(), Some(&edit[..]));
    assert_eq!(lab.read("added.bin").as_deref(), Some(&added[..]));
    assert_eq!(lab.read("deleted.bin"), None);
    assert_eq!(
        lab.changes(),
        ["A added.bin", "D deleted.bin", "M edited.bin"]
    );
    // The file the merge superseded is gone from the overlay; what was written and not
    // superseded is still there, committed or not.
    assert_eq!(
        lab.lazy.overlay_files(),
        ["added.bin", "committed.bin", "edited.bin"]
    );
}

/// `main` edited `kept.bin` and deleted `dropped.bin`; `feature` did the opposite to each.
/// Returns the lab with the merge of `feature` staged, and what `main` and `feature` hold
/// in the file each edited.
fn deleted_and_edited(mode: Mode) -> Option<(Lab, [Vec<u8>; 2], [String; 2])> {
    let mut lab = Lab::seeded(
        mode,
        &[
            ("kept.bin", &bytes(50, 4096)),
            ("dropped.bin", &bytes(51, 4096)),
            ("other.bin", &bytes(52, 4096)),
        ],
    )?;
    let (ours, theirs) = (bytes(53, 5000), bytes(54, 5000));
    let heads = lab.branch_out(
        &[("kept.bin", None), ("dropped.bin", Some(&theirs))],
        &[("kept.bin", Some(&ours)), ("dropped.bin", None)],
    );
    lab.ok(&["branch", "merge", "feature"]);
    assert_eq!(lab.conflicts(), ["dropped.bin", "kept.bin"]);
    // Each path reads as this side has it: the edit, and nothing.
    assert_eq!(lab.read("kept.bin").as_deref(), Some(&ours[..]));
    assert_eq!(lab.read("dropped.bin"), None);
    // "As it stands" would be the incoming file, which was never shown here.
    let refusal = lab.refused(&["branch", "merge", "resolve", "dropped.bin"]);
    assert!(refusal.contains("resolve mine"), "{refusal}");
    assert!(refusal.contains("resolve theirs"), "{refusal}");
    assert_eq!(lab.conflicts(), ["dropped.bin", "kept.bin"]);
    Some((lab, [ours, theirs], [heads.0, heads.1]))
}

fn finish_deleted_and_edited(mut lab: Lab, kept: Option<&[u8]>, dropped: Option<&[u8]>) {
    lab.assert_resolved();
    assert_eq!(lab.read("kept.bin").as_deref(), kept);
    assert_eq!(lab.read("dropped.bin").as_deref(), dropped);
    lab.ok(&["commit", "merge feature"]);
    lab.assert_no_merge();
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.read("kept.bin").as_deref(), kept);
    assert_eq!(lab.read("dropped.bin").as_deref(), dropped);
    lab.ok(&["push"]);
    assert_eq!(
        lab.fresh_clone_reads(&["kept.bin", "dropped.bin"]),
        [kept.map(<[u8]>::to_vec), dropped.map(<[u8]>::to_vec)]
    );
}

fn a_file_deleted_on_one_side_and_edited_on_the_other_resolves_to_theirs(mode: Mode) {
    let Some((mut lab, [_ours, theirs], _heads)) = deleted_and_edited(mode) else {
        return;
    };
    lab.ok(&[
        "branch",
        "merge",
        "resolve",
        "theirs",
        "kept.bin",
        "dropped.bin",
    ]);
    finish_deleted_and_edited(lab, None, Some(&theirs));
}

fn a_file_deleted_on_one_side_and_edited_on_the_other_resolves_to_mine(mode: Mode) {
    let Some((mut lab, [ours, _theirs], _heads)) = deleted_and_edited(mode) else {
        return;
    };
    lab.ok(&[
        "branch",
        "merge",
        "resolve",
        "mine",
        "kept.bin",
        "dropped.bin",
    ]);
    finish_deleted_and_edited(lab, Some(&ours), None);
}

// Both branches add a file at the same path. With the same content there is nothing to
// decide; with different content it is a conflict like any other.
fn a_file_added_on_both_sides_conflicts_unless_it_is_the_same(mode: Mode) {
    let Some(mut lab) = Lab::seeded(mode, &[("base.bin", &bytes(60, 4096))]) else {
        return;
    };
    let (ours, theirs, same) = (bytes(61, 5000), bytes(62, 5000), bytes(63, 5000));
    let (main, feature) = lab.branch_out(
        &[("new.bin", Some(&theirs)), ("same.bin", Some(&same))],
        &[("new.bin", Some(&ours)), ("same.bin", Some(&same))],
    );
    lab.ok(&["branch", "merge", "feature"]);
    assert_eq!(lab.conflicts(), ["new.bin"]);
    assert_eq!(lab.read("new.bin").as_deref(), Some(&ours[..]));
    assert_eq!(lab.read("same.bin").as_deref(), Some(&same[..]));

    lab.ok(&["branch", "merge", "resolve", "theirs", "new.bin"]);
    lab.assert_resolved();
    assert_eq!(lab.read("new.bin").as_deref(), Some(&theirs[..]));
    lab.ok(&["commit", "merge feature"]);
    assert_eq!(lab.parents(), [main, feature]);
    assert_eq!(lab.changes(), Vec::<String>::new());
    lab.ok(&["push"]);
    assert_eq!(
        lab.fresh_clone_reads(&["new.bin", "same.bin"]),
        [Some(theirs), Some(same)]
    );
}

// Aborted with the conflict open, and aborted again after it was resolved to the other
// side: both times the revision, the files, the overlay and the status are what they were
// before the merge, and the merge can be made afresh.
fn an_aborted_merge_leaves_the_workspace_as_it_was(mode: Mode) {
    let Some((mut lab, [ours, theirs, added], heads)) = conflicting_branches(mode) else {
        return;
    };
    let as_it_was = |lab: &mut Lab| {
        lab.assert_no_merge();
        assert_eq!(lab.revision(), heads[0]);
        assert_eq!(lab.parents().len(), 1);
        assert_eq!(lab.read("asset.bin").as_deref(), Some(&ours[..]));
        assert_eq!(lab.read("feature/only.bin"), None);
        assert_eq!(lab.changes(), Vec::<String>::new());
    };

    lab.ok(&["branch", "merge", "abort"]);
    as_it_was(&mut lab);
    assert_eq!(lab.lazy.overlay_files(), ["asset.bin"]);

    lab.ok(&["branch", "merge", "feature"]);
    assert_eq!(lab.conflicts(), ["asset.bin"]);
    lab.ok(&["branch", "merge", "resolve", "theirs", "asset.bin"]);
    assert_eq!(lab.read("asset.bin").as_deref(), Some(&theirs[..]));
    lab.ok(&["branch", "merge", "abort"]);
    as_it_was(&mut lab);

    lab.ok(&["branch", "merge", "feature"]);
    lab.ok(&["branch", "merge", "resolve", "theirs", "asset.bin"]);
    finish_branch_merge(lab, &theirs, &added, heads);
}

// Neither side is taken: the file is written anew through the mount and marked resolved.
// The merge commits those bytes.
fn a_conflict_resolved_by_hand_commits_what_was_written(mode: Mode) {
    let Some((mut lab, [_ours, _theirs, added], heads)) = conflicting_branches(mode) else {
        return;
    };
    let by_hand = bytes(90, 123_456);
    lab.write("asset.bin", &by_hand);
    lab.ok(&["branch", "merge", "resolve", "asset.bin"]);
    finish_branch_merge(lab, &by_hand, &added, heads);
}

// A merge with the remote is staged, in conflict, and work goes on: a new file is written
// through the mount and the workspace is scanned, as GRID's hooks scan it. The merge that
// is then committed still has the remote and the local revision as its parents, in that
// order, and the new file is not in it: it is an uncommitted change, as it was.
fn a_change_made_while_a_merge_is_staged_stays_out_of_it(mode: Mode) {
    let Some((mut lab, [ours, _theirs], [local, remote])) = conflicting_sync(mode) else {
        return;
    };
    let note = bytes(91, 3000);
    lab.write("note.bin", &note);
    lab.ok(&["status", "--scan"]);
    assert_eq!(lab.conflicts(), ["shared.bin"]);

    lab.ok(&["branch", "merge", "resolve", "theirs", "shared.bin"]);
    lab.ok(&["commit", "merge the remote branch"]);
    assert_eq!(lab.parents(), [remote, local]);
    lab.assert_no_merge();
    assert_eq!(lab.changes(), ["A note.bin"]);
    assert_eq!(lab.read("note.bin").as_deref(), Some(&note[..]));
    assert_eq!(lab.read("shared.bin").as_deref(), Some(&ours[..]));
    lab.ok(&["push"]);
    assert_eq!(
        lab.fresh_clone_reads(&["shared.bin", "note.bin"]),
        [Some(ours), None]
    );
}

const SHOULDER: &str = "  <joint name=\"shoulder\" type=\"fixed\"/>";
const WRIST: &str = "  <joint name=\"wrist\" type=\"continuous\"/>";
const ELBOW_OURS: &str = "  <joint name=\"elbow\" type=\"prismatic\"/>";
const ELBOW_THEIRS: &str = "  <joint name=\"elbow\" type=\"fixed\"/>";

// GenRobo/GRID#3295: a robot description is text, and two people edit it. The local branch
// and the remote one changed different lines of it, and `sync` merges the two line by line,
// as a full checkout does: no conflict, no question. The merged file is an entry of the
// overlay and is committed by its content. Nothing else is fetched: not the file nobody
// changed.
fn a_text_file_edited_on_different_lines_merges_without_a_conflict(mode: Mode) {
    let cold = bytes(101, 3 << 20);
    let Some(mut lab) = Lab::seeded(
        mode,
        &[
            ("robot.urdf", &urdf(40, &[])),
            ("assets/cold.bin", &cold),
            ("other.bin", &bytes(100, 4096)),
        ],
    ) else {
        return;
    };
    let ours = urdf(40, &[(3, SHOULDER)]);
    let theirs = urdf(40, &[(30, WRIST)]);
    let merged = urdf(40, &[(3, SHOULDER), (30, WRIST)]);
    let (local, remote) = lab.diverge(&[("robot.urdf", &ours)], &[("robot.urdf", Some(&theirs))]);

    let kept = lab.kept_bytes();
    let sync = lab.ok(&["sync"]);
    assert!(
        sync.contains("merged line by line and written to the overlay: 1"),
        "{sync}"
    );
    assert!(!sync.contains("Files in conflict"), "{sync}");
    let fetched = lab.kept_bytes().saturating_sub(kept);
    assert!(
        fetched < MEBIBYTE,
        "the merge fetched {fetched} bytes: the three versions of the text file are a few \
         kilobytes, and the untouched file is 3 MiB"
    );

    let revision = lab.revision();
    assert_eq!(lab.parents(), [remote, local]);
    lab.assert_no_merge();
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&merged[..]));
    assert_eq!(lab.lazy.overlay_files(), ["robot.urdf"]);
    assert_eq!(
        fs::read(lab.lazy.overlay.join("robot.urdf")).expect("the overlay entry"),
        merged,
        "the merged file is what the overlay holds"
    );

    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), revision);
    assert_eq!(
        lab.fresh_clone_reads(&["robot.urdf", "assets/cold.bin"]),
        [Some(merged), Some(cold)]
    );
    assert!(lab.ok(&["status", "--scan"]).contains(CLEAN));
}

// The same line edited here and on the remote branch: `sync` stages the merge, with the file
// in conflict and marked. Between the markers `ours` is what this workspace committed,
// whichever parent it becomes; the sides of `resolve` are the parents of the merge, of
// which the remote revision is the first, so `mine` takes the remote file whole.
fn a_sync_marks_a_text_file_both_edited_on_the_same_line(mode: Mode) {
    let Some(mut lab) = Lab::seeded(
        mode,
        &[
            ("robot.urdf", &urdf(40, &[])),
            ("other.bin", &bytes(105, 4096)),
        ],
    ) else {
        return;
    };
    let ours = urdf(40, &[(3, SHOULDER), (10, ELBOW_OURS)]);
    let theirs = urdf(40, &[(10, ELBOW_THEIRS), (30, WRIST)]);
    let elbow = marked(ELBOW_OURS, &joint(10), ELBOW_THEIRS);
    let merged = urdf(40, &[(3, SHOULDER), (10, &elbow), (30, WRIST)]);
    let (local, remote) = lab.diverge(&[("robot.urdf", &ours)], &[("robot.urdf", Some(&theirs))]);

    let sync = lab.ok(&["sync"]);
    assert!(sync.contains("Files in conflict:\nrobot.urdf\n"), "{sync}");
    assert!(sync.contains("between conflict markers"), "{sync}");
    assert_eq!(lab.conflicts(), ["robot.urdf"]);
    assert_eq!(lab.revision(), local, "a merge in conflict records nothing");
    assert_eq!(
        String::from_utf8_lossy(&lab.read("robot.urdf").expect("the file in conflict")),
        String::from_utf8_lossy(&merged)
    );

    lab.ok(&["branch", "merge", "resolve", "mine", "robot.urdf"]);
    lab.assert_resolved();
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&theirs[..]));
    lab.ok(&["commit", "merge the remote branch"]);
    assert_eq!(lab.parents(), [remote, local]);
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&theirs[..]));
    lab.ok(&["push"]);
    assert_eq!(lab.fresh_clone_reads(&["robot.urdf"]), [Some(theirs)]);
}

/// Two branches that edited `robot.urdf`: the same line, differently, and each a line of its
/// own. Returns the lab on `main`; the file as `main` has it, as `feature` has it and as a
/// merge of the two leaves it; and the two heads, `main` first.
fn text_branches(mode: Mode) -> Option<(Lab, [Vec<u8>; 3], [String; 2])> {
    let mut lab = Lab::seeded(
        mode,
        &[
            ("robot.urdf", &urdf(40, &[])),
            ("other.bin", &bytes(110, 4096)),
        ],
    )?;
    let ours = urdf(40, &[(3, SHOULDER), (10, ELBOW_OURS)]);
    let theirs = urdf(40, &[(10, ELBOW_THEIRS), (30, WRIST)]);
    let elbow = marked(ELBOW_OURS, &joint(10), ELBOW_THEIRS);
    let merged = urdf(40, &[(3, SHOULDER), (10, &elbow), (30, WRIST)]);
    let (main, feature) = lab.branch_out(
        &[("robot.urdf", Some(&theirs))],
        &[("robot.urdf", Some(&ours))],
    );
    Some((lab, [ours, theirs, merged], [main, feature]))
}

/// [`text_branches`] with `lore branch merge feature` staged: the line both edited is in
/// conflict, and the file carries both versions of it between the markers a full checkout
/// writes, with the lines only one side edited already merged around them.
fn marked_text_merge(mode: Mode) -> Option<(Lab, [Vec<u8>; 3], [String; 2])> {
    let (mut lab, contents, heads) = text_branches(mode)?;
    let merge = lab.ok(&["branch", "merge", "feature"]);
    assert!(merge.contains("Files in conflict"), "{merge}");
    assert!(merge.contains("robot.urdf"), "{merge}");
    assert_eq!(lab.conflicts(), ["robot.urdf"]);
    assert_eq!(
        lab.revision(),
        heads[0],
        "a merge in conflict records nothing"
    );
    let read = lab.read("robot.urdf").expect("the file in conflict");
    assert_eq!(
        String::from_utf8_lossy(&read),
        String::from_utf8_lossy(&contents[2])
    );
    assert_eq!(read, contents[2]);
    assert_eq!(
        lab.lazy.overlay_files(),
        ["robot.urdf"],
        "the marked file, and no copy of either side beside it"
    );
    let commit = lab.refused(&["commit", "too early"]);
    assert!(
        commit.contains("robot.urdf is still in conflict"),
        "{commit}"
    );
    Some((lab, contents, heads))
}

/// Commit a merge of [`text_branches`] whose conflict is resolved, push it, and read it back
/// from a fresh clone: `robot.urdf` must be `expected` everywhere.
fn finish_text_merge(mut lab: Lab, expected: &[u8], [main, feature]: [String; 2]) {
    lab.assert_resolved();
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(expected));
    lab.ok(&["commit", "merge feature"]);
    let merged = lab.revision();
    assert_eq!(lab.parents(), [main, feature]);
    lab.assert_no_merge();
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(expected));
    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), merged);
    assert_eq!(
        lab.fresh_clone_reads(&["robot.urdf"]),
        [Some(expected.to_vec())]
    );
}

// The file is edited where it is marked, through the mount, and resolved as it then stands.
// While it still carries a marker it is not resolved, and cannot be committed.
fn a_text_file_edited_on_the_same_line_is_marked_and_resolved_by_hand(mode: Mode) {
    let Some((mut lab, [_ours, _theirs, marked], heads)) = marked_text_merge(mode) else {
        return;
    };
    let early = lab.run(&["branch", "merge", "resolve", "robot.urdf"]);
    assert_eq!(lab.conflicts(), ["robot.urdf"], "{}", text(&early));
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&marked[..]));

    let by_hand = urdf(
        40,
        &[
            (3, SHOULDER),
            (10, "  <joint name=\"elbow\" type=\"planar\"/>"),
            (30, WRIST),
        ],
    );
    lab.write("robot.urdf", &by_hand);
    lab.ok(&["branch", "merge", "resolve", "robot.urdf"]);
    finish_text_merge(lab, &by_hand, heads);
}

// One side taken whole, after the merge marked the file: the marked file goes from the
// overlay, and the file is that side's again, by its node.
fn a_marked_text_file_resolves_to_theirs(mode: Mode) {
    let Some((mut lab, [_ours, theirs, _marked], heads)) = marked_text_merge(mode) else {
        return;
    };
    lab.ok(&["branch", "merge", "resolve", "theirs", "robot.urdf"]);
    assert_eq!(
        lab.lazy.overlay_files(),
        Vec::<String>::new(),
        "the marked file would mask the side that was chosen"
    );
    finish_text_merge(lab, &theirs, heads);
}

fn a_marked_text_file_resolves_to_mine(mode: Mode) {
    let Some((mut lab, [ours, _theirs, _marked], heads)) = marked_text_merge(mode) else {
        return;
    };
    lab.ok(&["branch", "merge", "resolve", "mine", "robot.urdf"]);
    assert_eq!(
        lab.lazy.overlay_files(),
        Vec::<String>::new(),
        "the marked file would mask the side that was chosen"
    );
    finish_text_merge(lab, &ours, heads);
}

// A file that is no text is a conflict between two whole files, and is left for a side to
// be chosen without its content: of its three versions, 3 MiB each and none of them here
// yet, the merge reads the first 4 KiB of this side's, which is what tells a full checkout
// that the file is no text, and nothing more.
fn a_binary_both_sides_changed_is_left_in_conflict_without_its_content(mode: Mode) {
    let Some(mut lab) = Lab::seeded(
        mode,
        &[
            ("scan.bin", &bytes(150, 3 << 20)),
            ("other.bin", &bytes(153, 4096)),
        ],
    ) else {
        return;
    };
    let (ours, theirs) = (bytes(151, 3 << 20), bytes(152, 3 << 20));
    lab.author_ok(&["branch", "create", "feature"]);
    lab.author_ok(&["branch", "switch", "feature"]);
    lab.author_pushes(&[("scan.bin", Some(&theirs))], "feature");
    lab.author_ok(&["branch", "switch", "main"]);
    lab.author_pushes(&[("scan.bin", Some(&ours))], "main");
    lab.ok(&["sync"]);

    let kept = lab.kept_bytes();
    lab.ok(&["branch", "merge", "feature"]);
    assert_eq!(lab.conflicts(), ["scan.bin"]);
    let fetched = lab.kept_bytes().saturating_sub(kept);
    assert!(
        fetched < MEBIBYTE,
        "the merge fetched {fetched} bytes of a file it does not merge"
    );
    assert_eq!(lab.lazy.overlay_files(), Vec::<String>::new());

    lab.ok(&["branch", "merge", "resolve", "theirs", "scan.bin"]);
    lab.assert_resolved();
    lab.ok(&["commit", "merge feature"]);
    assert_eq!(lab.read("scan.bin").as_deref(), Some(&theirs[..]));
    assert_eq!(lab.changes(), Vec::<String>::new());
}

// Both branches made the same edit. There is nothing to merge in the file, and its content
// is not read for it.
fn a_text_file_both_sides_changed_identically_is_no_conflict(mode: Mode) {
    let Some(mut lab) = Lab::seeded(
        mode,
        &[
            ("robot.urdf", &urdf(40, &[])),
            ("other.bin", &bytes(120, 4096)),
        ],
    ) else {
        return;
    };
    let (same, added) = (urdf(40, &[(10, ELBOW_OURS)]), bytes(121, 5000));
    let (main, feature) = lab.branch_out(
        &[("robot.urdf", Some(&same)), ("feature.bin", Some(&added))],
        &[("robot.urdf", Some(&same))],
    );
    let merge = lab.ok(&["branch", "merge", "feature"]);
    assert!(!merge.contains("Files in conflict"), "{merge}");
    assert!(!merge.contains("merged line by line"), "{merge}");
    let merged = lab.revision();
    assert_eq!(lab.parents(), [main, feature]);
    lab.assert_no_merge();
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&same[..]));
    assert_eq!(lab.read("feature.bin").as_deref(), Some(&added[..]));
    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), merged);
    assert_eq!(
        lab.fresh_clone_reads(&["robot.urdf", "feature.bin"]),
        [Some(same), Some(added)]
    );
}

// A merge that merged one text file without a conflict and marked another is aborted: with
// both as the merge left them, and again after the marked one was edited and resolved. Both
// times the revision, the files and the status are what they were before the merge, and the
// merge can be made afresh.
fn an_aborted_text_merge_leaves_the_workspace_as_it_was(mode: Mode) {
    let Some(mut lab) = Lab::seeded(
        mode,
        &[
            ("clean.urdf", &urdf(40, &[])),
            ("marked.urdf", &urdf(40, &[])),
            ("other.bin", &bytes(130, 4096)),
        ],
    ) else {
        return;
    };
    let (clean_ours, clean_theirs) = (urdf(40, &[(3, SHOULDER)]), urdf(40, &[(30, WRIST)]));
    let clean_merged = urdf(40, &[(3, SHOULDER), (30, WRIST)]);
    let (marked_ours, marked_theirs) = (
        urdf(40, &[(10, ELBOW_OURS)]),
        urdf(40, &[(10, ELBOW_THEIRS)]),
    );
    let elbow = marked(ELBOW_OURS, &joint(10), ELBOW_THEIRS);
    let marked_merged = urdf(40, &[(10, &elbow)]);
    let (main, feature) = lab.branch_out(
        &[
            ("clean.urdf", Some(&clean_theirs)),
            ("marked.urdf", Some(&marked_theirs)),
        ],
        &[
            ("clean.urdf", Some(&clean_ours)),
            ("marked.urdf", Some(&marked_ours)),
        ],
    );
    let merge = |lab: &mut Lab| {
        lab.ok(&["branch", "merge", "feature"]);
        assert_eq!(lab.conflicts(), ["marked.urdf"]);
        assert_eq!(lab.read("clean.urdf").as_deref(), Some(&clean_merged[..]));
        assert_eq!(lab.read("marked.urdf").as_deref(), Some(&marked_merged[..]));
    };
    let as_it_was = |lab: &mut Lab| {
        lab.assert_no_merge();
        assert_eq!(lab.revision(), main);
        assert_eq!(lab.parents().len(), 1);
        assert_eq!(lab.read("clean.urdf").as_deref(), Some(&clean_ours[..]));
        assert_eq!(lab.read("marked.urdf").as_deref(), Some(&marked_ours[..]));
        assert_eq!(lab.changes(), Vec::<String>::new());
        for file in lab.lazy.overlay_files() {
            let held = fs::read(lab.lazy.overlay.join(&file)).expect("overlay entry");
            assert_eq!(
                lab.read(&file).as_deref(),
                Some(&held[..]),
                "{file} of the overlay is not what the merge wrote"
            );
        }
    };

    merge(&mut lab);
    lab.ok(&["branch", "merge", "abort"]);
    as_it_was(&mut lab);

    merge(&mut lab);
    lab.write("marked.urdf", &urdf(40, &[(10, WRIST)]));
    lab.ok(&["branch", "merge", "resolve", "marked.urdf"]);
    lab.assert_resolved();
    lab.ok(&["branch", "merge", "abort"]);
    as_it_was(&mut lab);

    merge(&mut lab);
    lab.ok(&["branch", "merge", "resolve", "theirs", "marked.urdf"]);
    lab.assert_resolved();
    lab.ok(&["commit", "merge feature"]);
    assert_eq!(lab.parents(), [main, feature]);
    assert_eq!(lab.changes(), Vec::<String>::new());
    lab.ok(&["push"]);
    assert_eq!(
        lab.fresh_clone_reads(&["clean.urdf", "marked.urdf"]),
        [Some(clean_merged), Some(marked_theirs)]
    );
}

/// One file of the comparison with a full checkout: what the revision the two branches
/// share holds at the path, what `main` holds and what `feature` holds. `None` is no file.
struct Case {
    path: &'static str,
    base: Option<Vec<u8>>,
    ours: Option<Vec<u8>>,
    theirs: Option<Vec<u8>>,
}

/// `count` lines `value_N: N`, each ended by `ending`, the given ones replaced.
fn values(count: usize, ending: &str, edits: &[(usize, &str)]) -> Vec<u8> {
    let mut text = String::new();
    for line in 1..=count {
        match edits.iter().find(|(at, _)| *at == line) {
            Some((_, replacement)) => text.push_str(replacement),
            None => text.push_str(&format!("value_{line}: {line}")),
        }
        text.push_str(ending);
    }
    text.into_bytes()
}

/// Every way two branches can have changed one file that a merge treats differently.
fn merge_cases() -> Vec<Case> {
    let case = |path, base: Option<Vec<u8>>, ours: Option<Vec<u8>>, theirs: Option<Vec<u8>>| Case {
        path,
        base,
        ours,
        theirs,
    };
    let robot = |edits: &[(usize, &str)]| Some(urdf(40, edits));
    let with = |head: &[u8], rest: Vec<u8>| Some([head, &rest[..]].concat());
    let png = b"\x89PNG\r\n\x1a\n";
    // Text for more than the 4 KiB that decide whether a file is text, then bytes that are
    // no text at all.
    let late = |edits: &[(usize, &str)]| {
        with(
            &values(300, "\n", edits),
            vec![0xFF, 0xFE, 0x00, 0xC0, b'\n'],
        )
    };
    // A character of three bytes that starts on the last of those 4 KiB.
    let straddling = |first: &str, last: &str| {
        let mut text = format!("{first}\n");
        while text.len() < 4095 - 17 {
            text.push_str("filler filler ok\n");
        }
        text.push_str(&"x".repeat(4095 - text.len()));
        text.push_str("\u{20ac}\n");
        text.push_str(&String::from_utf8_lossy(&values(20, "\n", &[])));
        text.push_str(last);
        text.push('\n');
        Some(text.into_bytes())
    };
    let script = |edits: &[(usize, &str)]| with(b"#!/bin/sh\n", values(20, "\n", edits));
    vec![
        case(
            "different-lines.urdf",
            robot(&[]),
            robot(&[(3, SHOULDER)]),
            robot(&[(30, WRIST)]),
        ),
        case(
            "same-line.urdf",
            robot(&[]),
            robot(&[(10, ELBOW_OURS)]),
            robot(&[(10, ELBOW_THEIRS)]),
        ),
        case(
            "same-line-and-others.urdf",
            robot(&[]),
            robot(&[(3, SHOULDER), (10, ELBOW_OURS)]),
            robot(&[(10, ELBOW_THEIRS), (30, WRIST)]),
        ),
        case(
            "adjacent-lines.urdf",
            robot(&[]),
            robot(&[(10, ELBOW_OURS)]),
            robot(&[(11, WRIST)]),
        ),
        case(
            "identical-change.urdf",
            robot(&[]),
            robot(&[(10, ELBOW_OURS)]),
            robot(&[(10, ELBOW_OURS)]),
        ),
        case(
            "one-side-has-more.urdf",
            robot(&[]),
            robot(&[(3, SHOULDER), (10, ELBOW_OURS)]),
            robot(&[(10, ELBOW_OURS)]),
        ),
        case(
            "added-on-both.yaml",
            None,
            Some(b"a: 1\nb: 2\n".to_vec()),
            Some(b"a: 1\nc: 3\n".to_vec()),
        ),
        case(
            "added-the-same.yaml",
            None,
            Some(b"a: 1\nb: 2\n".to_vec()),
            Some(b"a: 1\nb: 2\n".to_vec()),
        ),
        case("deleted-here.urdf", robot(&[]), None, robot(&[(30, WRIST)])),
        case(
            "deleted-there.urdf",
            robot(&[]),
            robot(&[(3, SHOULDER)]),
            None,
        ),
        case(
            "crlf.usda",
            Some(values(40, "\r\n", &[])),
            Some(values(40, "\r\n", &[(3, "ours: 3")])),
            Some(values(40, "\r\n", &[(30, "theirs: 30")])),
        ),
        case(
            "no-final-newline.yaml",
            Some(
                b"a: 1\nb: 2\nc: 3\n\
                  d: 4\ne: 5\nf: 6\ng: 7"
                    .to_vec(),
            ),
            Some(
                b"a: ours\nb: 2\nc: 3\n\
                  d: 4\ne: 5\nf: 6\ng: 7"
                    .to_vec(),
            ),
            Some(
                b"a: 1\nb: 2\nc: 3\n\
                  d: 4\ne: 5\nf: 6\ng: theirs"
                    .to_vec(),
            ),
        ),
        case(
            "binary.bin",
            Some(bytes(140, 5000)),
            Some(bytes(141, 5000)),
            Some(bytes(142, 5000)),
        ),
        case(
            "png-header.txt",
            with(png, urdf(40, &[])),
            with(png, urdf(40, &[(3, SHOULDER)])),
            with(png, urdf(40, &[(30, WRIST)])),
        ),
        case(
            "empty-here.txt",
            robot(&[]),
            Some(Vec::new()),
            robot(&[(30, WRIST)]),
        ),
        case(
            "empty-base.txt",
            Some(Vec::new()),
            Some(b"a: 1\n".to_vec()),
            Some(b"b: 2\n".to_vec()),
        ),
        case(
            "late-binary.txt",
            late(&[]),
            late(&[(3, "ours: 3")]),
            late(&[(250, "theirs: 250")]),
        ),
        case(
            "character-on-the-boundary.txt",
            straddling("first", "last"),
            straddling("first of ours", "last"),
            straddling("first", "last of theirs"),
        ),
        case(
            "script.sh",
            script(&[]),
            script(&[(2, "echo ours")]),
            script(&[(18, "echo theirs")]),
        ),
        case(
            "theirs-binary.dat",
            robot(&[]),
            robot(&[(3, SHOULDER)]),
            Some(bytes(143, 2000)),
        ),
        case(
            "ours-binary.dat",
            robot(&[]),
            Some(bytes(144, 2000)),
            robot(&[(30, WRIST)]),
        ),
    ]
}

/// Whether the file is executable; `None` where there is none.
fn executable(path: &Path) -> Option<bool> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = fs::metadata(path).ok()?;
    Some(metadata.permissions().mode() & 0o100 != 0)
}

// The same two branches are merged in a full checkout and in the lazy workspace. After the
// merge, and again after every conflict was resolved to `theirs` and the merge committed,
// each file reads the same in both, byte for byte, and the same files are in conflict. What
// the lazy workspace then pushes is, in a fresh full checkout, what the full checkout that
// merged has on disk, executable files included.
//
// One difference is pinned here: beside a file it leaves in conflict a full checkout writes
// the versions it merged (`~mine`, `~theirs`, `~base`), and a lazy workspace writes none.
fn a_lazy_merge_gives_what_a_full_checkout_gives(mode: Mode) {
    use std::os::unix::fs::PermissionsExt;

    let cases = merge_cases();
    let seed: Vec<(&str, &[u8])> = cases
        .iter()
        .filter(|case| case.path != "script.sh")
        .filter_map(|case| Some((case.path, case.base.as_deref()?)))
        .collect();
    let Some(mut lab) = Lab::seeded(mode, &seed) else {
        return;
    };
    // The script is executable before the branches part.
    let script = lab.author.join("script.sh");
    let content = cases.iter().find(|case| case.path == "script.sh");
    let content = content.and_then(|case| case.base.as_deref()).expect("case");
    fs::write(&script, content).expect("write the script");
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod");
    lab.author_pushes(&[], "an executable script");
    assert_eq!(executable(&script), Some(true));

    fn side(
        cases: &[Case],
        side: fn(&Case) -> &Option<Vec<u8>>,
    ) -> Vec<(&'static str, Option<&[u8]>)> {
        cases
            .iter()
            .filter(|case| *side(case) != case.base)
            .map(|case| (case.path, side(case).as_deref()))
            .collect()
    }
    lab.author_ok(&["branch", "create", "feature"]);
    lab.author_ok(&["branch", "switch", "feature"]);
    lab.author_pushes(&side(&cases, |case| &case.theirs), "feature");
    lab.author_ok(&["branch", "switch", "main"]);
    lab.author_pushes(&side(&cases, |case| &case.ours), "main");

    let on_disk = |lab: &Lab| -> Vec<Option<Vec<u8>>> {
        cases
            .iter()
            .map(|case| fs::read(lab.author.join(case.path)).ok())
            .collect()
    };
    let through_the_mount = |lab: &mut Lab| -> Vec<Option<Vec<u8>>> {
        cases.iter().map(|case| lab.read(case.path)).collect()
    };
    let same = |lazy: &[Option<Vec<u8>>], full: &[Option<Vec<u8>>], when: &str| {
        for (case, (lazy, full)) in cases.iter().zip(lazy.iter().zip(full)) {
            let path = case.path;
            assert_eq!(
                lazy.as_deref().map(String::from_utf8_lossy),
                full.as_deref().map(String::from_utf8_lossy),
                "{path} {when}: the lazy workspace (left) and the full checkout (right)"
            );
            assert_eq!(lazy, full, "{path} {when}, byte for byte");
        }
    };

    // The full checkout merges.
    lab.author_ok(&["branch", "merge", "feature"]);
    let full_conflicts = conflicts_in(&lab.author_ok(&["status"]));
    let full_merged = on_disk(&lab);

    // The lazy workspace merges the same two revisions.
    lab.ok(&["sync"]);
    lab.ok(&["branch", "merge", "feature"]);
    let lazy_conflicts = lab.conflicts();
    let lazy_merged = through_the_mount(&mut lab);

    same(&lazy_merged, &full_merged, "after the merge");
    assert_eq!(lazy_conflicts, full_conflicts);
    // The cases are what their names say: these are in conflict, the others merged.
    assert_eq!(
        full_conflicts,
        [
            "added-on-both.yaml",
            "adjacent-lines.urdf",
            "binary.bin",
            "deleted-here.urdf",
            "deleted-there.urdf",
            "empty-base.txt",
            "empty-here.txt",
            "ours-binary.dat",
            "png-header.txt",
            "same-line-and-others.urdf",
            "same-line.urdf",
            "theirs-binary.dat",
        ]
    );
    let content = |path: &str| {
        let index = cases
            .iter()
            .position(|case| case.path == path)
            .expect("case");
        String::from_utf8_lossy(lazy_merged[index].as_deref().unwrap_or_default()).into_owned()
    };
    assert!(content("same-line.urdf").contains("<<<<<<< ours\n"));
    assert!(!content("different-lines.urdf").contains("<<<<<<<"));
    assert!(content("different-lines.urdf").contains(SHOULDER));
    assert!(content("different-lines.urdf").contains(WRIST));
    assert!(content("late-binary.txt").contains('\u{fffd}'));

    // What a full checkout writes beside a file in conflict, a lazy workspace does not.
    let beside = |files: Vec<String>| -> Vec<String> {
        files
            .into_iter()
            .filter(|name| name.contains('~'))
            .collect()
    };
    let full_beside = beside(
        fs::read_dir(&lab.author)
            .expect("list the checkout")
            .flatten()
            .filter_map(|entry| entry.file_name().into_string().ok())
            .collect(),
    );
    assert!(
        full_beside.contains(&"same-line.urdf~theirs".to_owned()),
        "{full_beside:?}"
    );
    assert_eq!(beside(lab.lazy.overlay_files()), Vec::<String>::new());
    assert_eq!(lab.read("same-line.urdf~theirs"), None);

    // Every conflict is resolved to the same side in both, and both commit.
    let mut resolve = vec!["branch", "merge", "resolve", "theirs"];
    resolve.extend(full_conflicts.iter().map(String::as_str));
    lab.author_ok(&resolve);
    lab.author_ok(&["commit", "merge feature"]);
    lab.ok(&resolve);
    lab.assert_resolved();
    lab.ok(&["commit", "merge feature"]);
    let full_committed = on_disk(&lab);
    same(
        &through_the_mount(&mut lab),
        &full_committed,
        "after the commit",
    );
    assert_eq!(lab.changes(), Vec::<String>::new());

    // What the lazy workspace committed, as a full checkout of it has it.
    lab.ok(&["push"]);
    let clone = lab.base.join("full-clone");
    let output = lore(&lab.base, &lab.base)
        .args(["clone", &lab.url])
        .arg(&clone)
        .output()
        .expect("run lore clone");
    assert!(output.status.success(), "lore clone:\n{}", text(&output));
    for (case, full) in cases.iter().zip(&full_committed) {
        let path = case.path;
        assert_eq!(
            fs::read(clone.join(path)).ok(),
            *full,
            "{path} as the lazy workspace pushed it"
        );
        assert_eq!(
            executable(&clone.join(path)),
            executable(&lab.author.join(path)),
            "{path}: executable"
        );
    }
    assert_eq!(executable(&clone.join("script.sh")), Some(true));
}

// A file that is open through the mount while a merge would change what it reads: the
// merge is refused, naming it, and nothing has changed. A file the merge leaves alone stays
// open and reads on across it.
#[test]
fn a_merge_is_refused_while_a_file_it_changes_is_open() {
    let (changed, kept) = (bytes(71, 4096), bytes(72, 8192));
    let Some(mut lab) = Lab::seeded(
        Mode::Live,
        &[
            ("local.bin", &bytes(70, 4096)),
            ("changed.bin", &changed),
            ("kept.bin", &kept),
        ],
    ) else {
        return;
    };
    let incoming = bytes(73, 5000);
    let (local, remote) = lab.diverge(
        &[("local.bin", &bytes(74, 4096))],
        &[("changed.bin", Some(&incoming))],
    );

    let mut reader = fs::File::open(lab.lazy.view.join("kept.bin")).expect("open");
    let mut first = [0u8; 16];
    reader.read_exact(&mut first).expect("read");
    let blocking = fs::File::open(lab.lazy.view.join("changed.bin")).expect("open");
    let refusal = lab.refused(&["sync"]);
    assert!(
        refusal.contains("Files open through the mount would change with the merge: changed.bin"),
        "{refusal}"
    );
    assert!(!refusal.contains("kept.bin"), "{refusal}");
    assert!(refusal.contains("Nothing was changed"), "{refusal}");
    assert_eq!(lab.revision(), local);
    lab.assert_no_merge();
    assert_eq!(lab.read("changed.bin").as_deref(), Some(&changed[..]));
    drop(blocking);

    lab.ok(&["sync"]);
    assert_eq!(lab.parents(), [remote, local]);
    assert_eq!(lab.read("changed.bin").as_deref(), Some(&incoming[..]));
    let mut rest = Vec::new();
    #[allow(clippy::verbose_file_reads)] // the rest of a handle opened before the merge
    reader
        .read_to_end(&mut rest)
        .expect("read on across the merge");
    assert_eq!(rest, &kept[16..]);
}

// Resolving a conflict to one side changes what the file reads as, and so does aborting
// the merge afterwards: each is refused while the file is open, names it and changes
// nothing.
#[test]
fn a_conflict_is_not_resolved_under_an_open_file() {
    let Some((mut lab, [ours, theirs, added], heads)) = conflicting_branches(Mode::Live) else {
        return;
    };
    let open = fs::File::open(lab.lazy.view.join("asset.bin")).expect("open");
    let refusal = lab.refused(&["branch", "merge", "resolve", "theirs", "asset.bin"]);
    assert!(
        refusal.contains("Files open through the mount would change")
            && refusal.contains("asset.bin"),
        "{refusal}"
    );
    assert!(refusal.contains("Nothing was changed"), "{refusal}");
    assert_eq!(lab.conflicts(), ["asset.bin"]);
    assert_eq!(lab.lazy.overlay_files(), ["asset.bin"]);
    drop(open);
    assert_eq!(lab.read("asset.bin").as_deref(), Some(&ours[..]));

    lab.ok(&["branch", "merge", "resolve", "theirs", "asset.bin"]);
    let open = fs::File::open(lab.lazy.view.join("asset.bin")).expect("open");
    let refusal = lab.refused(&["branch", "merge", "abort"]);
    assert!(
        refusal.contains("Files open through the mount would change when the merge is aborted")
            && refusal.contains("asset.bin"),
        "{refusal}"
    );
    lab.assert_resolved();
    drop(open);
    assert_eq!(lab.read("asset.bin").as_deref(), Some(&theirs[..]));
    finish_branch_merge(lab, &theirs, &added, heads);
}

// A read-only mount reports and records nothing: it refuses a merge and every step of one.
#[test]
fn a_read_only_mount_refuses_to_merge() {
    let Some(mut lab) = Lab::seeded(Mode::Live, &[("asset.bin", &bytes(80, 4096))]) else {
        return;
    };
    lab.ok(&["branch", "create", "feature"]);
    lab.lazy.unmount();
    let log = fs::File::create(lab.base.join("read-only.log")).expect("provider log");
    let provider = lore(&lab.base, &lab.lazy.repository)
        .arg("mount")
        .arg(&lab.lazy.view)
        .arg("--backing")
        .arg(&lab.lazy.overlay)
        .arg("--read-only")
        .stdin(Stdio::null())
        .stdout(log.try_clone().expect("provider log"))
        .stderr(log)
        .spawn()
        .expect("spawn lore mount");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !is_mounted(&lab.lazy.view) {
        assert!(
            Instant::now() < deadline,
            "the read-only mount did not come up"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    lab.lazy.provider = Some(provider);
    fs::read_dir(&lab.lazy.view).expect("list the mount");

    for command in [
        &["branch", "merge", "feature"][..],
        &["branch", "merge", "abort"],
        &["branch", "merge", "resolve", "theirs", "asset.bin"],
        &["branch", "merge", "resolve", "asset.bin"],
        &["sync"],
    ] {
        let refusal = lab.refused(command);
        assert!(
            refusal.contains("mounted read-only"),
            "{command:?}: {refusal}"
        );
    }
}

// GenRobo/GRID dogfood on build 89aeea662217: `cd <ws>.repo && lore branch merge resolve
// theirs a.bin` on an unmounted lazy workspace exited 0, printed nothing and resolved
// nothing; the commit then failed on the conflict. The path was taken for one inside the
// mountpoint `<ws>`, whose name the repository directory's starts with, and so for a file
// the merge does not have. A path typed from the repository directory, or as the file is
// seen under the mountpoint, names the workspace file; and a path that names nothing of the
// merge fails the command, saying so, instead of being passed over.
fn a_path_typed_from_the_repository_directory_names_the_workspace_file(mode: Mode, suffix: &str) {
    let Some(mut lab) = Lab::seeded_beside(
        mode,
        &[
            ("a.bin", &bytes(160, 4096)),
            ("dir/deep.bin", &bytes(161, 4096)),
            ("other.bin", &bytes(162, 4096)),
        ],
        Some(suffix),
    ) else {
        return;
    };
    assert!(
        lab.lazy
            .repository
            .to_str()
            .expect("utf-8")
            .starts_with(lab.lazy.view.to_str().expect("utf-8")),
        "the layout under test: the repository's name starts with the mountpoint's"
    );
    let (ours, theirs) = (bytes(163, 5000), bytes(164, 5000));
    let (deep_ours, deep_theirs) = (bytes(165, 5000), bytes(166, 5000));
    let (main, feature) = lab.branch_out(
        &[
            ("a.bin", Some(&theirs)),
            ("dir/deep.bin", Some(&deep_theirs)),
        ],
        &[("a.bin", Some(&ours)), ("dir/deep.bin", Some(&deep_ours))],
    );
    lab.ok(&["branch", "merge", "feature"]);
    assert_eq!(lab.conflicts(), ["a.bin", "dir/deep.bin"]);

    // Nothing of the merge is named: each form of the command fails and says which path.
    for command in [
        &["branch", "merge", "resolve", "theirs"][..],
        &["branch", "merge", "resolve", "mine"],
        &["branch", "merge", "resolve"],
        &["branch", "merge", "unresolve"],
    ] {
        for path in ["nothing.bin", "other.bin"] {
            let refusal = lab.refused(&[command, &[path]].concat());
            assert!(refusal.contains(path), "{command:?} {path}: {refusal}");
            assert!(
                refusal.contains("Nothing was changed"),
                "{command:?} {path}: {refusal}"
            );
        }
    }
    let elsewhere = lab.base.join("elsewhere.bin");
    let refusal = lab.refused(&[
        "branch",
        "merge",
        "resolve",
        "theirs",
        elsewhere.to_str().expect("utf-8"),
    ]);
    assert!(refusal.contains("elsewhere.bin"), "{refusal}");
    assert_eq!(lab.conflicts(), ["a.bin", "dir/deep.bin"]);

    // As the dogfood run typed it: relative, from the repository directory.
    lab.ok(&["branch", "merge", "resolve", "theirs", "a.bin"]);
    assert_eq!(lab.conflicts(), ["dir/deep.bin"]);
    assert_eq!(lab.read("a.bin").as_deref(), Some(&theirs[..]));
    // As the file is seen: under the mountpoint.
    let seen = lab.lazy.view.join("dir/deep.bin");
    lab.ok(&[
        "branch",
        "merge",
        "resolve",
        "mine",
        seen.to_str().expect("utf-8"),
    ]);
    lab.assert_resolved();
    // Unresolved and resolved again as it stands, each by the relative path.
    lab.ok(&["branch", "merge", "unresolve", "dir/deep.bin"]);
    assert_eq!(lab.conflicts(), ["dir/deep.bin"]);
    lab.ok(&["branch", "merge", "resolve", "dir/deep.bin"]);
    lab.assert_resolved();

    lab.ok(&["commit", "merge feature"]);
    let merged = lab.revision();
    assert_eq!(lab.parents(), [main, feature]);
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.read("a.bin").as_deref(), Some(&theirs[..]));
    assert_eq!(lab.read("dir/deep.bin").as_deref(), Some(&deep_ours[..]));
    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), merged);
    assert_eq!(
        lab.fresh_clone_reads(&["a.bin", "dir/deep.bin"]),
        [Some(theirs), Some(deep_ours)]
    );
}

fn a_path_typed_from_a_repository_named_ws_dot_repo_names_the_workspace_file(mode: Mode) {
    a_path_typed_from_the_repository_directory_names_the_workspace_file(mode, ".repo");
}

fn a_path_typed_from_a_repository_named_ws_dash_repo_names_the_workspace_file(mode: Mode) {
    a_path_typed_from_the_repository_directory_names_the_workspace_file(mode, "-repo");
}

/// A local commit that changed `dropped.bin`, a remote one that changed `remote.bin`, and
/// `edited.bin` edited and not committed. Returns the lab, what the three files hold at the
/// remote head, the uncommitted edit, and the local and the remote revision.
fn diverged_with_an_edit(mode: Mode) -> Option<(Lab, [Vec<u8>; 3], Vec<u8>, [String; 2])> {
    let (dropped, edited) = (bytes(170, 4096), bytes(171, 4096));
    let mut lab = Lab::seeded(
        mode,
        &[
            ("dropped.bin", &dropped),
            ("remote.bin", &bytes(172, 4096)),
            ("edited.bin", &edited),
        ],
    )?;
    let (incoming, edit) = (bytes(173, 5000), bytes(174, 3000));
    let (local, remote) = lab.diverge(
        &[("dropped.bin", &bytes(175, 5000))],
        &[("remote.bin", Some(&incoming))],
    );
    lab.write("edited.bin", &edit);
    assert_eq!(lab.changes(), ["M edited.bin"]);
    Some((lab, [dropped, incoming, edited], edit, [local, remote]))
}

// GenRobo/GRID#3295, matrix row VFS13, second half: the local commit is given up and the
// branch follows the remote. `lore branch reset <remote head>` moves the workspace there by
// the rules of any move: a local change the move collides with refuses it, named, and one it
// does not touch stays. `lore sync --reset --force` then discards what is not committed.
// After both, every file reads as the remote head has it and nothing is reported changed.
fn a_diverged_branch_is_reset_to_the_remote_head_and_its_local_changes_dropped(mode: Mode) {
    let Some((mut lab, [dropped, incoming, edited], edit, [local, remote])) =
        diverged_with_an_edit(mode)
    else {
        return;
    };
    // An edit of the file the remote changed stands in the way of the move, without --force.
    let collision = bytes(176, 2000);
    lab.write("remote.bin", &collision);
    let refusal = lab.refused(&["branch", "reset", &remote]);
    assert!(refusal.contains("remote.bin"), "{refusal}");
    assert!(!refusal.contains("edited.bin"), "{refusal}");
    assert!(refusal.contains("Nothing was changed"), "{refusal}");
    assert_eq!(lab.revision(), local);
    assert_eq!(lab.read("remote.bin").as_deref(), Some(&collision[..]));
    // Written back as the revision has it, the file is no local change any more.
    lab.write("remote.bin", &bytes(172, 4096));

    lab.ok(&["branch", "reset", &remote]);
    assert_eq!(lab.revision(), remote);
    assert_eq!(lab.read("dropped.bin").as_deref(), Some(&dropped[..]));
    assert_eq!(lab.read("remote.bin").as_deref(), Some(&incoming[..]));
    assert_eq!(
        lab.read("edited.bin").as_deref(),
        Some(&edit[..]),
        "an edit the move does not touch is kept"
    );

    lab.ok(&["sync", "--reset", "--force"]);
    assert_eq!(lab.revision(), remote);
    assert_eq!(lab.read("dropped.bin").as_deref(), Some(&dropped[..]));
    assert_eq!(lab.read("remote.bin").as_deref(), Some(&incoming[..]));
    assert_eq!(lab.read("edited.bin").as_deref(), Some(&edited[..]));
    assert_eq!(lab.changes(), Vec::<String>::new());
    assert_eq!(lab.lazy.overlay_files(), Vec::<String>::new());
    assert!(lab.ok(&["status", "--scan"]).contains(CLEAN));
    assert_eq!(lab.remote_head("main"), remote);
}

// Through the live mount each of the two is a move, and takes its rules: a file it would
// change or discard that is open fails it, named, with nothing changed. `--force` is taken
// with `sync` and with nothing else.
#[test]
fn a_reset_to_the_remote_head_is_refused_while_a_file_it_changes_is_open() {
    let Some((mut lab, [dropped, _incoming, edited], edit, [local, remote])) =
        diverged_with_an_edit(Mode::Live)
    else {
        return;
    };
    let refusal = lab.refused(&["--force", "branch", "reset", &remote]);
    assert!(
        refusal.contains("--force is not supported through a mounted workspace"),
        "{refusal}"
    );

    let open = fs::File::open(lab.lazy.view.join("dropped.bin")).expect("open");
    let refusal = lab.refused(&["branch", "reset", &remote]);
    assert!(
        refusal.contains("Files open through the mount would change")
            && refusal.contains("dropped.bin"),
        "{refusal}"
    );
    assert!(refusal.contains("Nothing was changed"), "{refusal}");
    assert_eq!(lab.revision(), local);
    drop(open);
    lab.ok(&["branch", "reset", &remote]);
    assert_eq!(lab.revision(), remote);
    assert_eq!(lab.read("dropped.bin").as_deref(), Some(&dropped[..]));

    let open = fs::File::open(lab.lazy.view.join("edited.bin")).expect("open");
    let refusal = lab.refused(&["sync", "--reset", "--force"]);
    assert!(
        refusal.contains("Files open through the mount would change")
            && refusal.contains("edited.bin"),
        "{refusal}"
    );
    drop(open);
    assert_eq!(lab.read("edited.bin").as_deref(), Some(&edit[..]));
    assert_eq!(lab.changes(), ["M edited.bin"]);

    lab.ok(&["sync", "--reset", "--force"]);
    assert_eq!(lab.read("edited.bin").as_deref(), Some(&edited[..]));
    assert_eq!(lab.changes(), Vec::<String>::new());
}

// A file both sides edited is rewritten by the merge that merges it line by line, and put
// back by the abort of that merge: each is refused while the file is open through the
// mount, names it and changes nothing.
#[test]
fn a_text_merge_is_refused_while_the_file_it_rewrites_is_open() {
    let Some((mut lab, [ours, _theirs, marked], [main, _feature])) = text_branches(Mode::Live)
    else {
        return;
    };
    let open = fs::File::open(lab.lazy.view.join("robot.urdf")).expect("open");
    let refusal = lab.refused(&["branch", "merge", "feature"]);
    assert!(
        refusal.contains("Files open through the mount would change with the merge: robot.urdf"),
        "{refusal}"
    );
    assert!(refusal.contains("Nothing was changed"), "{refusal}");
    lab.assert_no_merge();
    assert_eq!(lab.revision(), main);
    assert_eq!(lab.changes(), Vec::<String>::new());
    drop(open);
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&ours[..]));

    lab.ok(&["branch", "merge", "feature"]);
    assert_eq!(lab.conflicts(), ["robot.urdf"]);
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&marked[..]));
    let open = fs::File::open(lab.lazy.view.join("robot.urdf")).expect("open");
    let refusal = lab.refused(&["branch", "merge", "abort"]);
    assert!(
        refusal.contains("Files open through the mount would change when the merge is aborted")
            && refusal.contains("robot.urdf"),
        "{refusal}"
    );
    assert_eq!(lab.conflicts(), ["robot.urdf"]);
    drop(open);
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&marked[..]));

    lab.ok(&["branch", "merge", "abort"]);
    lab.assert_no_merge();
    assert_eq!(lab.read("robot.urdf").as_deref(), Some(&ours[..]));
    assert_eq!(lab.changes(), Vec::<String>::new());
}
