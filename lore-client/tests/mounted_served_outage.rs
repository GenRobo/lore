// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(all(target_os = "linux", feature = "vfs"))]
// The CLI's own output macros are the CLI's; a test says on stderr why it was skipped, and
// what it measured.
#![allow(clippy::disallowed_macros)]

//! The commands a live mount serves, through an outage of the server and after it: a bare
//! clone whose files are served by `lore mount` over FUSE, and the commands of other
//! processes that the process serving the mount runs for them.
//!
//! A command that must ask the server fails with the cause, within the time the mount gives
//! the question, the first time it is asked of a server that is away and every time after:
//! it does not wait for the reconnect attempts of a transfer. A merge, a sync that would
//! merge, a reset to the server's head and a forced sync change nothing when they fail:
//! the workspace reads, and reports, what it did before. Once the server is back on the same
//! address and store, the same mount serves each of them.
//!
//! Everything is the real CLI, in separate processes, against a real `loreserver` that each
//! test starts for itself on a loopback port, kills, and starts again. The server is found
//! next to the CLI under test, or where `LORESERVER` says; build it with `cargo build -p
//! lore-server --bin loreserver`. Skipped when FUSE is unavailable (no `/dev/fuse` or no
//! `fusermount3`).
//!
//! The mount under test runs with `LORE_MOUNT_ASK_TIMEOUT_SECS` and
//! `LORE_MOUNT_READ_TIMEOUT_SECS` set low, so that a question and a read fail in seconds. It
//! makes the reconnect attempts of any Lore process, minutes of them, except in the one test
//! that waits for a transfer to spend them.

use std::collections::BTreeMap;
use std::fs;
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
/// What a command fails with when the server cannot be reached.
const DISCONNECTED: &str = "Disconnected from server";
/// The exit code of a command that failed for want of a connection.
const CONNECTION: i32 = 6;
/// The time the mount under test gives a question of a command it serves
/// (`LORE_MOUNT_ASK_TIMEOUT_SECS`).
const ASK_TIMEOUT: Duration = Duration::from_secs(10);
/// The read timeout the mount under test runs with (`LORE_MOUNT_READ_TIMEOUT_SECS`).
const READ_TIMEOUT: Duration = Duration::from_secs(6);
/// The reconnect attempts of a mount whose test waits for a transfer to spend them
/// (`LORE_RECONNECT_MAX_ATTEMPTS`). Every other mount here makes the ten attempts of any
/// Lore process, which take minutes: a question that waited for those would fail its test.
const RECONNECT_ATTEMPTS: u32 = 2;
/// How long a transfer of a mount with [`RECONNECT_ATTEMPTS`] waits for a server that is
/// away before it gives its connection up, at most: the idle timeout of the QUIC transport,
/// then waits of 1 s and 2 s around three handshakes of up to 5 s.
const ATTEMPTS_SPENT_WITHIN: Duration = Duration::from_secs(30 + 1 + 2 + 3 * 5);
/// What a measured time may exceed its bound by, on a machine busy with every other test.
const SLACK: Duration = Duration::from_secs(3);
/// How long a `lore mount` process may take to exit once its mountpoint is unmounted.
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
            "these tests stop and start a real server: build it with `cargo build -p \
             lore-server --bin loreserver` (looked beside {LORE} and in the release and debug \
             profiles), or set LORESERVER"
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

/// Content no two calls with different seeds share, and that nothing takes for text.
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

/// A robot description with one joint on each of `lines` lines, the given ones (counted from
/// one, after the opening tag) replaced: a text file that two people edit.
fn urdf(lines: usize, edits: &[(usize, &str)]) -> Vec<u8> {
    let mut text = String::from("<robot name=\"arm\">\n");
    for line in 1..=lines {
        match edits.iter().find(|(at, _)| *at == line) {
            Some((_, replacement)) => text.push_str(replacement),
            None => text.push_str(&format!(
                "  <joint name=\"joint_{line}\" type=\"revolute\"/>"
            )),
        }
        text.push('\n');
    }
    text.push_str("</robot>\n");
    text.into_bytes()
}

/// Held while a server picks its ports and until it listens on them, so that two servers of
/// this process never pick the same ones.
static PORTS: Mutex<()> = Mutex::new(());

/// A `loreserver` with its stores in a directory of its own, without authentication: it
/// listens on the loopback interface only. It can be killed and started again on the same
/// ports and stores.
struct Server {
    process: Option<Child>,
    base: PathBuf,
    port: u16,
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
            let mut server = Self {
                process: None,
                base: base.to_owned(),
                port,
                address: format!("lore://127.0.0.1:{port}"),
            };
            if server.spawn() {
                return server;
            }
        }
        panic!(
            "loreserver did not start:\n{}",
            fs::read_to_string(base.join("server.log")).unwrap_or_default()
        );
    }

    /// Start the process on the configuration written by `start`; whether it listens.
    fn spawn(&mut self) -> bool {
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.base.join("server.log"))
            .expect("server log");
        let mut process = Command::new(loreserver())
            .current_dir(source_tree())
            .env("LORE_CONFIG_PATH", self.base.join("server-config"))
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
                return false;
            }
            if TcpStream::connect(("127.0.0.1", self.port)).is_ok() {
                self.process = Some(process);
                return true;
            }
            assert!(Instant::now() < deadline, "loreserver did not listen");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Kill the server: it says nothing to its clients, which are left to find out.
    fn kill(&mut self) {
        let mut process = self.process.take().expect("a running server");
        process.kill().expect("kill loreserver");
        let _ = process.wait();
    }

    /// Start the server again, on the same ports and stores.
    fn restart(&mut self) {
        assert!(self.process.is_none(), "the server is still running");
        assert!(
            self.spawn(),
            "loreserver did not start again on port {}:\n{}",
            self.port,
            fs::read_to_string(self.base.join("server.log")).unwrap_or_default()
        );
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(mut process) = self.process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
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
        .env_remove("LORE_MOUNT_ASK_TIMEOUT_SECS")
        .env_remove("LORE_MOUNT_READ_TIMEOUT_SECS")
        .env_remove("LORE_RECONNECT_MAX_ATTEMPTS")
        .env_remove("XDG_RUNTIME_DIR");
    command
}

/// A command that was run, what it printed and how long it took.
struct Ran {
    args: Vec<String>,
    status: std::process::ExitStatus,
    said: String,
    took: Duration,
}

impl Ran {
    /// The command failed for want of a connection, and said so.
    fn disconnected(&self) -> &Self {
        assert_eq!(
            self.status.code(),
            Some(CONNECTION),
            "lore {:?} after {:?}:\n{}",
            self.args,
            self.took,
            self.said
        );
        assert!(
            self.said.contains(DISCONNECTED),
            "lore {:?} names the cause:\n{}",
            self.args,
            self.said
        );
        self
    }

    /// The command took no longer than `bound`, and a little.
    fn within(&self, bound: Duration) -> &Self {
        assert!(
            self.took <= bound + SLACK,
            "lore {:?} took {:?}, with {bound:?} to answer in:\n{}",
            self.args,
            self.took,
            self.said
        );
        self
    }
}

/// What a lazy workspace holds and reports, as far as it can be told without the server.
#[derive(Debug, PartialEq, Eq)]
struct Workspace {
    /// The newest revisions of the current branch, each with its parents.
    history: Vec<(String, Vec<String>)>,
    /// What `lore --offline status` prints: the revision, the staged state, a merge.
    staged: String,
    /// What `lore --offline status --scan` prints: the changes not staged.
    scanned: String,
    /// The branches of the local repository with their heads.
    branches: Vec<String>,
    /// The files of the overlay with their content.
    overlay: BTreeMap<String, Vec<u8>>,
}

/// A server, a repository on it, the full checkout of the developer who seeded it and who
/// plays "the other side", and the lazy workspace under test: a bare clone, the overlay the
/// mount keeps written files in, and the process serving the mount.
struct Lab {
    // Dropped in this order: the mount goes before the server it reads from, and both
    // before the directory they live in.
    provider: Option<Child>,
    server: Server,
    /// The reconnect attempts the mount makes, where the test sets them.
    attempts: Option<u32>,
    author: PathBuf,
    repository: PathBuf,
    view: PathBuf,
    overlay: PathBuf,
    base: PathBuf,
    _dir: tempfile::TempDir,
}

impl Lab {
    /// A lab whose mount makes the reconnect attempts of any Lore process: a transfer that
    /// loses its server waits minutes for it. `None` when FUSE is unavailable and the test
    /// must be skipped.
    fn seeded(files: &[(&str, &[u8])]) -> Option<Self> {
        Self::seeded_with(files, None)
    }

    /// The same, with the mount making `attempts` reconnect attempts where it is given a
    /// number (`LORE_RECONNECT_MAX_ATTEMPTS`).
    fn seeded_with(files: &[(&str, &[u8])], attempts: Option<u32>) -> Option<Self> {
        if !fuse_available() {
            return None;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
        let author = base.join("author");
        let lazy = base.join("lazy");
        for directory in [&author, &base.join("home"), &lazy.join("view")] {
            fs::create_dir_all(directory).expect("create directory");
        }
        let server = Server::start(&base);
        let url = format!("{}/served", server.address);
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
                reason.contains(DISCONNECTED) && Instant::now() < deadline,
                "lore repository create failed:\n{reason}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        for (path, content) in files {
            let target = author.join(path);
            fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
            fs::write(target, content).expect("write seed file");
        }
        let repository = lazy.join("repository");
        let mut lab = Self {
            provider: None,
            server,
            attempts,
            author,
            repository,
            view: lazy.join("view"),
            overlay: lazy.join("overlay"),
            base,
            _dir: dir,
        };
        for args in [
            &["stage", "--scan", "."][..],
            &["commit", "seed"],
            &["push"],
        ] {
            lab.author_ok(args);
        }
        let clone = lore(&lab.base, &lazy)
            .args(["clone", "--bare", &url])
            .arg(&lab.repository)
            .output()
            .expect("run lore clone");
        assert!(
            clone.status.success(),
            "lore clone --bare:\n{}",
            text(&clone)
        );
        lab.mount();
        Some(lab)
    }

    fn provider_log(&self) -> PathBuf {
        self.repository.with_extension("provider.log")
    }

    fn mount(&mut self) {
        let log = fs::File::create(self.provider_log()).expect("provider log");
        let mut command = lore(&self.base, &self.repository);
        command
            // With the mount's reconnect attempts in its log, not only its errors.
            .args(["--log-level", "info", "mount"])
            .arg(&self.view)
            .arg("--backing")
            .arg(&self.overlay)
            .env(
                "LORE_MOUNT_ASK_TIMEOUT_SECS",
                ASK_TIMEOUT.as_secs().to_string(),
            )
            .env(
                "LORE_MOUNT_READ_TIMEOUT_SECS",
                READ_TIMEOUT.as_secs().to_string(),
            );
        if let Some(attempts) = self.attempts {
            command.env("LORE_RECONNECT_MAX_ATTEMPTS", attempts.to_string());
        }
        let mut provider = command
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
                self.log()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        self.provider = Some(provider);
        // The mount is in the table before the kernel has finished its handshake with the
        // provider. A first request waits for it; unmounting before that fails the mount.
        fs::read_dir(&self.view).expect("list the mount");
    }

    /// What the process serving the mount has logged.
    fn log(&self) -> String {
        fs::read_to_string(self.provider_log()).unwrap_or_default()
    }

    /// Run a command of the lazy workspace, which the process serving the mount answers.
    fn run(&self, args: &[&str]) -> Ran {
        let started = Instant::now();
        let output = lore(&self.base, &self.repository)
            .args(args)
            .output()
            .expect("run lore");
        Ran {
            args: args.iter().map(|arg| (*arg).to_owned()).collect(),
            status: output.status,
            said: text(&output),
            took: started.elapsed(),
        }
    }

    /// Run a command in the lazy workspace that must succeed; returns what it printed.
    fn ok(&self, args: &[&str]) -> String {
        let ran = self.run(args);
        assert!(
            ran.status.success(),
            "lore {args:?} failed after {:?}:\n{}\nthe mount logged:\n{}",
            ran.took,
            ran.said,
            self.log()
        );
        ran.said
    }

    /// Run a command in the lazy workspace that must fail.
    fn fails(&self, args: &[&str]) -> Ran {
        let ran = self.run(args);
        assert!(
            !ran.status.success(),
            "lore {args:?} must fail:\n{}",
            ran.said
        );
        ran
    }

    fn write(&self, path: &str, content: &[u8]) {
        let target = self.view.join(path);
        fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
        fs::write(target, content).expect("write through the mount");
    }

    /// What a process that has nothing to do with this one reads through the mount.
    fn read(&self, path: &str) -> std::io::Result<Vec<u8>> {
        let output = Command::new("cat")
            .arg(self.view.join(path))
            .output()
            .expect("run cat");
        if output.status.success() {
            Ok(output.stdout)
        } else {
            Err(std::io::Error::other(text(&output)))
        }
    }

    /// Read a file through the mount that must read, and hold `expected`.
    fn reads(&self, path: &str, expected: &[u8]) {
        let content = self
            .read(path)
            .unwrap_or_else(|err| panic!("{path} did not read: {err}\n{}", self.log()));
        assert!(
            content == expected,
            "{path} read {} bytes that are not the expected {}",
            content.len(),
            expected.len()
        );
    }

    /// Record everything changed through the mount as one revision; returns it. The commit
    /// reads the parent revision's history from the server the first time.
    fn commit(&self, message: &str) -> String {
        self.ok(&["status", "--scan"]);
        self.ok(&["stage", "."]);
        self.ok(&["commit", message]);
        self.revision()
    }

    fn revision(&self) -> String {
        self.history()[0].0.clone()
    }

    /// The parents of the revision the workspace is at.
    fn parents(&self) -> Vec<String> {
        self.history()[0].1.clone()
    }

    /// The newest revisions of the current branch, each with its parents.
    fn history(&self) -> Vec<(String, Vec<String>)> {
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
    fn remote_head(&self, branch: &str) -> String {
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

    /// The files of the overlay with their content.
    fn overlay_files(&self) -> BTreeMap<String, Vec<u8>> {
        fn walk(root: &Path, directory: &Path, files: &mut BTreeMap<String, Vec<u8>>) {
            let Ok(entries) = fs::read_dir(directory) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, files);
                } else {
                    let relative = path.strip_prefix(root).expect("under the overlay");
                    files.insert(
                        relative.to_str().expect("utf-8").to_owned(),
                        fs::read(&path).expect("read an overlay file"),
                    );
                }
            }
        }
        let mut files = BTreeMap::new();
        walk(&self.overlay, &self.overlay, &mut files);
        files
    }

    /// What the workspace holds and reports, asked without the server.
    fn workspace(&self) -> Workspace {
        // One task for each branch reports it when it has read it: the listing has no order.
        let mut branches: Vec<String> = self
            .ok(&["--offline", "--json", "branch", "list"])
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["tagName"] == "branchListEntry")
            .map(|event| format!("{} {}", event["data"]["name"], event["data"]["latest"]))
            .collect();
        branches.sort();
        Workspace {
            history: self.history(),
            staged: self.ok(&["--offline", "status"]),
            scanned: self.ok(&["--offline", "status", "--scan"]),
            branches,
            overlay: self.overlay_files(),
        }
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

    /// The other developer changes files, commits and pushes; returns the pushed revision.
    fn author_pushes(&self, files: &[(&str, &[u8])], message: &str) -> String {
        for (path, content) in files {
            fs::write(self.author.join(path), content).expect("write in the checkout");
        }
        self.author_ok(&["stage", "--scan", "."]);
        self.author_ok(&["commit", message]);
        self.author_ok(&["push"]);
        let status = self.author_ok(&["--offline", "--json", "status", "--revision-only"]);
        status
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|event| event["tagName"] == "repositoryStatusRevision")
            .and_then(|event| event["data"]["revision"].as_str().map(str::to_owned))
            .unwrap_or_else(|| panic!("no revision in:\n{status}"))
    }

    /// Make the local branch and the server's diverge: a local revision that changes
    /// `local`, and one pushed by the other developer that changes `remote`. Returns the
    /// two revisions.
    fn diverge(&self, local: &[(&str, &[u8])], remote: &[(&str, &[u8])]) -> (String, String) {
        for (path, content) in local {
            self.write(path, content);
        }
        let ours = self.commit("local change");
        let theirs = self.author_pushes(remote, "remote change");
        (ours, theirs)
    }

    /// Kill the server, with the mount left serving.
    fn server_away(&mut self) -> Instant {
        self.server.kill();
        Instant::now()
    }

    /// Start the server again and wait until it answers the author's checkout.
    fn server_back(&mut self) {
        self.server.restart();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let probe = lore(&self.base, &self.author)
                .args(["--remote", "branch", "list"])
                .output()
                .expect("run lore");
            if probe.status.success() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the restarted server does not answer:\n{}",
                text(&probe)
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn unmount(&mut self) {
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
                    self.log()
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(
            status.success(),
            "lore mount exited with {status}:\n{}",
            self.log()
        );
    }
}

impl Drop for Lab {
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

/// `lore sync`, `lore push` and `lore --remote branch list` each ask the server before they
/// do anything else. Asked through a live mount of a server that has just gone away, each
/// fails as disconnected within the time the mount gives a question, the first time; asked
/// again it fails at once; and the mount goes on answering what needs no server. With the
/// server back the same mount serves the command.
#[test]
fn a_question_fails_within_its_time_the_first_time_the_server_is_away() {
    let Some(mut lab) = Lab::seeded(&[
        ("warm.bin", &bytes(1, 300 * 1024)),
        ("cold.bin", &bytes(2, 300 * 1024)),
    ]) else {
        return;
    };
    lab.reads("warm.bin", &bytes(1, 300 * 1024));
    // Something to push, for the push to ask where the remote branch is.
    let edit = bytes(3, 5000);
    lab.write("edit.bin", &edit);
    let local = lab.commit("local change");

    for command in [&["sync"][..], &["push"], &["--remote", "branch", "list"]] {
        // The server answers this mount before it goes away.
        lab.ok(&["--remote", "branch", "list"]);
        let before = lab.workspace();
        lab.server_away();

        let first = lab.fails(command);
        eprintln!(
            "lore {command:?} through the mount, server just gone: {:?} in {:?}",
            first.status, first.took
        );
        first.disconnected().within(ASK_TIMEOUT);
        assert!(
            !first.said.contains("Already on") && !first.said.contains("already pushed"),
            "lore {command:?} claims nothing of the server:\n{}",
            first.said
        );

        let again = lab.fails(command);
        eprintln!(
            "lore {command:?} again, server still away: {:?} in {:?}",
            again.status, again.took
        );
        again.disconnected().within(ASK_TIMEOUT);

        // What needs no server is answered, and nothing was changed.
        assert_eq!(lab.workspace(), before, "after lore {command:?} failed");
        lab.reads("edit.bin", &edit);

        lab.server_back();
        let served = lab.ok(command);
        eprintln!("lore {command:?} through the same mount, server back: ok");
        if command == ["push"] {
            assert_eq!(lab.remote_head("main"), local, "{served}");
        }
    }
    lab.reads("cold.bin", &bytes(2, 300 * 1024));
    lab.unmount();
}

/// The first question asked of a server that is away waits, for the time it has, for the
/// server to come back: a server that is restarted within that time answers it.
#[test]
fn a_server_that_returns_in_time_answers_the_question_that_waited_for_it() {
    let Some(mut lab) = Lab::seeded(&[("warm.bin", &bytes(11, 4096))]) else {
        return;
    };
    lab.ok(&["sync"]);
    lab.server_away();
    let waited = std::thread::scope(|scope| {
        let asking = scope.spawn(|| lab.run(&["sync"]));
        // The command reconnects a quarter of a second after it finds the server gone, then
        // 1 s, 2 s and 4 s later: started now, the server listens well before the last two.
        std::thread::sleep(Duration::from_millis(300));
        // `lab` is borrowed by the command that waits: start the server from here.
        let mut server = Command::new(loreserver());
        server
            .current_dir(source_tree())
            .env("LORE_CONFIG_PATH", lab.base.join("server-config"))
            .env("LORE_ENV", "local")
            .env_remove("LORE_SERVER_URL")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let restarted = server.spawn().expect("start loreserver again");
        (asking.join().expect("the command that waited"), restarted)
    });
    let (ran, restarted) = waited;
    lab.server.process = Some(restarted);
    eprintln!(
        "lore sync asked 0.3 s before the server was started again: {:?} in {:?}",
        ran.status, ran.took
    );
    assert!(
        ran.status.success(),
        "lore sync, asked of a server that came back in time:\n{}\nthe mount logged:\n{}",
        ran.said,
        lab.log()
    );
    ran.within(ASK_TIMEOUT);
    assert!(
        ran.said.contains("latest revision") && !ran.said.contains("local"),
        "lore sync answers for the server:\n{}",
        ran.said
    );
    lab.unmount();
}

/// A local branch and the server's have diverged, each with a change the other lacks, one
/// of them to a text file both edited. With the server away `lore sync`, which would merge
/// the two, fails as disconnected and changes nothing; with the server back the same mount
/// merges them, the text file line by line.
#[test]
fn a_diverged_sync_changes_nothing_during_an_outage_and_merges_after_it() {
    let base_text = urdf(40, &[]);
    let Some(mut lab) = Lab::seeded(&[
        ("ours.bin", &bytes(21, 4096)),
        ("theirs.bin", &bytes(22, 4096)),
        ("robot.urdf", &base_text),
    ]) else {
        return;
    };
    let ours_text = urdf(40, &[(5, "  <joint name=\"shoulder\" type=\"revolute\"/>")]);
    let theirs_text = urdf(40, &[(30, "  <joint name=\"wrist\" type=\"continuous\"/>")]);
    let merged_text = urdf(
        40,
        &[
            (5, "  <joint name=\"shoulder\" type=\"revolute\"/>"),
            (30, "  <joint name=\"wrist\" type=\"continuous\"/>"),
        ],
    );
    let (ours, theirs) = (bytes(23, 5000), bytes(24, 300 * 1024));
    let (local, remote) = lab.diverge(
        &[("ours.bin", &ours), ("robot.urdf", &ours_text)],
        &[("theirs.bin", &theirs), ("robot.urdf", &theirs_text)],
    );
    let before = lab.workspace();

    lab.server_away();
    let sync = lab.fails(&["sync"]);
    eprintln!(
        "lore sync on divergence, server away: {:?} in {:?}",
        sync.status, sync.took
    );
    sync.disconnected().within(ASK_TIMEOUT);
    assert!(
        !sync.said.contains("Already on") && !sync.said.contains("merge"),
        "{}",
        sync.said
    );
    assert_eq!(
        lab.workspace(),
        before,
        "a sync that failed changed nothing"
    );
    assert_eq!(lab.revision(), local);
    lab.reads("ours.bin", &ours);
    lab.reads("robot.urdf", &ours_text);

    lab.server_back();
    let sync = lab.ok(&["sync"]);
    assert!(sync.contains("nothing is materialized"), "{sync}");
    assert_eq!(lab.parents(), [remote, local]);
    lab.reads("ours.bin", &ours);
    lab.reads("theirs.bin", &theirs);
    lab.reads("robot.urdf", &merged_text);
    assert!(lab.ok(&["status", "--scan"]).contains(CLEAN));
    let merged = lab.revision();
    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), merged);
    lab.unmount();
}

/// `feature` is a branch of the other developer that the lazy workspace has never seen:
/// neither its name nor a byte of it is here. With the server away `lore branch merge
/// feature` fails with the cause and changes nothing; with the server back the same mount
/// merges it, the text file both branches edited line by line.
#[test]
fn a_merge_of_a_branch_that_is_not_here_changes_nothing_during_an_outage() {
    let Some(mut lab) = Lab::seeded(&[
        ("robot.urdf", &urdf(40, &[])),
        ("asset.bin", &bytes(31, 4096)),
    ]) else {
        return;
    };
    let ours_text = urdf(40, &[(5, "  <joint name=\"shoulder\" type=\"revolute\"/>")]);
    let theirs_text = urdf(40, &[(30, "  <joint name=\"wrist\" type=\"continuous\"/>")]);
    let merged_text = urdf(
        40,
        &[
            (5, "  <joint name=\"shoulder\" type=\"revolute\"/>"),
            (30, "  <joint name=\"wrist\" type=\"continuous\"/>"),
        ],
    );
    let asset = bytes(32, 300 * 1024);
    lab.author_ok(&["branch", "create", "feature"]);
    lab.author_ok(&["branch", "switch", "feature"]);
    let feature = lab.author_pushes(
        &[("robot.urdf", &theirs_text), ("asset.bin", &asset)],
        "feature",
    );
    lab.author_ok(&["branch", "switch", "main"]);
    lab.write("robot.urdf", &ours_text);
    let main = lab.commit("main change");
    lab.ok(&["push"]);
    let before = lab.workspace();

    lab.server_away();
    let merge = lab.fails(&["branch", "merge", "feature"]);
    eprintln!(
        "lore branch merge of a branch that is not here, server away: {:?} in {:?}\n{}",
        merge.status, merge.took, merge.said
    );
    merge.disconnected().within(ASK_TIMEOUT);
    assert_eq!(
        lab.workspace(),
        before,
        "a merge that failed changed nothing"
    );
    lab.reads("robot.urdf", &ours_text);

    lab.server_back();
    let merge = lab.ok(&["branch", "merge", "feature"]);
    eprintln!("lore branch merge feature, server back:\n{merge}");
    assert_eq!(lab.parents(), [main, feature]);
    lab.reads("robot.urdf", &merged_text);
    lab.reads("asset.bin", &asset);
    assert!(lab.ok(&["status", "--scan"]).contains(CLEAN));
    lab.unmount();
}

/// A merge is staged with a file in conflict: a binary both branches changed, whose content
/// on the other branch was never fetched. The merge was made on the two trees, and both are
/// the mount's since: with the server away `lore branch merge resolve theirs` takes the
/// other branch's file without asking for anything, and the merge is committed. The file
/// then reads as nothing but the other branch's bytes: not at all while the server is away,
/// and whole once it is back.
#[test]
fn a_conflict_resolves_to_the_other_side_during_an_outage_and_reads_after_it() {
    let Some(mut lab) = Lab::seeded(&[
        ("shared.bin", &bytes(41, 300 * 1024)),
        ("other.bin", &bytes(42, 4096)),
    ]) else {
        return;
    };
    let (ours, theirs) = (bytes(43, 300 * 1024), bytes(44, 300 * 1024));
    lab.author_ok(&["branch", "create", "feature"]);
    lab.author_ok(&["branch", "switch", "feature"]);
    let feature = lab.author_pushes(&[("shared.bin", &theirs)], "feature");
    lab.author_ok(&["branch", "switch", "main"]);
    lab.write("shared.bin", &ours);
    let main = lab.commit("main change");
    lab.ok(&["push"]);
    let merge = lab.ok(&["branch", "merge", "feature"]);
    assert!(
        merge.contains("Files in conflict:\nshared.bin\n"),
        "{merge}"
    );
    lab.reads("shared.bin", &ours);

    lab.server_away();
    let resolve = lab.run(&["branch", "merge", "resolve", "theirs", "shared.bin"]);
    eprintln!(
        "lore branch merge resolve theirs, server away: {:?} in {:?}",
        resolve.status, resolve.took
    );
    assert!(resolve.status.success(), "{}", resolve.said);
    resolve.within(Duration::ZERO);
    let status = lab.ok(&["--offline", "status"]);
    assert!(
        status.contains("Pending merge") && !status.contains("Changes in conflict"),
        "{status}"
    );
    assert!(
        lab.overlay_files().is_empty(),
        "this side's copy of the file would mask the side that was chosen"
    );
    // The other branch's bytes are the server's to give: until it does, the file reads as
    // nothing, and never as this side's.
    let started = Instant::now();
    let unread = lab
        .read("shared.bin")
        .expect_err("the file read with the server away");
    assert!(
        unread.to_string().contains("Input/output error"),
        "{unread}"
    );
    assert!(
        started.elapsed() <= READ_TIMEOUT + SLACK,
        "the read took {:?} to fail",
        started.elapsed()
    );
    lab.ok(&["--offline", "commit", "merge feature"]);
    assert_eq!(lab.parents(), [main, feature]);

    lab.server_back();
    lab.reads("shared.bin", &theirs);
    let merged = lab.revision();
    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), merged);
    assert!(lab.ok(&["status", "--scan"]).contains(CLEAN));
    lab.unmount();
}

/// The local branch has diverged from the server's, and is to be given up for it. The
/// server's head is a revision this workspace has never held. With the server away, `lore
/// branch reset <the server's head>` and `lore sync --reset --force` each fail as
/// disconnected, in the time of a question, and change nothing; with the server back the
/// same mount makes both, and the workspace is at the server's head with nothing of its own.
#[test]
fn a_reset_to_the_servers_head_changes_nothing_during_an_outage() {
    let Some(mut lab) = Lab::seeded(&[
        ("dropped.bin", &bytes(51, 4096)),
        ("remote.bin", &bytes(52, 4096)),
    ]) else {
        return;
    };
    let (ours, theirs) = (bytes(53, 5000), bytes(54, 300 * 1024));
    let (local, remote) = lab.diverge(&[("dropped.bin", &ours)], &[("remote.bin", &theirs)]);
    let before = lab.workspace();

    lab.server_away();
    let reset = lab.fails(&["branch", "reset", &remote]);
    eprintln!(
        "lore branch reset <the server's head>, server away: {:?} in {:?}",
        reset.status, reset.took
    );
    reset.disconnected().within(ASK_TIMEOUT);
    assert_eq!(
        lab.workspace(),
        before,
        "a reset that failed changed nothing"
    );
    let forced = lab.fails(&["sync", "--reset", "--force"]);
    eprintln!(
        "lore sync --reset --force, server away: {:?} in {:?}",
        forced.status, forced.took
    );
    forced.disconnected().within(ASK_TIMEOUT);
    assert_eq!(
        lab.workspace(),
        before,
        "a sync that failed changed nothing"
    );
    assert_eq!(lab.revision(), local);
    lab.reads("dropped.bin", &ours);

    lab.server_back();
    lab.ok(&["branch", "reset", &remote]);
    assert_eq!(lab.revision(), remote);
    lab.ok(&["sync", "--reset", "--force"]);
    assert_eq!(lab.revision(), remote);
    lab.reads("dropped.bin", &bytes(51, 4096));
    lab.reads("remote.bin", &theirs);
    assert!(lab.overlay_files().is_empty());
    assert!(lab.ok(&["status", "--scan"]).contains(CLEAN));
    assert_eq!(lab.remote_head("main"), remote);
    lab.unmount();
}

/// A commit in a lazy workspace reads the history of its parent revision, which a clone that
/// fetched nothing does not hold: that is a transfer, not a question. With the server away
/// it waits for the reconnect attempts of a transfer, which is longer than a question is
/// given, fails with the cause and records nothing. The connection it gave up is not the
/// mount's last: a read fails in time after it, a question fails at once, and with the server
/// back the same mount makes the commit.
#[test]
fn a_transfer_waits_out_its_reconnect_attempts_and_the_mount_serves_after_it() {
    let cold = bytes(63, 300 * 1024);
    let Some(mut lab) = Lab::seeded_with(
        &[("warm.bin", &bytes(61, 4096)), ("cold.bin", &cold)],
        Some(RECONNECT_ATTEMPTS),
    ) else {
        return;
    };
    let edit = bytes(62, 5000);
    lab.write("edit.bin", &edit);
    lab.ok(&["status", "--scan"]);
    lab.ok(&["stage", "."]);
    let parent = lab.revision();
    let before = lab.workspace();

    lab.server_away();
    let commit = lab.fails(&["commit", "local change"]);
    eprintln!(
        "lore commit that must read its parent's history, server away: {:?} in {:?}",
        commit.status, commit.took
    );
    assert!(
        commit.said.contains(DISCONNECTED),
        "the commit names the cause:\n{}",
        commit.said
    );
    assert!(
        commit.took > ASK_TIMEOUT,
        "a transfer is not cut short at the time of a question: it failed after {:?}\n{}",
        commit.took,
        commit.said
    );
    commit.within(ATTEMPTS_SPENT_WITHIN);
    assert!(
        commit
            .said
            .contains(&format!("attempt 1 / {RECONNECT_ATTEMPTS}")),
        "the commit made the reconnect attempts of a transfer, and told its caller:\n{}",
        commit.said
    );
    assert_eq!(
        lab.workspace(),
        before,
        "a commit that failed recorded nothing"
    );
    assert_eq!(lab.revision(), parent);

    let started = Instant::now();
    let unread = lab
        .read("cold.bin")
        .expect_err("a file never read was read with the server away");
    assert!(
        unread.to_string().contains("Input/output error"),
        "{unread}"
    );
    assert!(
        started.elapsed() <= READ_TIMEOUT + SLACK,
        "the read took {:?} to fail",
        started.elapsed()
    );
    lab.fails(&["--remote", "branch", "list"])
        .disconnected()
        .within(ASK_TIMEOUT);

    lab.server_back();
    lab.ok(&["commit", "local change"]);
    assert_eq!(lab.parents(), [parent]);
    lab.reads("cold.bin", &cold);
    lab.reads("edit.bin", &edit);
    let committed = lab.revision();
    lab.ok(&["push"]);
    assert_eq!(lab.remote_head("main"), committed);
    lab.unmount();
}

/// Two branches edited one text file, on different lines: a merge of them reads the file's
/// three versions to merge it line by line. `feature` and its tree are known here, and none
/// of the three versions is held here. A merge that cannot read one fails, says so, and
/// changes nothing: told to stay offline, through the mount and without it; and with the
/// server away, where it fails for the connection. With the server back the same workspace
/// merges the file line by line.
#[test]
fn a_text_merge_fails_and_changes_nothing_when_a_version_cannot_be_read() {
    let Some(mut lab) = Lab::seeded(&[
        ("robot.urdf", &urdf(40, &[])),
        ("asset.bin", &bytes(71, 4096)),
    ]) else {
        return;
    };
    let ours_text = urdf(40, &[(5, "  <joint name=\"shoulder\" type=\"revolute\"/>")]);
    let theirs_text = urdf(40, &[(30, "  <joint name=\"wrist\" type=\"continuous\"/>")]);
    let merged_text = urdf(
        40,
        &[
            (5, "  <joint name=\"shoulder\" type=\"revolute\"/>"),
            (30, "  <joint name=\"wrist\" type=\"continuous\"/>"),
        ],
    );
    lab.author_ok(&["branch", "create", "feature"]);
    lab.author_ok(&["branch", "switch", "feature"]);
    let feature = lab.author_pushes(&[("robot.urdf", &theirs_text)], "feature");
    lab.author_ok(&["branch", "switch", "main"]);
    lab.write("robot.urdf", &ours_text);
    let main = lab.commit("main change");
    lab.ok(&["push"]);
    // The branch and its tree become known here, not the content of its files: and with
    // the move the overlay gives up this side's copy of the file, which the server has.
    lab.ok(&["branch", "switch", "feature"]);
    lab.ok(&["branch", "switch", "main"]);
    assert!(lab.overlay_files().is_empty());
    let before = lab.workspace();
    let unread = |merge: &Ran| {
        assert!(
            merge
                .said
                .contains("Cannot merge robot.urdf line by line: its content in")
                && merge
                    .said
                    .contains("could not be read. Nothing was changed"),
            "lore {:?} says which file it could not merge, and that it changed nothing:\n{}",
            merge.args,
            merge.said
        );
    };

    // Told to stay offline, with the server there: the versions are not asked for.
    unread(&lab.fails(&["--offline", "branch", "merge", "feature"]));
    assert_eq!(
        lab.workspace(),
        before,
        "a merge that failed changed nothing"
    );
    lab.reads("robot.urdf", &ours_text);

    lab.server_away();
    let merge = lab.fails(&["branch", "merge", "feature"]);
    eprintln!(
        "lore branch merge of a text file, server away: {:?} in {:?}",
        merge.status, merge.took
    );
    merge.disconnected().within(ASK_TIMEOUT);
    assert_eq!(
        lab.workspace(),
        before,
        "a merge that failed changed nothing"
    );

    // Without the mount each command is a process of its own, with a connection to make.
    lab.unmount();
    let before = lab.workspace();
    lab.fails(&["branch", "merge", "feature"])
        .disconnected()
        .within(Duration::ZERO);
    unread(&lab.fails(&["--offline", "branch", "merge", "feature"]));
    assert_eq!(
        lab.workspace(),
        before,
        "a merge that failed changed nothing"
    );

    lab.server_back();
    lab.mount();
    lab.ok(&["branch", "merge", "feature"]);
    assert_eq!(lab.parents(), [main, feature]);
    lab.reads("robot.urdf", &merged_text);
    assert!(lab.ok(&["status", "--scan"]).contains(CLEAN));
    lab.unmount();
}
