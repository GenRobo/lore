// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(target_os = "linux")]

//! `lore sync` in a full checkout whose server cannot be reached.
//!
//! With a remote configured and not told to stay offline, `lore sync` answers for the
//! server: it fails, with the cause and the exit code of a lost connection, when it cannot
//! ask where the branch is. It does not report the revision it happens to have as the
//! latest. `--offline` and `--local` still sync from what is local, and say that the server
//! was not asked.
//!
//! Everything is the real CLI, in separate processes, against a real `loreserver` that the
//! test starts for itself on a loopback port, kills, and starts again. The server is found
//! next to the CLI under test, or where `LORESERVER` says; build it with `cargo build -p
//! lore-server --bin loreserver`.

use std::fs;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

const LORE: &str = env!("CARGO_BIN_EXE_lore");
/// The exit code of a command that lost its server, or never reached it.
const DISCONNECTED: i32 = 6;
const DISCONNECTED_TEXT: &str = "Disconnected from server";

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
            "this test stops and starts a real server: build it with `cargo build -p \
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

    fn kill(&mut self) {
        let mut process = self.process.take().expect("a running server");
        process.kill().expect("kill loreserver");
        let _ = process.wait();
    }

    /// Start the server again, on the same ports and stores.
    fn restart(&mut self) {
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
        // The CLI under test and the server may come from different profiles of one tree.
        .env("LORE_ALLOW_BUILD_MISMATCH", "1")
        .env("NO_COLOR", "1")
        .env_remove("LORE_SERVER_URL")
        .env_remove("LORE_USE_SERVICE")
        .env_remove("LORE_RECONNECT_MAX_ATTEMPTS")
        .env_remove("XDG_RUNTIME_DIR");
    command
}

fn run(base: &Path, cwd: &Path, args: &[&str]) -> Output {
    lore(base, cwd).args(args).output().expect("run lore")
}

fn ok(base: &Path, cwd: &Path, args: &[&str]) -> String {
    let output = run(base, cwd, args);
    let said = text(&output);
    assert!(output.status.success(), "lore {args:?} failed:\n{said}");
    said
}

/// The revision a checkout is at.
fn revision(base: &Path, checkout: &Path) -> String {
    let output = ok(base, checkout, &["--offline", "--json", "history", "1"]);
    output
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["tagName"] == "revisionHistoryEntry")
        .and_then(|event| event["data"]["revision"].as_str().map(str::to_owned))
        .unwrap_or_else(|| panic!("no revision in:\n{output}"))
}

#[test]
fn sync_fails_with_the_cause_when_the_server_cannot_be_asked() {
    let dir = tempfile::tempdir().expect("tempdir");
    let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
    let author = base.join("author");
    let checkout = base.join("checkout");
    for directory in [&author, &base.join("home")] {
        fs::create_dir_all(directory).expect("create directory");
    }
    let mut server = Server::start(&base);
    let url = format!("{}/sync", server.address);
    // The server accepts connections a moment before it answers on them.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let create = run(&base, &author, &["repository", "create", &url]);
        if create.status.success() {
            break;
        }
        let reason = text(&create);
        assert!(
            reason.contains(DISCONNECTED_TEXT) && Instant::now() < deadline,
            "lore repository create failed:\n{reason}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let first: &[u8] = b"the first revision\n";
    let second: &[u8] = b"the second revision, which only the server has\n";
    fs::write(author.join("file.txt"), first).expect("write");
    ok(&base, &author, &["stage", "--scan", "."]);
    ok(&base, &author, &["commit", "first"]);
    ok(&base, &author, &["push"]);
    let first_revision = revision(&base, &author);

    let clone = lore(&base, &base)
        .args(["clone", &url])
        .arg(&checkout)
        .output()
        .expect("run lore clone");
    assert!(clone.status.success(), "lore clone:\n{}", text(&clone));
    assert_eq!(fs::read(checkout.join("file.txt")).expect("read"), first);

    // The server gets ahead of the checkout.
    fs::write(author.join("file.txt"), second).expect("write");
    ok(&base, &author, &["stage", "--scan", "."]);
    ok(&base, &author, &["commit", "second"]);
    ok(&base, &author, &["push"]);
    let second_revision = revision(&base, &author);
    assert_ne!(first_revision, second_revision);

    server.kill();

    // The server is one revision ahead and cannot be asked: no success, no "latest".
    let sync = run(&base, &checkout, &["sync"]);
    let said = text(&sync);
    assert_eq!(sync.status.code(), Some(DISCONNECTED), "lore sync:\n{said}");
    assert!(
        said.contains(DISCONNECTED_TEXT),
        "lore sync names the cause:\n{said}"
    );
    assert!(
        !said.contains("Already on") && !said.contains("latest"),
        "lore sync claims nothing about a server it did not ask:\n{said}"
    );

    // A revision only the server has: the connection is the error, not the state that
    // could not be read for want of it.
    let sync = run(&base, &checkout, &["sync", &second_revision]);
    let said = text(&sync);
    assert_eq!(
        sync.status.code(),
        Some(DISCONNECTED),
        "lore sync <a revision only the server has>:\n{said}"
    );
    assert!(
        said.contains(DISCONNECTED_TEXT) && !said.contains("deserialize"),
        "lore sync <revision> names the cause:\n{said}"
    );

    // A revision that is here syncs without the server only when told to do without it.
    let sync = run(&base, &checkout, &["sync", &first_revision]);
    assert_eq!(
        sync.status.code(),
        Some(DISCONNECTED),
        "lore sync <a revision that is local>, not told to stay offline:\n{}",
        text(&sync)
    );
    let said = ok(&base, &checkout, &["--offline", "sync", &first_revision]);
    assert!(
        !said.contains("Sync from remote"),
        "lore --offline sync <revision> names no remote:\n{said}"
    );

    // Told to stay offline, or to settle for what is local, it says the answer is local.
    for flag in ["--offline", "--local"] {
        let said = ok(&base, &checkout, &[flag, "sync"]);
        assert!(
            said.contains("latest local revision") && said.contains("the server was not asked"),
            "lore {flag} sync says its answer is local:\n{said}"
        );
    }
    assert_eq!(
        fs::read(checkout.join("file.txt")).expect("read"),
        first,
        "nothing moved while the server was away"
    );
    assert_eq!(revision(&base, &checkout), first_revision);

    server.restart();
    let deadline = Instant::now() + Duration::from_secs(30);
    let said = loop {
        let sync = run(&base, &checkout, &["sync"]);
        let said = text(&sync);
        if sync.status.success() {
            break said;
        }
        assert!(
            said.contains(DISCONNECTED_TEXT) && Instant::now() < deadline,
            "lore sync with the server back:\n{said}"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    assert!(
        said.contains("Sync from remote"),
        "lore sync names the remote it asked:\n{said}"
    );
    assert_eq!(fs::read(checkout.join("file.txt")).expect("read"), second);
    assert_eq!(revision(&base, &checkout), second_revision);
    let said = ok(&base, &checkout, &["sync"]);
    assert!(
        said.contains("latest revision") && !said.contains("local"),
        "lore sync answers for the server:\n{said}"
    );
}
