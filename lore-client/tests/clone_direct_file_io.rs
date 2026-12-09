// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(target_os = "linux")]

//! `lore clone --direct-file-io`: the clone writes its files with write calls instead of
//! through a memory map, and so do the later commands in that repository.
//!
//! Which way a command wrote a file is read from the kernel: once a process has reaped a
//! child, `wchar` in its `/proc/self/io` includes the bytes that the child passed to
//! `write` and `pwrite`. A file written through a memory map is not counted there. Each
//! command is a separate process of the real CLI; this test runs no other process that it
//! reaps meanwhile, so the difference across one command is what that command wrote.
//!
//! The server is a real `loreserver` that the test starts on a loopback port, without
//! authentication. It is found next to the CLI under test, or where `LORESERVER` says;
//! build it with `cargo build -p lore-server --bin loreserver`.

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
const DISCONNECTED_TEXT: &str = "Disconnected from server";
/// The size of the file: far more than one fragment, so that it is written from a list of
/// fragments, which is where the two ways differ.
const SIZE: usize = 64 * 1024 * 1024;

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

/// The server binary: where `LORESERVER` says, or built next to the CLI under test. The
/// server refuses a CLI of another build, so it must come from the same build as the CLI.
fn loreserver() -> PathBuf {
    if let Some(path) = std::env::var_os("LORESERVER") {
        return PathBuf::from(path);
    }
    let candidate = Path::new(LORE)
        .parent()
        .expect("target profile directory")
        .join("loreserver");
    assert!(
        candidate.is_file(),
        "this test clones from a real server: build it with the CLI, `cargo build -p \
         lore-server --bin loreserver` in the same profile (looked beside {LORE}), or set \
         LORESERVER"
    );
    candidate
}

/// A port nothing listens on right now.
fn free_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .and_then(|listener| listener.local_addr())
        .expect("a free loopback port")
        .port()
}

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
            if let Some(process) = Self::spawn(base, port) {
                return Self {
                    process,
                    address: format!("lore://127.0.0.1:{port}"),
                };
            }
        }
        panic!(
            "loreserver did not start:\n{}",
            fs::read_to_string(base.join("server.log")).unwrap_or_default()
        );
    }

    /// Start the process on the configuration written by `start`, if it listens.
    fn spawn(base: &Path, port: u16) -> Option<Child> {
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(base.join("server.log"))
            .expect("server log");
        let mut process = Command::new(loreserver())
            .current_dir(source_tree())
            .env("LORE_CONFIG_PATH", base.join("server-config"))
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
                return None;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return Some(process);
            }
            assert!(Instant::now() < deadline, "loreserver did not listen");
            std::thread::sleep(Duration::from_millis(20));
        }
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
        .env_remove("LORE_ALLOW_BUILD_MISMATCH")
        .env("NO_COLOR", "1")
        .env_remove("LORE_SERVER_URL")
        .env_remove("LORE_USE_SERVICE")
        .env_remove("XDG_RUNTIME_DIR");
    command
}

fn run(base: &Path, cwd: &Path, args: &[&str]) -> Output {
    lore(base, cwd).args(args).output().expect("run lore")
}

fn ok(base: &Path, cwd: &Path, args: &[&str]) {
    let output = run(base, cwd, args);
    assert!(
        output.status.success(),
        "lore {args:?} failed:\n{}",
        text(&output)
    );
}

/// The bytes that this process, and the children that it has reaped, passed to write calls.
fn written_so_far() -> u64 {
    let io = fs::read_to_string("/proc/self/io").expect("/proc/self/io");
    io.lines()
        .find_map(|line| line.strip_prefix("wchar: "))
        .and_then(|count| count.trim().parse().ok())
        .unwrap_or_else(|| panic!("no wchar in /proc/self/io:\n{io}"))
}

/// Run one command to its end; the bytes that it passed to write calls.
fn written_by(base: &Path, cwd: &Path, args: &[&str]) -> u64 {
    let before = written_so_far();
    let output = run(base, cwd, args);
    let written = written_so_far() - before;
    assert!(
        output.status.success(),
        "lore {args:?} failed:\n{}",
        text(&output)
    );
    written
}

/// `SIZE` bytes that differ in every block of 4 KiB and from one `seed` to another.
fn content(seed: u64) -> Vec<u8> {
    let mut bytes = vec![0; SIZE];
    for (index, block) in bytes.chunks_mut(4096).enumerate() {
        block[..8].copy_from_slice(&seed.to_le_bytes());
        block[8..16].copy_from_slice(&(index as u64).to_le_bytes());
    }
    bytes
}

fn assert_content(path: &Path, expected: &[u8]) {
    let actual = fs::read(path).unwrap_or_else(|err| panic!("read {}: {err}", path.display()));
    assert_eq!(actual.len(), expected.len(), "length of {}", path.display());
    assert!(
        blake3::hash(&actual) == blake3::hash(expected),
        "content of {}",
        path.display()
    );
}

/// `[file] direct_io` in a repository's configuration.
fn direct_io(checkout: &Path) -> Option<bool> {
    let config = fs::read_to_string(checkout.join(".lore/config.toml")).expect("config.toml");
    let config: toml::Table = toml::from_str(&config).expect("config.toml is TOML");
    config.get("file")?.get("direct_io")?.as_bool()
}

#[test]
fn a_clone_with_direct_file_io_and_its_later_commands_write_with_write_calls() {
    let dir = tempfile::tempdir().expect("tempdir");
    let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
    let author = base.join("author");
    let mapped = base.join("mapped");
    let direct = base.join("direct");
    for directory in [&author, &base.join("home")] {
        fs::create_dir_all(directory).expect("create directory");
    }
    let server = Server::start(&base);
    let url = format!("{}/direct-file-io", server.address);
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
    let first = content(1);
    fs::write(author.join("large.bin"), &first).expect("write");
    ok(&base, &author, &["stage", "--scan", "."]);
    ok(&base, &author, &["commit", "first"]);
    ok(&base, &author, &["push"]);
    let size = SIZE as u64;

    // Without the option, the clone and the commands after it write through a memory map:
    // their write calls carry much less than the file. This is what makes the counts below
    // mean something.
    let mapped_path = mapped.to_str().expect("UTF-8 path");
    let written = written_by(&base, &base, &["clone", &url, mapped_path]);
    assert_content(&mapped.join("large.bin"), &first);
    assert_eq!(direct_io(&mapped), Some(false));
    assert!(
        written < size / 2,
        "a clone without --direct-file-io wrote {written} bytes with write calls"
    );
    let output = base.join("mapped-export.bin");
    let output_path = output.to_str().expect("UTF-8 path");
    let written = written_by(
        &base,
        &mapped,
        &[
            "file",
            "write",
            "--path",
            "large.bin",
            "--output",
            output_path,
        ],
    );
    assert_content(&output, &first);
    assert!(
        written < size / 2,
        "`file write` in that clone wrote {written} bytes with write calls"
    );

    // With the option, the clone writes the file with write calls, and the repository
    // keeps the setting.
    let direct_path = direct.to_str().expect("UTF-8 path");
    let written = written_by(
        &base,
        &base,
        &["clone", &url, direct_path, "--direct-file-io"],
    );
    assert_content(&direct.join("large.bin"), &first);
    assert_eq!(direct_io(&direct), Some(true));
    assert!(
        written >= size,
        "a clone with --direct-file-io wrote only {written} of the file's {size} bytes with \
         write calls"
    );

    // So does a later command that writes a file from the repository, in a process of its
    // own,
    let output = base.join("direct-export.bin");
    let output_path = output.to_str().expect("UTF-8 path");
    let written = written_by(
        &base,
        &direct,
        &[
            "file",
            "write",
            "--path",
            "large.bin",
            "--output",
            output_path,
        ],
    );
    assert_content(&output, &first);
    assert!(
        written >= size,
        "`file write` in that clone wrote only {written} of {size} bytes with write calls"
    );

    // and a sync to a revision that changes the file.
    let second = content(2);
    fs::write(author.join("large.bin"), &second).expect("write");
    ok(&base, &author, &["stage", "--scan", "."]);
    ok(&base, &author, &["commit", "second"]);
    ok(&base, &author, &["push"]);
    let written = written_by(&base, &direct, &["sync"]);
    assert_content(&direct.join("large.bin"), &second);
    assert!(
        written >= size,
        "`sync` in that clone wrote only {written} of {size} bytes with write calls"
    );
}
