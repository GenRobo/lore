// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(all(target_os = "linux", feature = "vfs"))]
// The CLI's own output macros are the CLI's; a test says on stderr why it was skipped.
#![allow(clippy::disallowed_macros)]

//! A lazy workspace through an outage of its server: a bare clone whose files are served by
//! `lore mount` over FUSE, while the server is stopped and after it is started again.
//!
//! A read that needs the server fails within the mount's read timeout, with the cause in the
//! mount's log, and does not wait for the reconnect attempts of a transfer. What the overlay
//! or the local store holds reads throughout, also while another read waits for the server.
//! The mount is not ended by the outage, however long: once the server is back on the same
//! address and store, the same mount reads the files it could not read. No read returns
//! bytes other than the committed ones.
//!
//! Everything is the real CLI, in separate processes, against a real `loreserver` that each
//! test starts for itself on a loopback port. The server is found next to the CLI under test,
//! or where `LORESERVER` says; build it with `cargo build -p lore-server --bin loreserver`.
//! Skipped when FUSE is unavailable (no `/dev/fuse` or no `fusermount3`).
//!
//! The mount under test runs with `LORE_MOUNT_READ_TIMEOUT_SECS` and
//! `LORE_RECONNECT_MAX_ATTEMPTS` set low, so that a read fails in seconds and the reconnect
//! attempts of a transfer are spent in seconds rather than minutes. The outage is kept up for
//! longer than those attempts last: a mount that gave its connection up for good when they
//! ran out, as it did before, fails the reads after the server is back.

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
/// `EIO`, what a read through the mount fails with when its content cannot be had.
const EIO: i32 = 5;
/// The read timeout the mount under test runs with (`LORE_MOUNT_READ_TIMEOUT_SECS`).
const READ_TIMEOUT: Duration = Duration::from_secs(6);
/// The reconnect attempts the mount under test runs with (`LORE_RECONNECT_MAX_ATTEMPTS`).
const RECONNECT_ATTEMPTS: u32 = 2;
/// How long after a server is killed its client has given the connection up (the idle
/// timeout of the QUIC transport) and, with [`RECONNECT_ATTEMPTS`], has spent the reconnect
/// attempts of a transfer: waits of 1 s and 2 s around three handshakes of up to 5 s.
const ATTEMPTS_SPENT_AFTER: Duration = Duration::from_secs(30 + 1 + 2 + 3 * 5);
/// What a measured time may exceed its bound by, on a machine busy with every other test.
const SLACK: Duration = Duration::from_secs(3);
/// How long an answer that needs nothing from the server may take, on such a machine.
const LOCAL_WITHIN: Duration = Duration::from_secs(2);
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

/// Content no two calls with different seeds share.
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
        .env_remove("LORE_MOUNT_READ_TIMEOUT_SECS")
        .env_remove("LORE_RECONNECT_MAX_ATTEMPTS")
        .env_remove("XDG_RUNTIME_DIR");
    command
}

/// What a read of a file through the mount came to, and how long it took.
struct Read {
    outcome: std::io::Result<Vec<u8>>,
    took: Duration,
}

fn read(path: &Path) -> Read {
    let started = Instant::now();
    let outcome = fs::read(path);
    Read {
        outcome,
        took: started.elapsed(),
    }
}

/// A server, a repository on it seeded by the full checkout of its author, and a lazy
/// workspace of it: a bare clone, the overlay the mount keeps written files in, and the
/// process serving the mount.
struct Lab {
    // Dropped in this order: the mount goes before the server it reads from, and both
    // before the directory they live in.
    provider: Option<Child>,
    server: Server,
    files: Vec<(&'static str, Vec<u8>)>,
    author: PathBuf,
    repository: PathBuf,
    view: PathBuf,
    overlay: PathBuf,
    base: PathBuf,
    _dir: tempfile::TempDir,
}

impl Lab {
    /// `None` when FUSE is unavailable and the test must be skipped. `cache` mounts with
    /// `lore --cache mount`, which keeps what was read in the repository's local store.
    fn mounted(cache: bool) -> Option<Self> {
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
        let url = format!("{}/outage", server.address);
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
        let files: Vec<(&'static str, Vec<u8>)> = vec![
            ("warm.bin", bytes(1, 300 * 1024)),
            ("cold-a.bin", bytes(2, 300 * 1024)),
            ("cold-b.bin", bytes(3, 300 * 1024)),
            ("cold-c.bin", bytes(4, 2 * 1024 * 1024 + 17)),
            ("deep/er/cold-d.bin", bytes(5, 70 * 1024)),
        ];
        for (path, content) in &files {
            let target = author.join(path);
            fs::create_dir_all(target.parent().expect("parent")).expect("create directory");
            fs::write(target, content).expect("write seed file");
        }
        for args in [
            &["stage", "--scan", "."][..],
            &["commit", "seed"],
            &["push"],
        ] {
            let output = lore(&base, &author).args(args).output().expect("run lore");
            assert!(
                output.status.success(),
                "lore {args:?} failed:\n{}",
                text(&output)
            );
        }
        let repository = lazy.join("repository");
        let clone = lore(&base, &lazy)
            .args(["clone", "--bare", &url])
            .arg(&repository)
            .output()
            .expect("run lore clone");
        assert!(
            clone.status.success(),
            "lore clone --bare:\n{}",
            text(&clone)
        );
        let mut lab = Self {
            provider: None,
            server,
            files,
            author,
            repository,
            view: lazy.join("view"),
            overlay: lazy.join("overlay"),
            base,
            _dir: dir,
        };
        lab.mount(cache);
        Some(lab)
    }

    fn provider_log(&self) -> PathBuf {
        self.repository.with_extension("provider.log")
    }

    fn mount(&mut self, cache: bool) {
        let log = fs::File::create(self.provider_log()).expect("provider log");
        let mut command = lore(&self.base, &self.repository);
        // With the mount's reconnect attempts in its log, not only its errors.
        command.args(["--log-level", "info"]);
        if cache {
            command.arg("--cache");
        }
        let mut provider = command
            .arg("mount")
            .arg(&self.view)
            .arg("--backing")
            .arg(&self.overlay)
            .env(
                "LORE_MOUNT_READ_TIMEOUT_SECS",
                READ_TIMEOUT.as_secs().to_string(),
            )
            .env(
                "LORE_RECONNECT_MAX_ATTEMPTS",
                RECONNECT_ATTEMPTS.to_string(),
            )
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

    fn committed(&self, path: &str) -> &[u8] {
        &self
            .files
            .iter()
            .find(|(file, _)| *file == path)
            .expect("a seeded file")
            .1
    }

    /// Read a file through the mount that the server must answer for: it holds the
    /// committed bytes, and the read took no longer than a read is given.
    fn reads(&self, path: &str) -> Duration {
        let read = read(&self.view.join(path));
        let content = read.outcome.unwrap_or_else(|err| {
            panic!(
                "{path} did not read after {:?}: {err}\n{}",
                read.took,
                self.log()
            )
        });
        assert!(
            content == self.committed(path),
            "{path} read {} bytes that are not the committed ones",
            content.len()
        );
        assert!(
            read.took <= READ_TIMEOUT + SLACK,
            "{path} took {:?} to read",
            read.took
        );
        read.took
    }

    /// Read a file through the mount that the server cannot be asked for: the read fails
    /// with `EIO`, returns no content, and within the read timeout.
    fn fails(&self, path: &str) -> Duration {
        let read = read(&self.view.join(path));
        match read.outcome {
            Ok(content) => panic!(
                "{path} read {} bytes with the server away (the committed ones: {})",
                content.len(),
                content == self.committed(path)
            ),
            Err(err) => assert_eq!(
                err.raw_os_error(),
                Some(EIO),
                "{path} failed after {:?} with {err}",
                read.took
            ),
        }
        assert!(
            read.took <= READ_TIMEOUT + SLACK,
            "{path} took {:?} to fail, with a read timeout of {READ_TIMEOUT:?}\n{}",
            read.took,
            self.log()
        );
        read.took
    }

    /// Run a command of the lazy workspace, which the process serving the mount answers.
    fn run(&self, args: &[&str]) -> (Output, Duration) {
        let started = Instant::now();
        let output = lore(&self.base, &self.repository)
            .args(args)
            .output()
            .expect("run lore");
        (output, started.elapsed())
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

/// A default mount, with nothing but reads through the outage. Reads of files never read
/// before fail in time for as long as the server is away, which is longer than the
/// reconnect attempts of a transfer last; a file in the overlay reads all the while, also
/// while another read waits for the server; and with the server back the same mount reads
/// every file.
#[test]
fn reads_fail_in_time_through_an_outage_and_the_mount_reads_again_after_it() {
    let Some(mut lab) = Lab::mounted(false) else {
        return;
    };
    lab.reads("warm.bin");
    let note = b"written through the mount\n";
    fs::write(lab.view.join("note.txt"), note).expect("write through the mount");
    assert!(
        lab.overlay.join("note.txt").is_file(),
        "the overlay holds the written file"
    );

    lab.server.kill();
    let killed = Instant::now();

    // The first read to need the server: it fails once the read timeout is up, not when
    // the transport's own timers are, and the mount says why.
    let first = lab.fails("cold-a.bin");
    eprintln!("first read of a file never read, with the server away: failed in {first:?}");
    assert!(
        lab.log()
            .contains("vfs projected read failed for cold-a.bin: Disconnected from server"),
        "the mount's log names the file and the cause:\n{}",
        lab.log()
    );

    // What the overlay holds reads while another read waits for the server.
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| lab.fails("cold-b.bin"));
        std::thread::sleep(Duration::from_millis(300));
        let local = read(&lab.view.join("note.txt"));
        assert_eq!(
            local.outcome.expect("the overlay's file reads"),
            note,
            "the overlay's file"
        );
        assert!(
            local.took <= LOCAL_WITHIN,
            "the overlay's file took {:?} to read during the outage",
            local.took
        );
        let waited = waiting.join().expect("the waiting read");
        eprintln!(
            "overlay file read in {:?} while a read of a file never read waited {waited:?}",
            local.took
        );
        assert!(
            waited > local.took,
            "the read that needed the server ({waited:?}) was still waiting when the \
             overlay's file had read ({:?})",
            local.took
        );
    });

    // The outage goes on for longer than a transfer's reconnect attempts last. Every read
    // that needs the server keeps failing in time, and what is local keeps reading.
    let mut failed = 2;
    while killed.elapsed() < ATTEMPTS_SPENT_AFTER + Duration::from_secs(5) {
        for path in ["cold-a.bin", "deep/er/cold-d.bin", "cold-c.bin"] {
            let took = lab.fails(path);
            failed += 1;
            eprintln!(
                "{:>5.1} s into the outage: {path} failed in {took:?}",
                killed.elapsed().as_secs_f32()
            );
        }
        let local = read(&lab.view.join("note.txt"));
        assert_eq!(local.outcome.expect("the overlay's file reads"), note);
        assert!(local.took <= LOCAL_WITHIN, "overlay read: {:?}", local.took);
    }
    let log = lab.log();
    let attempts = log.matches("Reconnecting to").count();
    eprintln!(
        "{failed} reads failed over {:?} of outage; the mount logged {attempts} reconnect \
         attempts",
        killed.elapsed()
    );
    assert!(
        attempts > RECONNECT_ATTEMPTS as usize + 1,
        "the mount kept trying to reconnect after a transfer's {RECONNECT_ATTEMPTS} retries \
         were spent ({attempts} attempts logged):\n{log}"
    );

    lab.server_back();
    let back = Instant::now();
    // The same mount, with no remount: the first read after the server is back.
    let took = lab.reads("cold-a.bin");
    eprintln!(
        "server back: cold-a.bin read through the same mount in {took:?}, {:?} after the \
         server answered again",
        back.elapsed()
    );
    for path in ["cold-b.bin", "cold-c.bin", "deep/er/cold-d.bin", "warm.bin"] {
        let took = lab.reads(path);
        eprintln!("server back: {path} read in {took:?}");
    }
    lab.unmount();
}

/// A mount started with `lore --cache mount`. A file read before the outage reads from the
/// local store during it, past the kernel's cache. A `lore sync` answered by the process
/// serving the mount spends a transfer's reconnect attempts and fails as disconnected, where
/// `lore --offline sync` answers from what is local; neither ends the mount, which reads the
/// files never read once the server is back.
#[test]
fn a_cached_file_reads_through_an_outage_that_spends_the_reconnect_attempts() {
    let Some(mut lab) = Lab::mounted(true) else {
        return;
    };
    lab.reads("warm.bin");

    lab.server.kill();
    let killed = Instant::now();

    // Past the kernel's page cache: the process serving the mount answers this read.
    let direct = |path: &str| {
        let started = Instant::now();
        let output = Command::new("dd")
            .arg(format!("if={}", lab.view.join(path).display()))
            .args(["iflag=direct", "bs=1048576", "status=none"])
            .output()
            .expect("run dd");
        (output, started.elapsed())
    };
    let (cached, took) = direct("warm.bin");
    assert!(
        cached.status.success(),
        "warm.bin did not read from the local store: {}\n{}",
        text(&cached),
        lab.log()
    );
    assert!(
        cached.stdout == lab.committed("warm.bin"),
        "warm.bin read {} bytes that are not the committed ones",
        cached.stdout.len()
    );
    assert!(took <= LOCAL_WITHIN, "warm.bin took {took:?} to read");
    eprintln!("file in the --cache store, server away: read in {took:?}");

    let first = lab.fails("cold-a.bin");
    eprintln!("file never read, server away: failed in {first:?}");

    // The cached file reads while a read of another waits for the server.
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| lab.fails("cold-b.bin"));
        std::thread::sleep(Duration::from_millis(300));
        let (cached, took) = direct("warm.bin");
        assert!(cached.status.success(), "warm.bin: {}", text(&cached));
        assert!(cached.stdout == lab.committed("warm.bin"));
        assert!(took <= LOCAL_WITHIN, "warm.bin took {took:?} to read");
        let waited = waiting.join().expect("the waiting read");
        eprintln!(
            "cached file read in {took:?} while a read of a file never read waited {waited:?}"
        );
        assert!(waited > took);
    });

    // A command that must ask the server. It makes a transfer's reconnect attempts, all of
    // them, and fails with the cause and the exit code of a lost connection.
    let (sync, took) = lab.run(&["sync"]);
    let said = text(&sync);
    eprintln!(
        "lore sync through the mount, server away: {:?} in {took:?}",
        sync.status
    );
    assert_eq!(sync.status.code(), Some(6), "lore sync:\n{said}");
    assert!(
        said.contains("Disconnected from server") && !said.contains("Already on"),
        "lore sync names the cause and claims nothing:\n{said}"
    );
    let (offline, _) = lab.run(&["--offline", "sync"]);
    let said = text(&offline);
    assert!(offline.status.success(), "lore --offline sync:\n{said}");
    assert!(
        said.contains("latest local revision") && said.contains("the server was not asked"),
        "lore --offline sync says its answer is local:\n{said}"
    );

    // The connection whose attempts were spent is not the mount's last.
    let after = lab.fails("cold-a.bin");
    eprintln!("after the reconnect attempts were spent: cold-a.bin failed in {after:?}");
    let (cached, took) = direct("warm.bin");
    assert!(cached.status.success() && cached.stdout == lab.committed("warm.bin"));
    assert!(took <= LOCAL_WITHIN, "warm.bin took {took:?} to read");

    lab.server_back();
    eprintln!("server back after {:?} of outage", killed.elapsed());
    for path in [
        "cold-a.bin",
        "cold-b.bin",
        "deep/er/cold-d.bin",
        "cold-c.bin",
    ] {
        let took = lab.reads(path);
        eprintln!("server back: {path} read through the same mount in {took:?}");
    }
    let (sync, _) = lab.run(&["sync"]);
    let said = text(&sync);
    assert!(
        sync.status.success(),
        "lore sync with the server back:\n{said}"
    );
    assert!(
        said.contains("latest revision") && !said.contains("local"),
        "lore sync answers for the server again:\n{said}"
    );
    lab.unmount();
}
