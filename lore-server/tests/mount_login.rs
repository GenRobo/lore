// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(all(target_os = "linux", feature = "vfs"))]
// A test says on stderr why it was skipped, and what it measured.
#![allow(clippy::disallowed_macros)]

//! A lazy workspace, and `sync`, when the login they run on stops being good: against an
//! origin in tenant mode, with authorization on end to end.
//!
//! A FUSE mount of a revision on the origin outlives the login it was made with. Once the
//! login has expired, a read that needs the server fails, and the mount says that the login
//! has expired and which command renews it. When another process has logged in again, the
//! same mount reads again, without a remount, and returns the committed bytes. A login that
//! is still good but grants nothing on the repository is a permission error, and is not
//! reported as expired.
//!
//! The mount is made in this process, over the real FUSE device, with the client's own
//! transport and credential store. The other process is this test binary started again to
//! store a login, as `lore auth login` does.

mod support;

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use lore_base::error::NoRemote;
use lore_base::log::LoreLogLevel;
use lore_base::runtime::LORE_CONTEXT;
use lore_base::runtime::runtime;
use lore_base::types::Context;
use lore_base::types::Hash;
use lore_revision::branch;
use lore_revision::commit;
use lore_revision::commit::CommitOptions;
use lore_revision::file;
use lore_revision::interface::ExecutionContext;
use lore_revision::interface::LoreArray;
use lore_revision::interface::LoreGlobalArgs;
use lore_revision::interface::LoreString;
use lore_revision::lore::RepositoryId;
use lore_revision::node::NodeFlags;
use lore_revision::relay::EventDispatcher;
use lore_revision::repository;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryFormat;
use lore_revision::revision::sync;
use lore_revision::stage;
use lore_revision::stage::StageOptions;
use lore_revision::state::State;
use lore_revision::vfs::fuse::LoreFuse;
use lore_revision::vfs::fuse::VfsMountOptions;
use lore_transport::ProtocolError;
use support::Origin;
use support::client;
use support::client_environment;
use support::connect;
use support::deploy;
use support::developer;
use support::exchange_policy;
use support::grid_token;
use support::set_exchange_policy;
use support::store_identity;
use support::unix_now;

/// `EIO`, what a read through the mount fails with when its content cannot be had.
const EIO: i32 = 5;
/// How long the login a mount is made with lasts.
const LOGIN_TTL: u64 = 8;
/// How long a read that fails for want of a login may take: it asks nothing of anyone.
const REFUSED_WITHIN: Duration = Duration::from_secs(10);
/// Names the login to store, for the process started to store it (see
/// [`log_in_from_another_process`]): `<auth url>|<identity>`.
const LOGIN_REQUEST: &str = "LORE_TEST_STORE_LOGIN";

/// Everything Lore has logged in this process, at any level.
static LOGGED: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn capture_log(level: LoreLogLevel, _location: &str, message: &str) {
    LOGGED
        .lock()
        .expect("captured log")
        .push(format!("[{level}] {message}"));
}

fn capture_logs() {
    lore_base::log::set_log_callback(Some(capture_log));
    lore_base::log::set_log_level(LoreLogLevel::Debug);
}

/// The logged lines that hold every one of `parts`.
fn logged(parts: &[&str]) -> Vec<String> {
    LOGGED
        .lock()
        .expect("captured log")
        .iter()
        .filter(|line| parts.iter().all(|part| line.contains(part)))
        .cloned()
        .collect()
}

fn fuse_available() -> bool {
    let available = Path::new("/dev/fuse").exists();
    if !available {
        eprintln!("skipping: FUSE is not available (/dev/fuse is required)");
    }
    available
}

/// A directory of this test's own, removed when dropped.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "lore-mount-login-{name}-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        std::fs::create_dir_all(&path).expect("scratch directory");
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Content that depends only on `seed`.
fn bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut content = Vec::with_capacity(len + 8);
    while content.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        content.extend_from_slice(&state.to_le_bytes());
    }
    content.truncate(len);
    content
}

/// A repository committed straight into the origin's stores, and the bytes of its files.
struct Seeded {
    repository: RepositoryId,
    revision: Hash,
    branch: Context,
    files: Vec<(String, Vec<u8>)>,
}

impl Seeded {
    fn file(&self, name: &str) -> &[u8] {
        &self
            .files
            .iter()
            .find(|(file, _)| file == name)
            .expect("a seeded file")
            .1
    }
}

/// Commit `count` files into a new repository in the origin's stores, as a client that has
/// those stores for its own would.
fn seed(origin: &Origin, count: usize) -> Seeded {
    let repository_id: RepositoryId = rand::random();
    let scratch = Scratch::new("seed");
    let path = scratch.0.clone();
    let files: Vec<(String, Vec<u8>)> = (0..count)
        .map(|index| {
            (
                format!("file-{index}.bin"),
                bytes(index as u64 + 1, 150 * 1024 + index),
            )
        })
        .collect();
    for (name, content) in &files {
        std::fs::write(path.join(name), content).expect("write a seed file");
    }
    let execution = Arc::new(ExecutionContext::new_client_with_user_id(
        LoreGlobalArgs::default(),
        EventDispatcher::no_dispatch(),
        "seed".to_string(),
    ));
    let branch: Context = rand::random();
    let revision = runtime().block_on(LORE_CONTEXT.scope(execution, async {
        let token = repository::RepositoryWriteToken::acquire(path.as_path()).await;
        let created = repository::create_local(
            path.as_path(),
            &token,
            repository_id,
            branch,
            branch::DEFAULT_DEFAULT_NAME.to_string(),
            repository::RepositoryConfig::default(),
            false,
        )
        .await
        .expect("initialize the seed repository");
        let repository = Arc::new(
            RepositoryContext::new(
                Some(path.clone()),
                origin.immutable_store.clone(),
                origin.mutable_store.clone(),
                repository_id,
                created.instance_id,
                Err(ProtocolError::from(NoRemote)),
                Arc::default(),
                RepositoryFormat::Lore,
            )
            .with_write_token(token.share()),
        );
        lore_revision::instance::store_current_anchor_branch(&repository, branch)
            .await
            .expect("store the anchor branch");
        file::stage::stage(
            repository.clone(),
            &token,
            LoreArray::from_vec(vec![LoreString::from(path.as_path())]),
            StageOptions {
                case_change: stage::StageCaseChange::Error,
                node_flags: NodeFlags::NoFlags,
                file_id: None,
                no_children: false,
                scan: true,
            },
        )
        .await
        .expect("stage the seed files");
        Box::pin(commit::commit(
            repository,
            &token,
            CommitOptions::new("seed".to_string()),
        ))
        .await
        .expect("commit the seed files")
    }));
    Seeded {
        repository: repository_id,
        revision,
        branch,
        files,
    }
}

/// A client of the origin with an empty local store, at the seeded revision, served over
/// FUSE. Unmounts when dropped.
struct Mounted {
    // Dropped first: the mount goes before the directories under it.
    _session: Box<dyn std::any::Any>,
    mountpoint: Scratch,
    _overlay: Scratch,
    _opened: Opened,
}

impl Mounted {
    fn path(&self, name: &str) -> PathBuf {
        self.mountpoint.0.join(name)
    }
}

/// A client's view of the seeded revision, with a local store that starts empty.
struct Opened {
    repository: Arc<RepositoryContext>,
    state: Arc<State>,
    execution: Arc<ExecutionContext>,
    _token: repository::RepositoryWriteToken,
    _scratch: Scratch,
}

/// Connect as `identity` and open the seeded revision: the state is fetched from the origin.
fn open(origin: &Origin, seeded: &Seeded, identity: &str) -> Result<Opened, String> {
    let remote = format!("lore://127.0.0.1:{}", origin.port);
    let (execution, _) = client(identity);
    let scratch = Scratch::new("reader");
    let opened = runtime().block_on(LORE_CONTEXT.scope(execution.clone(), async {
        let connection = connect(&remote, identity, seeded.repository).await;
        let token = repository::RepositoryWriteToken::acquire(scratch.0.as_path()).await;
        let (immutable_store, mutable_store) = support::client_stores().await;
        let repository = Arc::new(
            RepositoryContext::new(
                None,
                immutable_store,
                mutable_store,
                seeded.repository,
                lore_revision::instance::InstanceId::default(),
                Ok(connection),
                Arc::default(),
                RepositoryFormat::Lore,
            )
            .with_write_token(token.share()),
        );
        let state = State::deserialize(repository.clone(), seeded.revision)
            .await
            .map_err(|err| err.to_string())?;
        // Where this workspace is, as a clone records it.
        lore_revision::instance::store_current_anchor_branch(&repository, seeded.branch)
            .await
            .map_err(|err| err.to_string())?;
        lore_revision::instance::store_current_anchor(&repository, seeded.revision)
            .await
            .map_err(|err| err.to_string())?;
        Ok::<_, String>((repository, state, token))
    }));
    opened.map(|(repository, state, token)| Opened {
        repository,
        state,
        execution,
        _token: token,
        _scratch: scratch,
    })
}

fn mount(origin: &Origin, seeded: &Seeded, identity: &str) -> Mounted {
    let opened = open(origin, seeded, identity).expect("fetch the revision state");
    let mountpoint = Scratch::new("mount");
    let overlay = Scratch::new("overlay");
    let session = LoreFuse::new(
        opened.repository.clone(),
        opened.state.clone(),
        None,
        Some(overlay.0.clone()),
        opened.execution.clone(),
    )
    .with_mount_options(VfsMountOptions {
        read_only: true,
        ..VfsMountOptions::default()
    })
    .spawn(&mountpoint.0)
    .expect("mount over FUSE");
    // Wait for the kernel to list the mount, which asks nothing of the projection.
    let path = mountpoint.0.to_string_lossy().into_owned();
    for _ in 0..100 {
        let mounts = std::fs::read_to_string("/proc/self/mounts").unwrap_or_default();
        if mounts
            .lines()
            .any(|line| line.split(' ').nth(1) == Some(path.as_str()))
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Mounted {
        _session: Box::new(session),
        mountpoint,
        _overlay: overlay,
        _opened: opened,
    }
}

/// Read a file through the mount: it holds the committed bytes.
fn reads(mounted: &Mounted, seeded: &Seeded, name: &str) -> Duration {
    let started = Instant::now();
    let content = std::fs::read(mounted.path(name))
        .unwrap_or_else(|err| panic!("{name} did not read: {err}"));
    assert!(
        content == seeded.file(name),
        "{name} read {} bytes that are not the committed ones",
        content.len()
    );
    started.elapsed()
}

/// Read a file through the mount that cannot be had: `EIO`, no content, and in time.
fn fails(mounted: &Mounted, name: &str) -> Duration {
    let started = Instant::now();
    let error = std::fs::read(mounted.path(name))
        .map(|content| content.len())
        .expect_err("a file was read without a good login");
    let took = started.elapsed();
    assert_eq!(
        error.raw_os_error(),
        Some(EIO),
        "{name} failed with {error}"
    );
    assert!(took <= REFUSED_WITHIN, "{name} took {took:?} to fail");
    took
}

/// Not a test of its own: the process a test starts to log in again, as a user running
/// `lore auth login` in another terminal would. It stores a fresh login for the identity
/// [`LOGIN_REQUEST`] names in the credential store both processes share, and does nothing
/// when run with the other tests.
#[test]
fn log_in_from_another_process() {
    let Ok(request) = std::env::var(LOGIN_REQUEST) else {
        return;
    };
    let (auth_url, identity) = request.split_once('|').expect("auth url and identity");
    runtime().block_on(store_identity(auth_url, identity, &developer(identity)));
}

/// Start this test binary again to store a fresh login for `identity`.
fn log_in_again_in_another_process(auth_url: &str, identity: &str) {
    let output = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args(["--exact", "log_in_from_another_process", "--nocapture"])
        .env(LOGIN_REQUEST, format!("{auth_url}|{identity}"))
        .output()
        .expect("start the process that logs in");
    assert!(
        output.status.success(),
        "the process that logs in failed:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn first_branch_create_after_another_process_logs_in_uses_the_fresh_login() {
    client_environment();
    let origin = runtime().block_on(Origin::start());
    let remote = format!("grpc://127.0.0.1:{}", origin.port);
    let repository: RepositoryId = rand::random();
    runtime().block_on(origin.seed(repository, "writer-login"));
    let identity = "writer-login";
    let (execution, _) = client(identity);

    runtime().block_on(LORE_CONTEXT.scope(execution, async {
        set_exchange_policy(&origin.broker.url, |policy| policy.ttl = 600);
        let login = grid_token(
            identity,
            "github",
            false,
            &[("urc-*", &["read", "write"])],
            LOGIN_TTL,
        );
        store_identity(&origin.broker.url, identity, &login).await;

        // Push keeps two gRPC clients: revision writes use a scoped grant; repository
        // metadata lookup uses the login. Neither may need the minute refresher.
        tokio::time::timeout(Duration::from_secs(30), async {
            let connection = connect(&remote, identity, repository).await;
            let catalog = connection.repository().await.expect("repository service");
            let metadata = catalog
                .query(Some(repository), None)
                .await
                .expect("metadata with original login");
            let revision = connection
                .revision(repository)
                .await
                .expect("revision service");
            revision
                .branch_create(rand::random(), "before", "", identity, &[])
                .await
                .expect("write with the original login");
            let issued = exchange_policy(&origin.broker.url).issued;
            tokio::time::sleep(Duration::from_secs(LOGIN_TTL + 1)).await;
            log_in_again_in_another_process(&origin.broker.url, identity);

            // No sync, merge, reconnect, or retry between the login and this mutation.
            let branch = rand::random();
            revision
                .branch_create(branch, "after", "", identity, &[])
                .await
                .expect("the first write after login");
            // The verifier allows clock leeway. A write accepted with the old session token
            // inside that window is not evidence that this process picked up the login.
            assert_eq!(exchange_policy(&origin.broker.url).issued, issued + 1);
            let visible = catalog
                .query(Some(repository), None)
                .await
                .expect("metadata with fresh login");
            assert_eq!(visible.metadata, metadata.metadata);
            assert_eq!(
                revision
                    .branch_query(None, Some("after"))
                    .await
                    .expect("remote branch")
                    .id,
                branch
            );
        })
        .await
        .expect("the writer must not wait for the periodic refresh");
    }));
}

#[test]
fn a_mount_names_an_expired_login_and_reads_again_once_another_process_logs_in() {
    if !fuse_available() {
        return;
    }
    client_environment();
    capture_logs();
    let origin = runtime().block_on(Origin::start_with_quic());
    let seeded = seed(&origin, 6);
    let remote = format!("lore://127.0.0.1:{}", origin.port);
    let command = format!("`lore auth login {remote}`");
    let identity = "mount-login-expiry";

    // A login that lasts seconds. The session tokens exchanged for it never outlive it.
    set_exchange_policy(&origin.broker.url, |policy| policy.ttl = 600);
    let expires = unix_now() + LOGIN_TTL;
    let login = grid_token(
        identity,
        "github",
        false,
        &[("urc-*", &["read", "write"])],
        LOGIN_TTL,
    );
    runtime().block_on(store_identity(&origin.broker.url, identity, &login));

    let mounted = mount(&origin, &seeded, identity);
    let took = reads(&mounted, &seeded, "file-0.bin");
    eprintln!("login live: file-0.bin read in {took:?}");
    assert!(
        logged(&[&remote, "expired"]).is_empty(),
        "nothing is said of the login while it is good: {:?}",
        logged(&[&remote, "expired"])
    );

    // The login expires while the mount serves.
    let wait = (expires + 2).saturating_sub(unix_now());
    std::thread::sleep(Duration::from_secs(wait));
    let took = fails(&mounted, "file-1.bin");
    eprintln!("login expired: file-1.bin failed in {took:?}");
    let said = logged(&[&remote, "has expired", &command]);
    assert!(
        !said.is_empty(),
        "the mount names the expired login and the command that renews it; it logged:\n{}",
        logged(&[]).join("\n")
    );
    eprintln!("the mount logged: {}", said[0]);
    assert!(
        !logged(&["file-1.bin", "Not authenticated"]).is_empty(),
        "the failed read is logged as not authenticated:\n{}",
        logged(&["file-1.bin"]).join("\n")
    );
    // Still expired, still failing, and still no bytes.
    fails(&mounted, "file-2.bin");

    // Another process logs in again. The mount is not told, and is not remounted.
    log_in_again_in_another_process(&origin.broker.url, identity);
    for name in ["file-1.bin", "file-2.bin", "file-3.bin"] {
        let took = reads(&mounted, &seeded, name);
        eprintln!(
            "logged in again from another process: {name} read through the same mount in {took:?}"
        );
    }
}

#[test]
fn a_mount_reports_a_missing_grant_as_a_permission_error_not_an_expired_login() {
    if !fuse_available() {
        return;
    }
    client_environment();
    capture_logs();
    let origin = runtime().block_on(Origin::start_with_quic());
    let seeded = seed(&origin, 4);
    let remote = format!("lore://127.0.0.1:{}", origin.port);
    let other: RepositoryId = rand::random();

    // A good login that was never granted this repository: opening the revision is refused
    // for the grant.
    let stranger = "mount-login-stranger";
    set_exchange_policy(&origin.broker.url, |policy| policy.ttl = 3);
    runtime().block_on(store_identity(
        &origin.broker.url,
        stranger,
        &deploy(stranger, &[other]),
    ));
    let refused = open(&origin, &seeded, stranger)
        .map(|_| ())
        .expect_err("a login without a grant on the repository opened it");
    eprintln!("no grant on the repository: opening it failed with: {refused}");
    assert!(
        refused.contains("Not authorized"),
        "a missing grant is a permission error: {refused}"
    );

    // A mount made on a good login, whose grant is then gone while the login stays good:
    // the session tokens last three seconds, and the next exchange is refused.
    let identity = "mount-login-grant";
    runtime().block_on(store_identity(
        &origin.broker.url,
        identity,
        &developer(identity),
    ));
    let mounted = mount(&origin, &seeded, identity);
    reads(&mounted, &seeded, "file-0.bin");
    runtime().block_on(store_identity(
        &origin.broker.url,
        identity,
        &deploy(identity, &[other]),
    ));
    std::thread::sleep(Duration::from_secs(5));
    let took = fails(&mounted, "file-1.bin");
    eprintln!("grant gone, login good: file-1.bin failed in {took:?}");
    assert!(
        !logged(&["file-1.bin", "Not authorized"]).is_empty(),
        "the failed read is logged as a permission error:\n{}",
        logged(&["file-1.bin"]).join("\n")
    );
    let blamed = logged(&[&remote, "lore auth login"]);
    assert!(
        blamed.is_empty(),
        "a login that is good is not reported as expired or missing: {blamed:?}"
    );
}

#[test]
fn sync_names_an_expired_login_and_the_command_that_renews_it() {
    client_environment();
    capture_logs();
    let origin = runtime().block_on(Origin::start_with_quic());
    let remote = format!("lore://127.0.0.1:{}", origin.port);
    let command = format!("`lore auth login {remote}`");
    let identity = "sync-login-expiry";
    let repository_id: RepositoryId = rand::random();
    let scratch = Scratch::new("sync");
    let path = scratch.0.clone();
    std::fs::write(path.join("file.txt"), b"a revision of this checkout\n").expect("write");

    set_exchange_policy(&origin.broker.url, |policy| policy.ttl = 600);
    let expires = unix_now() + LOGIN_TTL;
    let login = grid_token(
        identity,
        "github",
        false,
        &[("urc-*", &["read", "write"])],
        LOGIN_TTL,
    );
    runtime().block_on(store_identity(&origin.broker.url, identity, &login));

    // A checkout with a revision of its own, connected to the origin as `identity`. The
    // sync is the one `lore sync` runs: it must ask the server where the branch is.
    let command_context = |name: &str| {
        Arc::new(ExecutionContext::new_client_with_user_id(
            LoreGlobalArgs {
                correlation_id: name.to_string().into(),
                max_connections: 1,
                ..Default::default()
            },
            EventDispatcher::no_dispatch(),
            identity.to_string(),
        ))
    };
    let ask = sync::SyncOptions {
        ask_server: true,
        ..Default::default()
    };

    let execution = command_context("sync-login-live");
    let (token, branch, instance, stores) =
        runtime().block_on(LORE_CONTEXT.scope(execution.clone(), async {
            let branch: Context = rand::random();
            let token = repository::RepositoryWriteToken::acquire(path.as_path()).await;
            let created = repository::create_local(
                path.as_path(),
                &token,
                repository_id,
                branch,
                branch::DEFAULT_DEFAULT_NAME.to_string(),
                repository::RepositoryConfig::default(),
                false,
            )
            .await
            .expect("initialize the checkout");
            let stores = support::client_stores().await;
            (token, branch, created.instance_id, stores)
        }));
    let context = |connection| {
        Arc::new(
            RepositoryContext::new(
                Some(path.clone()),
                stores.0.clone(),
                stores.1.clone(),
                repository_id,
                instance,
                Ok(connection),
                Arc::default(),
                RepositoryFormat::Lore,
            )
            .with_write_token(token.share()),
        )
    };

    // While the login is good the server is asked, and has no such branch yet: the sync
    // settles on the revision the checkout has.
    let connection = runtime().block_on(LORE_CONTEXT.scope(execution, async {
        let connection = connect(&remote, identity, repository_id).await;
        let repository = context(connection.clone());
        lore_revision::instance::store_current_anchor_branch(&repository, branch)
            .await
            .expect("store the anchor branch");
        file::stage::stage(
            repository.clone(),
            &token,
            LoreArray::from_vec(vec![LoreString::from(path.as_path())]),
            StageOptions {
                case_change: stage::StageCaseChange::Error,
                node_flags: NodeFlags::NoFlags,
                file_id: None,
                no_children: false,
                scan: true,
            },
        )
        .await
        .expect("stage");
        Box::pin(commit::commit(
            repository.clone(),
            &token,
            CommitOptions::new("first".to_string()),
        ))
        .await
        .expect("commit");
        Box::pin(sync::sync(repository, &token, ask.clone()))
            .await
            .expect("sync asks the server while the login is good");
        connection
    }));
    assert!(
        logged(&[&remote, "lore auth login"]).is_empty(),
        "nothing is said of the login while it is good"
    );

    let wait = (expires + 2).saturating_sub(unix_now());
    std::thread::sleep(Duration::from_secs(wait));

    let expired = |error: sync::SyncError, said_before: usize| {
        assert!(
            error.is_not_authenticated(),
            "an expired login is `NotAuthenticated`: {error}"
        );
        assert_ne!(lore_error_set::FfiError::ffi_code(&error), 0);
        let said = logged(&[&remote, "has expired", &command]);
        assert!(
            said.len() > said_before,
            "sync names the expired login and the command that renews it; it logged:\n{}",
            logged(&[&remote]).join("\n")
        );
        eprintln!("sync logged: {}", said[said.len() - 1]);
        said.len()
    };

    // On a connection of its own, as a command started after the login expired. (A command
    // on a connection made while the login was good is refused a little later: the origin
    // allows a token's clock some leeway on gRPC calls.)
    lore_transport::remove_connection(connection);
    let execution = command_context("sync-login-expired");
    let refused = runtime().block_on(LORE_CONTEXT.scope(execution, async {
        let connection = connect(&remote, identity, repository_id).await;
        let repository = context(connection);
        Box::pin(sync::sync(repository, &token, ask.clone())).await
    }));
    let error = refused.expect_err("sync reported success without a login to ask the server with");
    eprintln!("sync started after the login expired: {error}");
    expired(error, 0);
}
