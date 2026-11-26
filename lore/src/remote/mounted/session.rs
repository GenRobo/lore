// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! The conversation between a CLI process and the process serving a mounted workspace.
//!
//! One connection carries one command. Frames are length-prefixed JSON, each bounded:
//!
//! 1. owner → caller: the owner's protocol and build
//! 2. caller → owner: the caller's protocol and build, then the request
//! 3. owner → caller: whether the request was admitted, and if not, why
//! 4. owner → caller: the command's events, then its result
//!
//! The owner serves one connection at a time, so commands are serialized, and a caller that
//! goes away after step 3 does not stop its command: the owner finishes it, flushes and
//! brings the projection up to date before it serves the next caller or shuts down.
use std::io;
use std::io::ErrorKind;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::LazyLock;
use std::thread;
use std::time::Duration;

use lore_base::fs::lock::FSLock;
use lore_base::log::LoreLogLevel;
use lore_base::version::LORE_BUILD_SHA;
use lore_base::version::lore_build_sha_is_unknown;
use lore_revision::event::LoreCompleteEventData;
use lore_revision::event::LoreEndEventData;
use lore_revision::event::LoreErrorDetail;
use lore_revision::event::LoreEvent;
use lore_revision::interface::LoreEventCallback;
use lore_revision::interface::LoreGlobalArgs;
use lore_revision::interface::LoreString;
use lore_revision::lore_warn;
use lore_revision::relay::EventDispatcher;
use lore_revision::repository::served::Owner;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::ipc;
use super::request;
use crate::remote::command::LoreCommand;
use crate::remote::message::MessageToClient;
use crate::remote::message::MessageToServer;

const REQUEST_LIMIT: usize = 1024 * 1024;
const EVENT_LIMIT: usize = 8 * 1024 * 1024;
const CONTROL_LIMIT: usize = 4096;
const IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Stack of the thread that runs the commands: what the CLI's own main thread has on
/// Linux, where the same commands otherwise run. Rust's 2 MiB default for a spawned thread
/// is not enough for them in an unoptimized build.
const COMMAND_STACK: usize = 8 * 1024 * 1024;
const MISMATCH: &str = "the mount is served by a different Lore build; run the command with \
                        the Lore that mounted it, or remount with this one";

/// Both peers must be the same build: the request and event types are this build's own
/// serde representation, not a versioned schema.
static PROTOCOL: LazyLock<String> =
    LazyLock::new(|| format!("lore-mounted/1/{}", LORE_BUILD_SHA.as_str()));

/// A serialization sink that refuses to grow past `max`, so an oversized frame is never
/// built in memory first.
struct Limited {
    data: Vec<u8>,
    max: usize,
}

impl Write for Limited {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.max - self.data.len() {
            return Err(io::Error::other("mounted workspace frame too large"));
        }
        self.data.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode(value: &impl Serialize, max: usize) -> io::Result<Vec<u8>> {
    let mut writer = Limited {
        data: Vec::new(),
        max,
    };
    serde_json::to_writer(&mut writer, value)?;
    Ok(writer.data)
}

async fn send(stream: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    timeout(IO_TIMEOUT, async {
        stream.write_u32(bytes.len() as u32).await?;
        stream.write_all(bytes).await
    })
    .await?
}

async fn receive<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
    max: usize,
) -> io::Result<T> {
    let len = stream.read_u32().await? as usize;
    if len > max {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "oversized mounted workspace frame",
        ));
    }
    let mut data = vec![0; len];
    stream.read_exact(&mut data).await?;
    Ok(serde_json::from_slice(&data)?)
}

/// The endpoint name for a repository: derived from where its metadata lives and nothing
/// else. In particular nothing in a working tree can name, move or redirect an endpoint.
/// Short enough for the most restrictive `sockaddr_un.sun_path`; the owner checks the full
/// path of every request against its own.
fn key(metadata: &Path) -> String {
    blake3::hash(metadata.as_os_str().as_encoded_bytes()).to_hex()[..32].to_owned()
}

/// An authenticated connection to the owner of the repository at `metadata`.
pub(crate) struct Client {
    stream: ipc::Client,
    metadata: PathBuf,
    cwd: PathBuf,
}

/// Connect to the process serving a mount of the repository `globals` names, if there is
/// one and commands of type `T` are sent to it.
///
/// `None` sends the caller down the ordinary path, which opens the repository under its
/// lock. That is always safe: a live owner holds that lock, so the command fails on it
/// rather than opening a second store, and a command that gets the lock has no owner to
/// disagree with.
// Resolving the repository path the user named is not repository-internal I/O.
#[allow(clippy::disallowed_methods)]
pub(crate) async fn connect<T: 'static>(globals: &LoreGlobalArgs) -> Option<Client> {
    if !request::routable::<T>() {
        return None;
    }
    let cwd = match globals.working_directory() {
        Some(cwd) => std::path::absolute(cwd).ok()?,
        None => std::env::current_dir().ok()?,
    };
    let path = lore_revision::util::path::make_absolute_from(globals.repository_path(), Some(&cwd))
        .ok()?;
    let metadata = std::fs::canonicalize(path).ok()?;
    let name = key(&metadata);
    let stream = timeout(FSLock::acquire_timeout(), ipc::connect(&name, &metadata))
        .await
        .ok()?
        .ok()?;
    Some(Client {
        stream,
        metadata,
        cwd,
    })
}

fn notify(callback: &LoreEventCallback, event: &LoreEvent) {
    if let Some(callback) = callback {
        callback(event);
    }
}

/// Run `command` in the mount owner and relay its events to `callback`. Every failure —
/// a refused request, a different build, an owner that goes away — completes the command
/// with an error. Nothing here retries: a command whose result was lost may have run.
pub(crate) async fn invoke(
    mut client: Client,
    mut globals: LoreGlobalArgs,
    command: LoreCommand,
    callback: LoreEventCallback,
) -> i32 {
    let result = async {
        request::check(&globals, &command)?;
        // The owner answers one caller at a time. Queue behind its current command for as
        // long as a command would wait for the repository lock.
        let hello: String = timeout(
            FSLock::acquire_timeout(),
            receive(&mut client.stream, CONTROL_LIMIT),
        )
        .await
        .map_err(|_elapsed| {
            io::Error::new(
                ErrorKind::TimedOut,
                "the mount owner is busy with another command; retry once it finishes",
            )
        })??;
        if lore_build_sha_is_unknown() || hello != *PROTOCOL {
            return Err(io::Error::other(MISMATCH));
        }
        globals.repository_path = LoreString::from_path(client.metadata);
        globals.working_directory = LoreString::from_path(client.cwd);
        send(&mut client.stream, &encode(&*PROTOCOL, CONTROL_LIMIT)?).await?;
        let request = encode(&MessageToServer { globals, command }, REQUEST_LIMIT)?;
        send(&mut client.stream, &request).await?;
        let admitted: Result<(), String> = receive(&mut client.stream, CONTROL_LIMIT).await?;
        admitted.map_err(io::Error::other)?;

        // From here on the command is running. Deliver its terminal pair exactly once, and
        // only when the owner confirmed the same status as the result.
        let lost = |err: io::Error| {
            io::Error::other(format!(
                "the connection to the mount owner was lost before the command's result \
                 arrived ({err}); the command may have completed — check `lore status`"
            ))
        };
        let mut complete = None;
        loop {
            match receive(&mut client.stream, EVENT_LIMIT)
                .await
                .map_err(lost)?
            {
                MessageToClient::Event(LoreEvent::Complete(data)) => complete = Some(data),
                MessageToClient::Event(LoreEvent::End(_)) => (),
                MessageToClient::Event(event) => notify(&callback, &event),
                MessageToClient::ApiResult(status) => {
                    return complete
                        .filter(|data| data.status == status)
                        .ok_or_else(|| {
                            io::Error::other("inconsistent mounted workspace completion")
                        });
                }
            }
        }
    }
    .await;
    let complete = result.unwrap_or_else(|err| {
        let message = format!("Mounted workspace command failed: {err}");
        notify(
            &callback,
            &LoreEvent::Log(EventDispatcher::make_log(
                LoreLogLevel::Error,
                message.clone(),
            )),
        );
        LoreCompleteEventData {
            status: -1,
            error: LoreErrorDetail {
                error_code: -1,
                message: message.into(),
                ..Default::default()
            },
        }
    });
    let status = complete.status;
    notify(&callback, &LoreEvent::Complete(complete));
    notify(&callback, &LoreEvent::End(LoreEndEventData::default()));
    status
}

/// Wire-compatible with [`MessageToClient::Event`] without copying the event, which can be
/// large and can borrow the callback's buffers.
#[derive(Serialize)]
enum BorrowedEvent<'a> {
    Event(&'a LoreEvent),
}

async fn execute(
    stream: &mut (impl AsyncWrite + Unpin),
    owner: Arc<Owner>,
    message: MessageToServer,
) -> io::Result<()> {
    let (frames, mut pending) = mpsc::channel(2);
    // The errors the command has logged for its caller: see `call::mounted_call`.
    let told = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let errors = told.clone();
    let callback: LoreEventCallback = Some(Box::new(move |event| {
        if matches!(event, LoreEvent::End(_)) || frames.is_closed() {
            return;
        }
        if let LoreEvent::Log(log) = event
            && log.level == LoreLogLevel::Error
        {
            errors.lock().push(log.message.to_string());
        }
        let frame = encode(&BorrowedEvent::Event(event), EVENT_LIMIT);
        // Events are emitted synchronously from the multi-threaded runtime. Hold at most
        // two serialized frames, and wait for the caller to take one without stalling a
        // runtime worker.
        tokio::task::block_in_place(|| {
            let _ = frames.blocking_send(frame);
        });
    }));
    let forward = async move {
        while let Some(frame) = pending.recv().await {
            send(stream, &frame?).await?;
        }
        Ok::<_, io::Error>(stream)
    };
    // A caller that stops reading only ends the forwarding. The admitted command runs to
    // the end, through the provider's reconciliation and the store flush. Its future is
    // large; keep it off this thread's stack.
    let fence = request::fence(&message.command);
    let command = Box::pin(crate::call::mounted_scope(
        owner,
        fence,
        told,
        message.invoke(callback),
    ));
    let (status, stream) = tokio::join!(command, forward);
    let result = encode(&MessageToClient::ApiResult(status), CONTROL_LIMIT)?;
    send(stream?, &result).await
}

async fn admit(
    stream: &mut ipc::Server,
    metadata: &Path,
    root: &Path,
    mountpoint: &Path,
) -> io::Result<io::Result<MessageToServer>> {
    send(stream, &encode(&*PROTOCOL, CONTROL_LIMIT)?).await?;
    let caller: String = timeout(IO_TIMEOUT, receive(stream, CONTROL_LIMIT)).await??;
    if caller != *PROTOCOL {
        return Ok(Err(io::Error::other(MISMATCH)));
    }
    let request: request::Request = timeout(IO_TIMEOUT, receive(stream, REQUEST_LIMIT)).await??;
    Ok(request.prepare(metadata, root, mountpoint))
}

async fn serve(
    mut listener: ipc::Listener,
    owner: Arc<Owner>,
    metadata: PathBuf,
    root: PathBuf,
    mut stop: oneshot::Receiver<()>,
) {
    loop {
        let mut stream = tokio::select! {
            biased;
            _ = &mut stop => break,
            result = listener.accept() => match result {
                Ok(stream) => stream,
                // One refused peer (another user, a dropped connection) must not end the
                // service for everyone else.
                Err(err) if err.kind() == ErrorKind::PermissionDenied
                    || err.kind() == ErrorKind::ConnectionAborted => continue,
                Err(err) => {
                    lore_warn!("Mounted workspace commands stopped: {err}");
                    break;
                }
            },
        };
        let admitted = tokio::select! {
            biased;
            _ = &mut stop => break,
            result = admit(&mut stream, &metadata, &root, &owner.mountpoint) => result.map(|admitted| {
                admitted.and_then(|message| {
                    request::permit(
                        &message.command,
                        owner.read_only,
                        owner.provider.transitions(),
                    )
                    .map(|()| message)
                })
            }),
        };
        let Ok(admitted) = admitted else {
            continue;
        };
        let answer: Result<(), String> = admitted.as_ref().map(|_| ()).map_err(ToString::to_string);
        let Ok(frame) = encode(&answer, CONTROL_LIMIT) else {
            continue;
        };
        if send(&mut stream, &frame).await.is_ok()
            && let Ok(message) = admitted
        {
            // Not raced against `stop`: an admitted command finishes before shutdown.
            let _ = execute(&mut stream, owner.clone(), message).await;
        }
    }
}

struct Guard {
    stop: Option<oneshot::Sender<()>>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(worker) = self.worker.take() {
            let join = || {
                let _ = worker.join();
            };
            let multi_thread = tokio::runtime::Handle::try_current().is_ok_and(|handle| {
                handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            });
            if multi_thread {
                tokio::task::block_in_place(join);
            } else {
                join();
            }
        }
    }
}

/// Start answering commands for `owner`'s repository. The returned guard stops admitting
/// requests when dropped and waits for the command in flight, so the caller can release
/// the repository lock right after.
// Canonicalizing the owner's own repository directory is not repository-internal I/O.
#[allow(clippy::disallowed_methods)]
pub(super) fn start(owner: Arc<Owner>) -> io::Result<Box<dyn Send + Sync>> {
    if lore_build_sha_is_unknown() {
        // No peer could verify this build, so none would talk to it. The mount itself
        // works as before; commands from other processes meet the repository lock.
        lore_warn!(
            "This Lore build has no build id: other processes cannot run commands through \
             this mount"
        );
        return Ok(Box::new(()));
    }
    let repository = &owner.repository;
    let metadata = repository
        .require_metadata_path()
        .map_err(|err| io::Error::other(err.to_string()))?;
    let metadata = std::fs::canonicalize(metadata)?;
    let root = repository
        .require_path()
        .map_err(|err| io::Error::other(err.to_string()))?;
    let root = std::path::absolute(root)?;
    let listener = {
        let _runtime = crate::runtime().enter();
        ipc::Listener::bind(&key(&metadata), &metadata)?
    };
    let (stop, stopped) = oneshot::channel();
    let worker = thread::Builder::new()
        .name("lore-mounted-commands".into())
        .stack_size(COMMAND_STACK)
        .spawn(move || {
            crate::runtime().block_on(Box::pin(serve(listener, owner, metadata, root, stopped)));
        })?;
    Ok(Box::new(Guard {
        stop: Some(stop),
        worker: Some(worker),
    }))
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::file::LoreFileUnstageArgs;
    use crate::repository::LoreRepositoryStatusArgs;

    fn globals(repository: &Path) -> LoreGlobalArgs {
        LoreGlobalArgs {
            repository_path: LoreString::from_path(repository),
            working_directory: LoreString::from_path(repository),
            ..Default::default()
        }
    }

    /// The directory of a repository, as far as an endpoint is concerned: it has the dot
    /// directory the owner records its endpoint in.
    fn repository_in(dir: &tempfile::TempDir) -> PathBuf {
        let repository = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
        std::fs::create_dir(repository.join(".lore")).expect("dot directory");
        repository
    }

    fn status() -> LoreCommand {
        LoreCommand::RepositoryStatus(LoreRepositoryStatusArgs {
            staged: 1,
            scan: 1,
            check_dirty: 0,
            reset: 0,
            sync_point: 0,
            revision_only: 0,
            count: 0,
            paths: Default::default(),
        })
    }

    /// Run a status against a peer that plays the owner as `owner` scripts it, and return
    /// the status code with every event the caller saw.
    fn status_against<F, Fut>(owner: F) -> (i32, Vec<LoreEvent>)
    where
        F: FnOnce(ipc::Server) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let repository = repository_in(&dir);
        crate::runtime().block_on(async {
            let mut listener = ipc::Listener::bind(&key(&repository), &repository).expect("bind");
            let peer = lore_base::lore_spawn!(async move {
                owner(listener.accept().await.expect("accept")).await;
            });
            let globals = globals(&repository);
            let client = connect::<LoreRepositoryStatusArgs>(&globals)
                .await
                .expect("an owner is listening");
            let events = Arc::new(Mutex::new(Vec::new()));
            let seen = events.clone();
            let callback: LoreEventCallback = Some(Box::new(move |event| {
                seen.lock().expect("events").push(event.clone());
            }));
            let code = invoke(client, globals, status(), callback).await;
            peer.await.expect("owner");
            let events = std::mem::take(&mut *events.lock().expect("events"));
            (code, events)
        })
    }

    /// The failure a caller reports; panics if the command was reported as anything else.
    fn failure(code: i32, events: &[LoreEvent]) -> String {
        assert_eq!(code, -1);
        assert!(
            events.iter().all(|event| matches!(
                event,
                LoreEvent::Log(_) | LoreEvent::Complete(_) | LoreEvent::End(_)
            )),
            "a failed command must not report repository state"
        );
        let completions: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                LoreEvent::Complete(data) => Some(data),
                _ => None,
            })
            .collect();
        assert_eq!(completions.len(), 1, "exactly one completion");
        assert_eq!(completions[0].status, -1);
        assert!(matches!(events.last(), Some(LoreEvent::End(_))));
        completions[0].error.message.to_string()
    }

    #[test]
    fn the_endpoint_name_comes_from_the_repository_location_alone() {
        let name = key(Path::new("/srv/assets/props"));
        assert_eq!(name, key(Path::new("/srv/assets/props")));
        assert_ne!(name, key(Path::new("/srv/assets/robots")));
        assert_eq!(name.len(), 32);
        assert!(name.bytes().all(|byte| byte.is_ascii_hexdigit()));
    }

    #[test]
    fn a_command_no_owner_runs_is_never_sent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let repository = repository_in(&dir);
        crate::runtime().block_on(async {
            let _listener = ipc::Listener::bind(&key(&repository), &repository).expect("bind");
            assert!(
                connect::<LoreFileUnstageArgs>(&globals(&repository))
                    .await
                    .is_none()
            );
        });
    }

    #[test]
    fn without_an_owner_the_caller_falls_back_to_the_repository_lock() {
        let dir = tempfile::tempdir().expect("tempdir");
        crate::runtime().block_on(async {
            assert!(
                connect::<LoreRepositoryStatusArgs>(&globals(dir.path()))
                    .await
                    .is_none()
            );
        });
    }

    #[test]
    fn an_owner_of_another_build_is_refused() {
        let (code, events) = status_against(|mut stream| async move {
            let other = encode(&"lore-mounted/1/0000000000000000", CONTROL_LIMIT).expect("encode");
            send(&mut stream, &other).await.expect("hello");
            // The caller must hang up without sending its request.
            let sent: io::Result<String> = receive(&mut stream, CONTROL_LIMIT).await;
            assert!(sent.is_err(), "nothing may be sent to another build");
        });
        assert!(failure(code, &events).contains("different Lore build"));
    }

    #[test]
    fn an_owner_that_refuses_the_request_fails_the_command() {
        let (code, events) = status_against(|mut stream| async move {
            send(
                &mut stream,
                &encode(&*PROTOCOL, CONTROL_LIMIT).expect("encode"),
            )
            .await
            .expect("hello");
            let _: String = receive(&mut stream, CONTROL_LIMIT).await.expect("caller");
            let _: serde_json::Value = receive(&mut stream, REQUEST_LIMIT).await.expect("request");
            let refusal: Result<(), String> = Err("read-only mount".into());
            send(
                &mut stream,
                &encode(&refusal, CONTROL_LIMIT).expect("encode"),
            )
            .await
            .expect("refusal");
        });
        assert!(failure(code, &events).contains("read-only mount"));
    }

    #[test]
    fn an_owner_that_goes_away_mid_command_fails_the_command() {
        let (code, events) = status_against(|mut stream| async move {
            send(
                &mut stream,
                &encode(&*PROTOCOL, CONTROL_LIMIT).expect("encode"),
            )
            .await
            .expect("hello");
            let _: String = receive(&mut stream, CONTROL_LIMIT).await.expect("caller");
            let _: serde_json::Value = receive(&mut stream, REQUEST_LIMIT).await.expect("request");
            let admitted: Result<(), String> = Ok(());
            send(
                &mut stream,
                &encode(&admitted, CONTROL_LIMIT).expect("encode"),
            )
            .await
            .expect("admitted");
            // A success the owner never confirmed with a result is not a success.
            let complete = MessageToClient::Event(LoreEvent::Complete(LoreCompleteEventData {
                status: 0,
                error: LoreErrorDetail::default(),
            }));
            send(
                &mut stream,
                &encode(&complete, EVENT_LIMIT).expect("encode"),
            )
            .await
            .expect("complete");
        });
        assert!(failure(code, &events).contains("may have completed"));
    }

    #[test]
    fn a_caller_of_another_build_is_refused_by_the_owner() {
        let dir = tempfile::tempdir().expect("tempdir");
        let repository = repository_in(&dir);
        crate::runtime().block_on(async {
            let mut listener = ipc::Listener::bind(&key(&repository), &repository).expect("bind");
            let callers_view = repository.clone();
            let caller = lore_base::lore_spawn!({
                let name = key(&repository);
                async move {
                    let mut stream = ipc::connect(&name, &callers_view).await.expect("connect");
                    let _: String = receive(&mut stream, CONTROL_LIMIT).await.expect("hello");
                    let other = encode(&"lore-mounted/0/older", CONTROL_LIMIT).expect("encode");
                    send(&mut stream, &other).await.expect("caller hello");
                    let answer: Result<(), String> =
                        receive(&mut stream, CONTROL_LIMIT).await.expect("answer");
                    answer
                }
            });
            let mut stream = listener.accept().await.expect("accept");
            let admitted = admit(&mut stream, &repository, &repository, &repository)
                .await
                .expect("handshake");
            let Err(reason) = admitted else {
                panic!("a caller of another build must be refused");
            };
            let answer: Result<(), String> = Err(reason.to_string());
            send(
                &mut stream,
                &encode(&answer, CONTROL_LIMIT).expect("encode"),
            )
            .await
            .expect("answer");
            let answer = caller.await.expect("caller");
            assert!(
                answer
                    .expect_err("refused")
                    .contains("different Lore build")
            );
        });
    }
}
