// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! Linux FUSE backend for the virtual file system.
//!
//! The mount presents a *union* of two sources so that externally-managed files and
//! Lore-projected files coexist in the same directory tree (the "project-into" model the
//! Windows `ProjFS` provider gives by construction):
//!
//! - **pass-through** — entries that exist on a real backing directory (a git working tree,
//!   untracked files, already-materialized files) are served straight from the filesystem;
//! - **projection** — entries that exist in Lore state but not on the backing directory are
//!   presented as lazily-hydrated placeholders resolved through [`crate::vfs::core`].
//!
//! Reads hydrate on demand. Writes copy up to the backing directory. Mounted repository
//! commands operate on that sparse directory, ordered with writes and their dirty notifications.

use std::collections::HashMap;
use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::OpenOptions;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::os::fd::AsFd;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use fuser::BackgroundSession;
use fuser::BsdFileFlags;
use fuser::Errno;
use fuser::FileAttr;
use fuser::FileHandle;
use fuser::FileType;
use fuser::Filesystem;
use fuser::FopenFlags;
use fuser::Generation;
use fuser::INodeNo;
use fuser::KernelConfig;
use fuser::LockOwner;
use fuser::MountOption;
use fuser::Notifier;
use fuser::OpenAccMode;
use fuser::OpenFlags;
use fuser::RenameFlags;
use fuser::ReplyAttr;
use fuser::ReplyCreate;
use fuser::ReplyData;
use fuser::ReplyDirectory;
use fuser::ReplyEmpty;
use fuser::ReplyEntry;
use fuser::ReplyOpen;
use fuser::ReplyWrite;
use fuser::Request;
use fuser::SessionACL;
use fuser::TimeOrNow;
use fuser::WriteFlags;
use futures::future::BoxFuture;
use lore_base::fs::lock::FSLock;
use lore_base::lore_spawn;
use lore_base::runtime::LORE_CONTEXT;
use lore_base::runtime::runtime;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::interface::ExecutionContext;
use crate::lore::Hash;
use crate::lore::execution_context;
use crate::lore_error;
use crate::lore_info;
use crate::lore_warn;
use crate::node::ROOT_NODE;
use crate::repository::RepositoryContext;
use crate::repository::clone::VirtualLayer;
use crate::repository::served;
use crate::state::State;
use crate::state::StateError;
use crate::util::path::RelativePath;
use crate::vfs::core;
use crate::vfs::core::EntryKind;
use crate::vfs::core::ResolvedNode;

mod unmounted;

/// The FUSE root inode is fixed by the protocol.
const ROOT_INODE: u64 = 1;
// A repository command can change a projected entry without a FUSE namespace operation.
const TTL: Duration = Duration::ZERO;

/// How long one kernel request (a lookup, an attribute request, a directory listing, a read)
/// waits for content or metadata that this machine does not hold, before it fails with an I/O
/// error and the cause in the mount's log. The time is that of the whole request, whatever it
/// waits for: a connection that was lost, the server's answer, a login to be exchanged. What
/// the overlay or the local store holds is answered without the server and is not affected.
///
/// A request that fails this way does not end the mount: the next one that needs the server
/// tries to reach it again. Override with [`READ_TIMEOUT_ENV`].
pub const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Environment variable that overrides [`READ_TIMEOUT`] for the mount a process serves, in
/// whole seconds (at least one).
pub const READ_TIMEOUT_ENV: &str = "LORE_MOUNT_READ_TIMEOUT_SECS";

/// How much earlier than a request's time is up the transport ends its own waits, so that
/// the request fails with what the transport found and not merely as unanswered: this much,
/// or a fifth of the time when that is less.
const TRANSPORT_HEADROOM: Duration = Duration::from_secs(2);

/// For how long a read that failed stands for the reads of the same file that follow it:
/// this long, or as long as the failed read itself waited when that is less. One read by a
/// program is often two requests from the kernel, the second for the page that a failed
/// readahead was to bring: it is not made to wait for the server again. A read that failed
/// without waiting is asked again in full.
const FAILED_READ_STANDS: Duration = Duration::from_secs(1);

/// How long a read-only request may keep its FUSE worker before handing off the reply.
const WORKER_WAIT: Duration = Duration::from_millis(20);
/// Per-mount bound on requests waiting on threads of their own. Further requests stay
/// on their FUSE worker, with the same deadline.
const LATE_REQUESTS: usize = 256;

fn read_timeout() -> Duration {
    std::env::var(READ_TIMEOUT_ENV)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|seconds| *seconds > 0)
        .map_or(READ_TIMEOUT, Duration::from_secs)
}

/// Why a kernel request for projected content or metadata was not served.
enum Unserved<E> {
    /// The projection could not be read.
    Failed(E),
    /// The request's time was up first: see [`READ_TIMEOUT`].
    Unanswered(Duration),
}

impl<E: std::fmt::Display> std::fmt::Display for Unserved<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unserved::Failed(err) => err.fmt(f),
            Unserved::Unanswered(bound) => write!(
                f,
                "the server did not answer within {} s ({READ_TIMEOUT_ENV})",
                bound.as_secs()
            ),
        }
    }
}

/// Await the same scoped request on either side of a handoff. The deadline never restarts.
fn wait_for<T: Send + 'static, E: Send + 'static>(
    mut work: BoxFuture<'static, Result<T, E>>,
    until: Instant,
    bound: Duration,
) -> Result<T, Unserved<E>> {
    let answer =
        runtime().block_on(async { tokio::time::timeout_at(until.into(), work.as_mut()).await });
    match answer {
        Ok(answer) => answer.map_err(Unserved::Failed),
        Err(_) => {
            // Do not abandon a command half written on a stream shared by other requests.
            drop(lore_spawn!(work));
            Err(Unserved::Unanswered(bound))
        }
    }
}

/// Bidirectional map between kernel inode numbers and repository-relative paths.
///
/// The neutral core operates on repository-relative paths (forward-slash separated, no leading
/// slash, empty string for the root), so the backend only needs to translate the `u64` inodes
/// FUSE works with to and from those paths.
struct InodeTable {
    by_inode: HashMap<u64, String>,
    by_path: HashMap<String, u64>,
    next: u64,
}

impl InodeTable {
    fn new() -> Self {
        let mut by_inode = HashMap::new();
        let mut by_path = HashMap::new();
        by_inode.insert(ROOT_INODE, String::new());
        by_path.insert(String::new(), ROOT_INODE);
        Self {
            by_inode,
            by_path,
            next: ROOT_INODE + 1,
        }
    }

    fn path(&self, inode: u64) -> Option<&str> {
        self.by_inode.get(&inode).map(String::as_str)
    }

    /// Return the inode for a path, allocating a new one on first sight.
    fn intern(&mut self, path: &str) -> u64 {
        if let Some(&inode) = self.by_path.get(path) {
            return inode;
        }
        let inode = self.next;
        self.next += 1;
        self.by_inode.insert(inode, path.to_string());
        self.by_path.insert(path.to_string(), inode);
        inode
    }
}

/// A file that is open through the mount. A handle stays open for as long as anything in
/// the kernel refers to the open file: a descriptor, or a mapping made from one that has
/// since been closed.
struct OpenHandle {
    relative: String,
    /// Opened for writing: the file is in the overlay and can change at any time.
    write: bool,
    /// Byte writes on a handle need just one dirty notification: no repository command can
    /// stage or commit while the handle is open.
    modified: bool,
}

/// Where the mount stands with a move to another revision.
enum Transition {
    /// None is under way: files are opened as they are asked for.
    Idle,
    /// A command is moving the workspace. Opens wait here, unanswered, until the mount
    /// serves the new revision: a file opened now would be read across the move.
    Moving(Vec<(u64, ReplyOpen)>),
    /// A move ended with the mount unable to say which revision its files, or the
    /// kernel's cache of them, belong to. Nothing is opened until it is remounted.
    Failed,
}

/// Kernel-level mount options for a virtual workspace. All default to off, which reproduces the
/// historical behaviour: a mount only its own uid can traverse. Hosts that serve a mount to other
/// uids (a container runtime, a CSI node driver) need `allow_other`.
#[derive(Debug, Clone, Copy, Default)]
pub struct VfsMountOptions {
    /// Let uids other than the mounting one access the mount (`allow_other`). For a non-root
    /// mounting user this additionally requires `user_allow_other` in `/etc/fuse.conf`.
    pub allow_other: bool,
    /// Let the kernel unmount when the serving process dies (`auto_unmount`), rather than leaving
    /// a mountpoint that returns `ENOTCONN`. FUSE requires `allow_other` (here, or via
    /// `user_allow_other` in `/etc/fuse.conf`) for this to be accepted.
    pub auto_unmount: bool,
    /// Mount read-only (`ro`), rejecting writes at the kernel boundary.
    pub read_only: bool,
}

/// A mounted Lore workspace served over FUSE.
pub struct LoreFuse {
    workspace: Arc<FuseWorkspace>,
    /// Real directory that backs writes and whose contents pass through the mount (a git tree,
    /// materialized/written files). Writes copy up into this "upper" layer; when absent the
    /// mount is read-only.
    backing_dir: Option<PathBuf>,
    execution: Arc<ExecutionContext>,
    /// Serialize filesystem mutations with each other (including staged-anchor updates).
    callback_writer: Mutex<()>,
    /// How long a mutation waits for a repository command to finish before it fails.
    command_wait: Duration,
    /// How long one kernel request waits for the server: see [`READ_TIMEOUT`].
    read_timeout: Duration,
    /// Kernel mount options applied when the mount is established.
    mount_options: VfsMountOptions,
}

/// What the ignore filter was last read from: the ignore files in the overlay (modification
/// time and size, per name), and the revision projected beneath them.
type IgnoreStamp = ([Option<(SystemTime, u64)>; 2], Hash);

/// Held by a kernel callback for as long as it changes the overlay or the staged state.
/// Fields drop in order: the gate is free again before the next callback can take the
/// writer lock, so a callback never finds the gate still held by the one before it.
struct Mutation<'a> {
    _gate: tokio::sync::MutexGuard<'a, ()>,
    _writer: parking_lot::MutexGuard<'a, ()>,
}

struct FuseWorkspace {
    projection: Mutex<Projection>,
    /// Shared until a callback answers or registers a deferred reply. Replacement holds
    /// this exclusively and drains deferred replies before publishing the next projection.
    epoch: RwLock<()>,
    inodes: Mutex<InodeTable>,
    open_handles: Mutex<HashMap<u64, OpenHandle>>,
    /// Next file handle id to hand out.
    next_fh: AtomicU64,
    /// Guarded together with `open_handles` (taken first): whether a file may be opened.
    transition: Mutex<Transition>,
    /// Tells the kernel to drop what it cached; set once the session exists.
    notifier: OnceLock<Notifier>,
    /// Held by a repository command for its whole run and by each mutating kernel callback.
    /// A callback waits for a command only for a bounded time (see `LoreFuse::mutation`);
    /// read and hydration callbacks never take it, so a command can always be answered.
    gate: Arc<tokio::sync::Mutex<()>>,
    /// A completed overlay change with an unrecorded action makes "clean" unknowable.
    tracking_error: Mutex<Option<String>>,
    /// Whether the session is over: set by [`FuseWorkspace::end`], and held shared by every
    /// callback until it answers or registers a deferred reply.
    over: RwLock<bool>,
    /// Deferred replies are registered under the shared `over` and `epoch` locks. Closing
    /// the session or replacing the projection can then wait for their replies to land.
    late: Mutex<usize>,
    none_late: Condvar,
    /// Until when the last failed read stands for repeated reads of that inode.
    read_failures: Mutex<HashMap<u64, Instant>>,
    /// Set by `serve` for a CLI mount: other processes may then run repository commands
    /// through this one, from before the mount appears until the session is over.
    /// Library mounts run no command listener.
    commands: Mutex<Option<served::ServedWorkspace>>,
    /// Set when the session ends to stop the background reconcile poller.
    reconcile_stop: AtomicBool,
    /// Handle to the reconcile poller so it can be joined when the session ends.
    reconcile_handle: Mutex<Option<thread::JoinHandle<()>>>,
    /// The base module as changes are tracked against it: with the ignore file as it is
    /// now, which can be written through the mount at any time.
    tracking: Mutex<Option<(IgnoreStamp, Arc<RepositoryContext>)>>,
}

struct Projection {
    /// The first layer holds the state the mount projects: the revision the workspace is
    /// at or, while a merge is staged, the staged tree of the merge.
    layers: Arc<Vec<VirtualLayer>>,
    revision_ms: u64,
    /// The revision anchor the projection was last brought up to date with; none before
    /// the first time.
    anchors: Option<Hash>,
    staged_revision: Option<Hash>,
    whiteouts: HashSet<String>,
}

/// How often the background poller checks whether the branch anchor has advanced.
const RECONCILE_POLL: Duration = Duration::from_secs(3);

/// Open-for-write paths named in a command refusal; the rest are only counted.
const MAX_REPORTED_OPEN: usize = 3;

impl LoreFuse {
    /// Build a backend over the given layers. `backing_dir`, when set, is the real directory
    /// whose files pass through the mount and take precedence over projected entries. The
    /// execution context is captured for scoping the async work each callback drives.
    pub fn new(
        repository: Arc<RepositoryContext>,
        state: Arc<State>,
        extra_layer: Option<VirtualLayer>,
        backing_dir: Option<PathBuf>,
        execution: Arc<ExecutionContext>,
    ) -> Self {
        // The mount outlives an outage: its repository connects again rather than answer
        // every later request with the connection it lost.
        repository.set_remote_recovery(true);
        let repository = match &backing_dir {
            Some(root) => Arc::new(repository.for_served_working_root(root.clone(), true)),
            None => repository,
        };
        let mut layers = vec![VirtualLayer {
            module: repository,
            module_path: RelativePath::default(),
            layer_path: RelativePath::default(),
            state,
        }];
        if let Some(layer) = extra_layer {
            layers.push(layer);
        }

        Self {
            workspace: Arc::new(FuseWorkspace {
                projection: Mutex::new(Projection {
                    layers: Arc::new(layers),
                    revision_ms: 0,
                    anchors: None,
                    staged_revision: None,
                    whiteouts: HashSet::new(),
                }),
                epoch: RwLock::new(()),
                inodes: Mutex::new(InodeTable::new()),
                open_handles: Mutex::new(HashMap::new()),
                next_fh: AtomicU64::new(1),
                transition: Mutex::new(Transition::Idle),
                notifier: OnceLock::new(),
                gate: Arc::default(),
                tracking_error: Mutex::new(None),
                over: RwLock::new(false),
                late: Mutex::new(0),
                none_late: Condvar::new(),
                read_failures: Mutex::new(HashMap::new()),
                commands: Mutex::new(None),
                reconcile_stop: AtomicBool::new(false),
                reconcile_handle: Mutex::new(None),
                tracking: Mutex::new(None),
            }),
            backing_dir,
            execution,
            callback_writer: Mutex::new(()),
            command_wait: FSLock::acquire_timeout(),
            read_timeout: read_timeout(),
            mount_options: VfsMountOptions::default(),
        }
    }

    /// Apply kernel mount options to the mount this backend will establish.
    #[must_use]
    pub fn with_mount_options(mut self, options: VfsMountOptions) -> Self {
        self.mount_options = options;
        self
    }

    /// Snapshot of the current projection layers (cloned out of the swap lock).
    fn current_layers(&self) -> Arc<Vec<VirtualLayer>> {
        self.workspace.projection.lock().layers.clone()
    }

    /// The base repository module (layer 0).
    fn base_module(&self) -> Arc<RepositoryContext> {
        self.current_layers()[0].module.clone()
    }

    /// Called only by mutating kernel callbacks, before touching either the upper layer or
    /// its dirty anchor. Read/hydration callbacks never acquire either guard.
    ///
    /// A change that arrives while a repository command runs waits for the command, as a
    /// second command would wait for the repository lock, and fails with `EBUSY` only if
    /// the command outlasts that. The wait is bounded because nothing here can prove the
    /// command will never need this thread: it must not become a deadlock.
    fn mutation(&self) -> Result<Mutation<'_>, Errno> {
        if self.mount_options.read_only || self.backing_dir.is_none() {
            return Err(Errno::EROFS);
        }
        let writer = self.callback_writer.lock();
        let deadline = Instant::now() + self.command_wait;
        let gate = loop {
            match self.workspace.gate.try_lock() {
                Ok(gate) => break gate,
                Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(2)),
                Err(_) => return Err(Errno::EBUSY),
            }
        };
        if self.workspace.tracking_error.lock().is_some() {
            return Err(Errno::EIO);
        }
        Ok(Mutation {
            _gate: gate,
            _writer: writer,
        })
    }

    /// Bring the projection up to date with the repository's anchors and staged deletions.
    /// Runs on a scratch thread: the caller may already be inside the Tokio runtime.
    fn seed(&self) -> Result<(), String> {
        let workspace = self.workspace.clone();
        let execution = self.execution.clone();
        thread::spawn(move || {
            runtime().block_on(LORE_CONTEXT.scope(execution, async move {
                let _gate = workspace.gate.lock().await;
                workspace.refresh().await
            }))
        })
        .join()
        .map_err(|_panic| "FUSE projection initialization panicked".to_string())?
    }

    /// Mount in a background thread, returning a session handle that unmounts on drop.
    pub fn spawn(self, mountpoint: impl AsRef<Path>) -> std::io::Result<BackgroundSession> {
        self.session(mountpoint.as_ref())?.spawn()
    }

    /// Mount, and hand the workspace the means to invalidate what the kernel caches.
    fn session(self, mountpoint: &Path) -> std::io::Result<fuser::Session<Self>> {
        let config = mount_config(self.mount_options);
        let workspace = self.workspace.clone();
        let session = fuser::Session::new(self, mountpoint, &config)?;
        let _ = workspace.notifier.set(session.notifier());
        Ok(session)
    }

    /// Serve the mount until its session is over. The kernel ends the session with the last
    /// mount of the filesystem; this ends it when the mountpoint is unmounted here and the
    /// kernel keeps the filesystem (see [`unmounted`]).
    pub fn run(self, mountpoint: impl AsRef<Path>) -> std::io::Result<()> {
        let mountpoint = mountpoint.as_ref();
        let workspace = self.workspace.clone();
        let session = self.session(mountpoint)?;
        let (over, ended) = mpsc::channel();
        let unmounted = over.clone();
        let watch = unmounted::Watch::start(mountpoint, session.as_fd(), move || {
            let _ = unmounted.send(None);
        });
        if let Err(err) = &watch {
            lore_warn!(
                "Cannot watch the mount table ({err}): this mount ends only when the kernel \
                 ends its session"
            );
        }
        // The session runs on threads of its own, which wait for the kernel: this one must
        // be free to leave them behind.
        thread::Builder::new()
            .name("lore-fuse-session".into())
            .spawn(move || {
                let _ = over.send(Some(session.run()));
            })?;
        match ended.recv() {
            Ok(Some(result)) => result,
            Ok(None) => {
                lore_warn!(
                    "{} was unmounted here, but the kernel keeps the filesystem for another \
                     mount namespace or an open file: ending the session",
                    mountpoint.display()
                );
                // The kernel can still send requests, and the session's threads are still
                // there to take them. They answer nothing from here on, and go when this
                // process exits, which is what ends the session for the kernel.
                workspace.end();
                Ok(())
            }
            Err(_) => Err(std::io::Error::other(
                "the FUSE session ended without a result",
            )),
        }
    }

    fn block_on<F: std::future::Future>(&self, fut: F) -> F::Output {
        runtime().block_on(LORE_CONTEXT.scope(self.execution.clone(), fut))
    }

    /// Log an error from a kernel callback where the mount's log is: a callback runs
    /// outside the execution context that the log is routed through.
    fn log_error(&self, message: std::fmt::Arguments<'_>) {
        LORE_CONTEXT.sync_scope(self.execution.clone(), || lore_error!("{message}"));
    }

    /// Scope work to the mount and give the transport a slightly earlier deadline so it
    /// can report the cause. Both the FUSE worker and any handoff use the same end time.
    fn timed<T: Send + 'static, E: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, E>> + Send + 'static,
    ) -> (BoxFuture<'static, Result<T, E>>, Instant) {
        let bound = self.read_timeout;
        let until = Instant::now() + bound;
        let deadline = until - (bound / 5).min(TRANSPORT_HEADROOM);
        let work = Box::pin(LORE_CONTEXT.scope(
            self.execution.clone(),
            lore_transport::deadline::scope(deadline, work),
        ));
        (work, until)
    }

    /// Mutations retain their worker and ordering permit throughout hydration.
    fn hydrate<T, E>(
        &self,
        work: impl Future<Output = Result<T, E>> + Send + 'static,
    ) -> Result<T, Unserved<E>>
    where
        T: Send + 'static,
        E: Send + 'static,
    {
        let (work, until) = self.timed(work);
        wait_for(work, until, self.read_timeout)
    }

    /// Finish fast read-only requests inline. If one is still pending after the worker's
    /// slice, transfer the already-polled future and its kernel reply together. The caller
    /// holds `over` and `epoch` shared until this function returns.
    fn answer<T, E>(
        &self,
        work: impl Future<Output = Result<T, E>> + Send + 'static,
        finish: impl FnOnce(Result<T, Unserved<E>>) + Send + 'static,
    ) where
        T: Send + 'static,
        E: Send + 'static,
    {
        // Only errors need the mount's log route. Do not enter another task-local scope
        // for the common case of an inline, successful reply.
        let finish = move |answer: Result<T, Unserved<E>>, execution: &Arc<ExecutionContext>| {
            if answer.is_err() {
                LORE_CONTEXT.sync_scope(execution.clone(), || finish(answer));
            } else {
                finish(answer);
            }
        };
        let bound = self.read_timeout;
        let (mut work, until) = self.timed(work);
        let soon = (Instant::now() + WORKER_WAIT).min(until);
        let early =
            runtime().block_on(async { tokio::time::timeout_at(soon.into(), work.as_mut()).await });
        if let Ok(answer) = early {
            return finish(answer.map_err(Unserved::Failed), &self.execution);
        }
        let Some(late) = Late::new(&self.workspace) else {
            return finish(wait_for(work, until, bound), &self.execution);
        };

        // A failed spawn drops its closure. Keep ownership of the reply on the worker
        // until the new thread can claim it, so even that case replies exactly once.
        let request = Arc::new(Mutex::new(Some((work, finish))));
        let handed = request.clone();
        let execution = self.execution.clone();
        let started = thread::Builder::new()
            .name("lore-fuse-late".into())
            .spawn(move || {
                let (work, finish) = handed.lock().take().expect("new thread owns the reply");
                finish(wait_for(work, until, bound), &execution);
                drop(late);
            });
        if started.is_err() {
            let (work, finish) = request.lock().take().expect("worker still owns the reply");
            finish(wait_for(work, until, bound), &self.execution);
        }
    }

    /// Find `relative` in the projection, as one kernel request (see [`Self::hydrate`]).
    fn resolve(&self, relative: &str) -> Result<Option<ResolvedNode>, Unserved<StateError>> {
        let layers = self.current_layers();
        let relative = relative.to_string();
        self.hydrate(async move { core::try_resolve(&layers, &relative).await })
    }

    /// List `relative` in the projection, as one kernel request (see [`Self::hydrate`]).
    fn enumerate(&self, relative: &str) -> Result<Vec<core::DirEntry>, Unserved<StateError>> {
        let layers = self.current_layers();
        let relative = relative.to_string();
        self.hydrate(async move { core::try_enumerate(&layers, &relative).await })
    }

    /// Absolute path of a repository-relative path on the backing directory, if configured.
    fn backing_path(&self, relative: &str) -> Option<PathBuf> {
        self.backing_dir.as_ref().map(|base| base.join(relative))
    }

    /// Build attributes for a projected node.
    fn projected_attr(&self, inode: u64, kind: EntryKind, size: u64) -> FileAttr {
        file_attr(
            inode,
            kind,
            size,
            self.workspace.projection.lock().revision_ms,
        )
    }

    /// Current attributes for a path: the backing (overlay) file if present, else the projected
    /// node. Returns `Ok(None)` when the path exists in neither, and an error when the projection
    /// could not be read to find out.
    fn current_attr(&self, inode: u64, relative: &str) -> Result<Option<FileAttr>, StateError> {
        if let Some(backing) = self.backing_path(relative)
            && let Ok(metadata) = std::fs::symlink_metadata(&backing)
        {
            return Ok(Some(attr_from_metadata(inode, &metadata)));
        }
        if self.is_whiteout(relative) {
            return Ok(None);
        }
        let resolved = self.resolve(relative).map_err(|err| match err {
            Unserved::Failed(err) => err,
            unanswered @ Unserved::Unanswered(_) => StateError::internal(unanswered.to_string()),
        })?;
        Ok(resolved.map(|resolved| self.projected_attr(inode, resolved.kind(), resolved.size())))
    }

    /// Answer from the overlay inline; only the projected lookup may need a handoff.
    fn reply_current_attr(&self, inode: u64, relative: String, reply: ReplyAttr) {
        if let Some(backing) = self.backing_path(&relative)
            && let Ok(metadata) = std::fs::symlink_metadata(backing)
        {
            return reply.attr(&TTL, &attr_from_metadata(inode, &metadata));
        }
        if self.is_whiteout(&relative) {
            return reply.error(Errno::ENOENT);
        }
        let (layers, revision_ms) = {
            let projection = self.workspace.projection.lock();
            (projection.layers.clone(), projection.revision_ms)
        };
        let path = relative.clone();
        self.answer(
            async move { core::try_resolve(&layers, &path).await },
            move |resolved| match resolved {
                Ok(Some(node)) => reply.attr(
                    &TTL,
                    &file_attr(inode, node.kind(), node.size(), revision_ms),
                ),
                Ok(None) => reply.error(Errno::ENOENT),
                Err(err) => {
                    lore_error!("vfs attributes of {relative} could not be read: {err}");
                    reply.error(Errno::EIO);
                }
            },
        );
    }

    /// Materialize a projected file into the backing (overlay) directory so writes can modify it
    /// in place. A no-op when the path is already present on the backing directory. On failure
    /// nothing is left at the path: the overlay wins over the projection, so a partial or empty
    /// file there would be served as this file's content from then on.
    #[allow(clippy::disallowed_methods)] // overlay scratch write; see `unlink`
    fn copy_up(&self, relative: &str) -> std::io::Result<()> {
        let Some(backing) = self.backing_dir.as_ref() else {
            return Err(std::io::Error::other(
                "virtual mount is read-only (no backing directory)",
            ));
        };
        let target = backing.join(relative);
        if target.exists() {
            return Ok(());
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        match self
            .resolve(relative)
            .map_err(|err| std::io::Error::other(err.to_string()))?
        {
            Some(resolved) if resolved.kind() == EntryKind::Directory => {
                std::fs::create_dir_all(&target)?;
            }
            Some(resolved) => {
                if let Err(err) = self.copy_projected(resolved, &target) {
                    if let Err(remove_err) = std::fs::remove_file(&target)
                        && remove_err.kind() != std::io::ErrorKind::NotFound
                    {
                        lore_error!(
                            "vfs copy-up left a partial {relative} in the overlay: {remove_err}"
                        );
                    }
                    return Err(err);
                }
            }
            None => {
                // No projected source (a fresh file): start empty.
                std::fs::File::create(&target)?;
            }
        }
        Ok(())
    }

    /// Write the whole content of a projected file to `target`.
    fn copy_projected(&self, resolved: ResolvedNode, target: &Path) -> std::io::Result<()> {
        let mut file = std::fs::File::create(target)?;
        let size = resolved.size();
        let resolved = Arc::new(resolved);
        let mut offset = 0u64;
        let mut buffer = vec![0u8; 1024 * 1024];
        while offset < size {
            // Each window is a request of its own: a large file may take as long as it takes.
            let resolved = resolved.clone();
            let read;
            (buffer, read) = self
                .hydrate(async move {
                    let read = core::read_range(&resolved, offset, &mut buffer).await?;
                    Ok::<_, crate::immutable::ImmutableError>((buffer, read))
                })
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            if read == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "projected content ended early",
                ));
            }
            file.write_all(&buffer[..read])?;
            offset += read as u64;
        }
        Ok(())
    }

    /// The base module with the workspace's ignore filter as it is now. Called with the
    /// mutation permit held, so the overlay does not change underneath.
    fn tracking_module(&self) -> Result<Arc<RepositoryContext>, String> {
        let base = self.base_module();
        let Some(backing) = self.backing_dir.as_ref() else {
            return Ok(base);
        };
        let stamp: IgnoreStamp = (
            [
                crate::repository::DOT_LOREIGNORE,
                crate::repository::DOT_URCIGNORE,
            ]
            .map(|name| {
                let info = std::fs::metadata(backing.join(name)).ok()?;
                Some((info.modified().ok()?, info.len()))
            }),
            self.current_layers()[0].state.revision(),
        );
        let mut tracking = self.workspace.tracking.lock();
        if let Some((seen, module)) = tracking.as_ref()
            && *seen == stamp
        {
            return Ok(module.clone());
        }
        let filter = self
            .block_on(crate::repository::workspace_filter(&base))
            .map_err(|err| err.to_string())?;
        let module = Arc::new(base.served_command_view(false, filter));
        *tracking = Some((stamp, module.clone()));
        Ok(module)
    }

    /// Record the changed paths as one staged-anchor update while the mutation permit is
    /// held. The working root is the physical upper, so statting these specific observed
    /// paths cannot confuse cold entries with deletions or re-enter the projection.
    fn report_dirty(&self, paths: &[&str]) -> Result<(), Errno> {
        let result = paths
            .iter()
            .map(|path| {
                RelativePath::new_from_initial_path(path)
                    .ok()
                    .filter(|p| p.as_str() == *path)
                    .ok_or_else(|| format!("unrepresentable workspace path {path:?}"))
            })
            .collect::<Result<Vec<_>, _>>()
            .and_then(|relative| Ok((self.tracking_module()?, relative)))
            .and_then(|(module, relative)| {
                self.block_on(crate::file::dirty::dirty_relative_paths(module, relative))
                    .map(|_| ())
                    .map_err(|err| err.to_string())
            });
        // An ignore file that was just written, moved or removed is read again next time:
        // its timestamp need not tell, and one the revision tracks may now be deleted.
        if paths.iter().any(|path| {
            [
                crate::repository::DOT_LOREIGNORE,
                crate::repository::DOT_URCIGNORE,
            ]
            .contains(path)
        }) {
            *self.workspace.tracking.lock() = None;
        }
        result.map_err(|err| self.tracking_failed(format!("Cannot track {paths:?}: {err}")))
    }

    fn tracking_failed(&self, reason: String) -> Errno {
        lore_error!("{reason}");
        *self.workspace.tracking_error.lock() = Some(reason);
        Errno::EIO
    }

    /// Whether a path was deleted this session and should be hidden from projection.
    fn is_whiteout(&self, relative: &str) -> bool {
        self.workspace
            .projection
            .lock()
            .whiteouts
            .contains(relative)
    }

    /// Repository-relative path of `name` within the directory identified by `parent`, for
    /// an operation that changes it. A name the repository cannot record under the same
    /// spelling is refused here, before anything is changed, rather than left in the
    /// overlay as a change nothing tracks.
    fn child_relative(&self, parent: INodeNo, name: &OsStr) -> Result<String, Errno> {
        let name = name.to_str().ok_or(Errno::EINVAL)?;
        let relative = {
            let table = self.workspace.inodes.lock();
            join_path(table.path(parent.0).ok_or(Errno::ENOENT)?, name)
        };
        match RelativePath::new_from_initial_path(&relative) {
            Ok(path) if path.as_str() == relative => Ok(relative),
            _ => Err(Errno::EINVAL),
        }
    }

    /// Start a background thread that reconciles the mount to the branch anchor whenever it
    /// advances (e.g. after a sync), so a live mount picks up new revisions without a remount.
    fn spawn_reconcile_poller(&self) {
        let workspace = self.workspace.clone();
        let execution = self.execution.clone();
        let handle = thread::spawn(move || {
            while !workspace.reconcile_stop.load(Ordering::Relaxed) {
                // Sleep in small steps so unmount stops the poller promptly.
                let mut waited = Duration::ZERO;
                while waited < RECONCILE_POLL {
                    if workspace.reconcile_stop.load(Ordering::Relaxed) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(250));
                    waited += Duration::from_millis(250);
                }
                if workspace.reconcile_stop.load(Ordering::Relaxed) {
                    return;
                }
                runtime().block_on(LORE_CONTEXT.scope(execution.clone(), async {
                    let _permit = workspace.gate.lock().await;
                    if let Err(err) = workspace.refresh().await {
                        lore_error!("Cannot refresh FUSE projection: {err}");
                    }
                }));
            }
        });
        *self.workspace.reconcile_handle.lock() = Some(handle);
    }
}

impl Drop for LoreFuse {
    fn drop(&mut self) {
        self.workspace.end();
    }
}

/// Registers a handed-off request until its reply is sent, including on unwind.
struct Late(Arc<FuseWorkspace>);

impl Late {
    fn new(workspace: &Arc<FuseWorkspace>) -> Option<Self> {
        let mut late = workspace.late.lock();
        if *late == LATE_REQUESTS {
            return None;
        }
        *late += 1;
        Some(Self(workspace.clone()))
    }
}

impl Drop for Late {
    fn drop(&mut self) {
        let mut late = self.0.late.lock();
        *late -= 1;
        if *late == 0 {
            self.0.none_late.notify_all();
        }
    }
}

impl FuseWorkspace {
    /// Held by a kernel callback for as long as it answers from the workspace. `None` once
    /// the session is over: nothing of the workspace or the repository is touched again.
    fn serving(&self) -> Option<parking_lot::RwLockReadGuard<'_, bool>> {
        let over = self.over.read();
        (!*over).then_some(over)
    }

    /// Whether a read of this file failed, after waiting, so recently that this one is not
    /// made to wait for the same answer (see [`FAILED_READ_STANDS`]).
    fn read_failed_just_now(&self, inode: u64) -> bool {
        let mut failures = self.read_failures.lock();
        match failures.get(&inode) {
            Some(until) if Instant::now() < *until => true,
            Some(_) => {
                failures.remove(&inode);
                false
            }
            None => false,
        }
    }

    /// Note that a read of this file failed after it `waited`.
    fn read_failed(&self, inode: u64, waited: Duration) {
        let now = Instant::now();
        let mut failures = self.read_failures.lock();
        failures.retain(|_, until| now < *until);
        failures.insert(inode, now + waited.min(FAILED_READ_STANDS));
    }

    /// No new reply can be handed off once the session is over or `epoch` is exclusive.
    fn wait_for_replies(&self) {
        self.none_late
            .wait_while(&mut self.late.lock(), |late| *late != 0);
    }

    /// End the session. No further command of another process is answered, once the one in
    /// flight has finished; the kernel callbacks that are answering finish and every later
    /// one is refused; and the repository is let go of. Whoever returns from here may give
    /// up the repository lock even while the kernel still sends requests, as it does when
    /// the session ends before the kernel ends it.
    fn end(&self) {
        // Held to the end: a second caller finds all of it done.
        let mut commands = self.commands.lock();
        drop(commands.take());
        *self.over.write() = true;
        self.wait_for_replies();
        self.reconcile_stop.store(true, Ordering::Relaxed);
        // Join rather than detach: the poller reads the repository, and holds strong
        // references to it that the caller's completion check expects released. It polls
        // the stop flag in short steps, so this is brief.
        if let Some(poller) = self.reconcile_handle.lock().take() {
            let _ = poller.join();
        }
        *self.tracking.lock() = None;
        self.projection.lock().layers = Arc::default();
    }

    /// Load only the anchors and the staged tree's changed branches. Never stat the mount
    /// or hydrate a projected file. Replace (don't extend) the masks: a staged deletion may
    /// have been committed or superseded since the previous command.
    ///
    /// While a merge is staged, its tree is what the mount projects: the revision the
    /// workspace is at, with the incoming side's node at every path only that side changed.
    /// The merge wrote none of those files, and the anchor moves only when it is committed.
    async fn refresh(&self) -> Result<(), String> {
        let (layers, previous) = {
            let projection = self.projection.lock();
            (
                projection.layers.clone(),
                projection
                    .anchors
                    .map(|revision| (revision, projection.staged_revision)),
            )
        };
        let repository = &layers[0].module;
        let (revision, _) = crate::instance::load_current_anchor(repository)
            .await
            .map_err(|err| err.to_string())?;
        let staged = crate::instance::load_staged_revision(repository)
            .await
            .map_err(|err| err.to_string())?
            .filter(|hash| *hash != revision);
        if previous == Some((revision, staged)) {
            return Ok(());
        }
        let staged_state = match staged {
            Some(hash) => Some(
                State::deserialize(repository.clone(), hash)
                    .await
                    .map_err(|err| err.to_string())?,
            ),
            None => None,
        };
        let merged = staged_state.as_ref().filter(|state| state.is_merge());
        // A null anchor means "not persisted"; never replace the supplied layer with empty.
        let projected = match (merged, staged) {
            (Some(_), Some(hash)) => hash,
            _ if revision.is_zero() => layers[0].state.revision(),
            _ => revision,
        };
        let new_layers = if projected == layers[0].state.revision() {
            layers.clone()
        } else {
            let state = match merged {
                Some(state) => state.clone(),
                None => State::deserialize(repository.clone(), projected)
                    .await
                    .map_err(|err| err.to_string())?,
            };
            let mut updated = (*layers).clone();
            updated[0].state = state;
            Arc::new(updated)
        };
        let timestamp = core::revision_timestamp_ms(&new_layers[0]).await;
        let mut whiteouts = HashSet::new();
        if let Some(state) = &staged_state {
            let mine = match merged {
                Some(_) => Some(
                    State::deserialize(repository.clone(), revision)
                        .await
                        .map_err(|err| err.to_string())?,
                ),
                None => None,
            };
            whiteouts = hidden_paths(repository, state, mine.as_ref())
                .await
                .map_err(|err| err.to_string())?;
            if merged.is_some() && repository.serves_sparse_overlay() {
                whiteouts.extend(carried_deletions(repository).await?);
            }
        }
        self.replace_projection(Projection {
            layers: new_layers,
            revision_ms: timestamp,
            anchors: Some(revision),
            staged_revision: staged,
            whiteouts,
        });
        Ok(())
    }

    fn replace_projection(&self, next: Projection) {
        let _epoch = self.epoch.write();
        self.wait_for_replies();
        *self.projection.lock() = next;
    }

    fn register(
        &self,
        handles: &mut HashMap<u64, OpenHandle>,
        relative: String,
        write: bool,
        modified: bool,
    ) -> FileHandle {
        let handle = self.next_fh.fetch_add(1, Ordering::Relaxed);
        handles.insert(
            handle,
            OpenHandle {
                relative,
                write,
                modified,
            },
        );
        FileHandle(handle)
    }

    /// Answer an open for reading: now, or once the move under way has ended.
    fn open_for_read(&self, inode: u64, relative: String, reply: ReplyOpen) {
        let mut handles = self.open_handles.lock();
        match &mut *self.transition.lock() {
            Transition::Idle => {
                let handle = self.register(&mut handles, relative, false, false);
                reply.opened(handle, FopenFlags::empty());
            }
            Transition::Moving(waiting) => waiting.push((inode, reply)),
            Transition::Failed => reply.error(Errno::EIO),
        }
    }

    /// Have the kernel drop the attributes and the pages it holds of every file it was
    /// ever told of, except the ones in `keep`. The kernel waits for a page that is being
    /// read at this moment, so the callbacks must be free to answer: nothing is held here.
    fn invalidate(&self, keep: &HashSet<String>) -> Result<(), String> {
        // Before the session exists the kernel has asked for nothing, and holds nothing.
        let Some(notifier) = self.notifier.get() else {
            return Ok(());
        };
        let inodes: Vec<u64> = self
            .inodes
            .lock()
            .by_inode
            .iter()
            .filter(|(inode, path)| **inode != ROOT_INODE && !keep.contains(*path))
            .map(|(inode, _)| *inode)
            .collect();
        for inode in inodes {
            match notifier.inval_inode(INodeNo(inode), 0, 0) {
                Ok(()) => {}
                // An inode the kernel no longer holds, or a mount that is already gone.
                Err(err)
                    if matches!(
                        err.raw_os_error(),
                        Some(libc::ENOENT | libc::ENOTCONN | libc::ENODEV)
                    ) => {}
                Err(err) => {
                    let table = self.inodes.lock();
                    let path = table.path(inode).unwrap_or_default();
                    return Err(format!(
                        "the kernel kept its cache of {path} across a revision change: {err}"
                    ));
                }
            }
        }
        Ok(())
    }

    /// End the move under way, if there is one. On success the kernel has dropped what it
    /// cached of the old revision and the opens that waited are answered; on failure they
    /// fail, and so does every later one.
    fn end_transition(&self, reconciled: Result<(), String>) -> Result<(), String> {
        let keep: HashSet<String> = {
            let handles = self.open_handles.lock();
            if !matches!(*self.transition.lock(), Transition::Moving(_)) {
                return reconciled;
            }
            // The transition found these unchanged by the move, or would have failed.
            handles.values().map(|h| h.relative.clone()).collect()
        };
        let result = reconciled.and_then(|()| self.invalidate(&keep));
        let mut handles = self.open_handles.lock();
        let mut transition = self.transition.lock();
        let next = if result.is_ok() {
            Transition::Idle
        } else {
            Transition::Failed
        };
        let Transition::Moving(waiting) = std::mem::replace(&mut *transition, next) else {
            return result;
        };
        for (inode, reply) in waiting {
            let relative = self.inodes.lock().path(inode).map(str::to_owned);
            match relative {
                Some(relative) if result.is_ok() => {
                    let handle = self.register(&mut handles, relative, false, false);
                    reply.opened(handle, FopenFlags::empty());
                }
                _ => reply.error(Errno::EIO),
            }
        }
        result
    }
}

/// The paths a staged state hides from the projection: those it marks deleted and, in the
/// state of a merge, those in conflict that `mine`, the revision the workspace is at, has
/// no entry for. A path in conflict reads as that revision has it until it is resolved, and
/// the merged tree holds the incoming side's node where this side deleted the file.
async fn hidden_paths(
    repository: &Arc<RepositoryContext>,
    state: &State,
    mine: Option<&Arc<State>>,
) -> Result<HashSet<String>, StateError> {
    let mut hidden = HashSet::new();
    let mut directories = vec![(ROOT_NODE, String::new())];
    while let Some((directory, parent)) = directories.pop() {
        for id in state.node_children(repository.clone(), directory).await? {
            let node = state.node(repository.clone(), id).await?;
            if !node.is_dirty_or_staged() {
                continue;
            }
            let name = state.node_name_clone(repository.clone(), id).await?;
            let path = join_path(&parent, &name);
            if node.is_dirty_delete() || node.is_staged_delete() {
                hidden.insert(path.clone());
            } else if let Some(mine) = mine
                && node.is_staged_merge_unresolved()
            {
                match mine.find_node_link(repository.clone(), &path).await {
                    Ok(link) if link.is_valid() => {}
                    Ok(_) => {
                        hidden.insert(path.clone());
                    }
                    Err(err) if err.is_node_not_found() => {
                        hidden.insert(path.clone());
                    }
                    Err(err) => return Err(err),
                }
            }
            // Also below a deleted directory: when the directory is created again, the
            // files deleted from it must not come back with it.
            if node.is_directory() {
                directories.push((id, path));
            }
        }
    }
    Ok(hidden)
}

/// The deletions a staged merge carries to its commit: the merged state has no mark for
/// them, and a path that is not deleted has an entry in the overlay.
async fn carried_deletions(repository: &Arc<RepositoryContext>) -> Result<Vec<String>, String> {
    let Some(carry) = crate::merge_carry::load(repository.clone())
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(Vec::new());
    };
    let root = repository.require_path().map_err(|err| err.to_string())?;
    let mut deleted = Vec::new();
    for path in carry.paths {
        match std::fs::symlink_metadata(path.to_absolute_path(root)) {
            Ok(_) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                deleted.push(path.as_str().to_owned());
            }
            Err(err) => return Err(format!("Cannot inspect the overlay entry {path}: {err}")),
        }
    }
    Ok(deleted)
}

impl served::Provider for FuseWorkspace {
    fn before(&self, fence: served::Fence) -> BoxFuture<'_, Result<(), served::Refusal>> {
        Box::pin(async move {
            if let Some(reason) = self.tracking_error.lock().as_ref() {
                return Err(served::Refusal::Unknown(reason.clone()));
            }
            if fence == served::Fence::Moved {
                return Ok(());
            }
            // A file still open for writing can change after it is hashed. Refuse rather
            // than report or record a state the next write makes stale.
            let handles = self.open_handles.lock();
            let mut paths: Vec<&str> = handles
                .values()
                .filter(|h| h.write)
                .map(|h| h.relative.as_str())
                .collect();
            if !paths.is_empty() {
                paths.sort_unstable();
                paths.dedup();
                let more = paths.len().saturating_sub(MAX_REPORTED_OPEN);
                paths.truncate(MAX_REPORTED_OPEN);
                let mut listed = paths.join(", ");
                if more > 0 {
                    listed.push_str(&format!(" and {more} more"));
                }
                return Err(served::Refusal::Writers(format!(
                    "The mounted workspace has files open for writing ({listed}); close them \
                     and retry"
                )));
            }
            Ok(())
        })
    }

    fn transitions(&self) -> bool {
        true
    }

    fn begin_transition(&self) -> Result<Vec<String>, String> {
        let handles = self.open_handles.lock();
        let mut transition = self.transition.lock();
        match *transition {
            Transition::Idle => {}
            Transition::Moving(_) => {
                return Err("the mount is already moving to another revision".into());
            }
            Transition::Failed => {
                return Err(
                    "the mount failed an earlier move to another revision; remount it".into(),
                );
            }
        }
        *transition = Transition::Moving(Vec::new());
        Ok(handles.values().map(|h| h.relative.clone()).collect())
    }

    fn after(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async {
            let reconciled = self
                .refresh()
                .await
                .map_err(|err| format!("Cannot reconcile FUSE projection: {err}"));
            self.end_transition(reconciled).inspect_err(|err| {
                *self.tracking_error.lock() = Some(err.clone());
            })
        })
    }

    fn abandon(&self) {
        let reason = "A repository command ended before the mount was brought up to date";
        *self.tracking_error.lock() = Some(reason.into());
        let _ = self.end_transition(Err(reason.into()));
    }
}

fn mount_config(options: VfsMountOptions) -> fuser::Config {
    let mut config = fuser::Config::default();
    let mut mount_options = vec![MountOption::FSName("lore".to_string())];
    if options.allow_other {
        // `allow_other` is expressed through the session ACL, not as a mount option: fuser emits
        // `-o allow_other` from it and gates `auto_unmount` on it being something other than
        // `Owner`.
        config.acl = SessionACL::All;
    }
    if options.auto_unmount {
        mount_options.push(MountOption::AutoUnmount);
    }
    if options.read_only {
        mount_options.push(MountOption::RO);
    }
    config.mount_options = mount_options;
    // Bound the worker pool so multiple hydrating reads proceed concurrently rather than
    // serializing on a single event-loop thread.
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(4, 16));
    config.n_threads = Some(threads);
    config
}

/// Join a repository-relative parent path with a child name.
fn join_path(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
}

/// Milliseconds since the Unix epoch as a `SystemTime`.
fn ms_to_system_time(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

/// Build attributes for a projected entry from its kind, size, and revision timestamp.
fn file_attr(inode: u64, kind: EntryKind, size: u64, mtime_ms: u64) -> FileAttr {
    let time = ms_to_system_time(mtime_ms);
    let (kind, perm, nlink) = match kind {
        EntryKind::Directory => (FileType::Directory, 0o755, 2),
        EntryKind::File => (FileType::RegularFile, 0o644, 1),
    };
    FileAttr {
        ino: INodeNo(inode),
        size,
        blocks: size.div_ceil(512),
        atime: time,
        mtime: time,
        ctime: time,
        crtime: time,
        kind,
        perm,
        nlink,
        // Safety: getuid/getgid are always-succeeding syscalls with no preconditions.
        uid: unsafe { libc::getuid() },
        gid: unsafe { libc::getgid() },
        rdev: 0,
        blksize: 4096,
        flags: 0,
    }
}

/// Build attributes for a pass-through entry from its on-disk metadata.
fn attr_from_metadata(inode: u64, metadata: &std::fs::Metadata) -> FileAttr {
    use std::os::unix::fs::MetadataExt;

    let kind = FileType::from_std(metadata.file_type()).unwrap_or(FileType::RegularFile);
    let mtime = metadata.modified().unwrap_or(UNIX_EPOCH);
    FileAttr {
        ino: INodeNo(inode),
        size: metadata.len(),
        blocks: metadata.blocks(),
        atime: mtime,
        mtime,
        ctime: mtime,
        crtime: mtime,
        kind,
        perm: (metadata.mode() & 0o7777) as u16,
        nlink: metadata.nlink() as u32,
        uid: metadata.uid(),
        gid: metadata.gid(),
        rdev: metadata.rdev() as u32,
        blksize: 4096,
        flags: 0,
    }
}

/// Read up to `size` bytes at `offset` from a real backing file.
fn read_backing(path: &Path, offset: u64, size: u32) -> std::io::Result<Vec<u8>> {
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut buffer = Vec::with_capacity(size as usize);
    file.take(u64::from(size)).read_to_end(&mut buffer)?;
    Ok(buffer)
}

/// Write `data` at `offset` into a backing file, returning the number of bytes written.
fn write_at(path: &Path, offset: u64, data: &[u8]) -> std::io::Result<usize> {
    let mut file = OpenOptions::new().write(true).open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(data)?;
    Ok(data.len())
}

fn entry_kind_to_file_type(kind: EntryKind) -> FileType {
    match kind {
        EntryKind::Directory => FileType::Directory,
        EntryKind::File => FileType::RegularFile,
    }
}

/// How every kernel callback starts: it answers from the workspace only while the session
/// lasts. Once it is over the repository is no longer this mount's to read or change,
/// whatever the kernel still asks (see [`FuseWorkspace::end`]).
macro_rules! serving {
    ($fuse:ident, $reply:ident) => {
        let Some(_serving) = $fuse.workspace.serving() else {
            return $reply.error(Errno::ENOTCONN);
        };
    };
}

impl Filesystem for LoreFuse {
    fn init(&mut self, _req: &Request, _config: &mut KernelConfig) -> std::io::Result<()> {
        // Finish seeding the projection before answering the first kernel lookup.
        self.seed().map_err(std::io::Error::other)?;
        if self.workspace.commands.lock().is_none() {
            // No other process can change the anchors of a mount that answers commands:
            // it holds the repository lock, and refreshes after each command it runs.
            self.spawn_reconcile_poller();
        }
        Ok(())
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        serving!(self, reply);
        let Some(name) = name.to_str() else {
            reply.error(Errno::ENOENT);
            return;
        };
        let relative = {
            let table = self.workspace.inodes.lock();
            let Some(parent_path) = table.path(parent.0) else {
                reply.error(Errno::ENOENT);
                return;
            };
            join_path(parent_path, name)
        };
        let _epoch = self.workspace.epoch.read();

        // Pass-through wins over projection.
        if let Some(backing) = self.backing_path(&relative)
            && let Ok(metadata) = std::fs::symlink_metadata(&backing)
        {
            let inode = self.workspace.inodes.lock().intern(&relative);
            reply.entry(&TTL, &attr_from_metadata(inode, &metadata), Generation(0));
            return;
        }

        // A deleted path stays gone even though the projection still knows it.
        if self.is_whiteout(&relative) {
            reply.error(Errno::ENOENT);
            return;
        }

        let workspace = self.workspace.clone();
        let layers = self.current_layers();
        let path = relative.clone();
        self.answer(
            async move { core::try_resolve(&layers, &path).await },
            move |resolved| match resolved {
                Ok(Some(node)) => {
                    let inode = workspace.inodes.lock().intern(&relative);
                    let revision_ms = workspace.projection.lock().revision_ms;
                    reply.entry(
                        &TTL,
                        &file_attr(inode, node.kind(), node.size(), revision_ms),
                        Generation(0),
                    );
                }
                Ok(None) => reply.error(Errno::ENOENT),
                Err(err) => {
                    lore_error!("vfs lookup failed for {relative}: {err}");
                    reply.error(Errno::EIO);
                }
            },
        );
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        serving!(self, reply);
        if ino.0 == ROOT_INODE {
            reply.attr(
                &TTL,
                &self.projected_attr(ROOT_INODE, EntryKind::Directory, 0),
            );
            return;
        }

        let relative = {
            let table = self.workspace.inodes.lock();
            let Some(path) = table.path(ino.0) else {
                reply.error(Errno::ENOENT);
                return;
            };
            path.to_string()
        };

        let _epoch = self.workspace.epoch.read();
        self.reply_current_attr(ino.0, relative, reply);
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        serving!(self, reply);
        let relative = {
            let table = self.workspace.inodes.lock();
            let Some(path) = table.path(ino.0) else {
                reply.error(Errno::ENOENT);
                return;
            };
            path.to_string()
        };

        let parent_inode = if relative.is_empty() {
            ROOT_INODE
        } else {
            let parent = relative.rsplit_once('/').map_or("", |(head, _)| head);
            self.workspace.inodes.lock().intern(parent)
        };

        // "." and ".." lead; the kernel largely ignores their inode numbers.
        let mut listing: Vec<(u64, FileType, String)> = vec![
            (ino.0, FileType::Directory, ".".to_string()),
            (parent_inode, FileType::Directory, "..".to_string()),
        ];

        let mut seen: HashSet<String> = HashSet::new();
        let _epoch = self.workspace.epoch.read();

        // Pass-through entries from the backing directory take precedence.
        if let Some(backing) = self.backing_path(&relative)
            && let Ok(entries) = std::fs::read_dir(&backing)
        {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if !seen.insert(name.clone()) {
                    continue;
                }
                let kind = entry
                    .file_type()
                    .ok()
                    .and_then(FileType::from_std)
                    .unwrap_or(FileType::RegularFile);
                let child = join_path(&relative, &name);
                let child_inode = self.workspace.inodes.lock().intern(&child);
                listing.push((child_inode, kind, name));
            }
        }

        // Projected entries fill in the rest, minus anything deleted this session. A projection
        // that cannot be read fails the listing: a short one would pass for the whole directory.
        let workspace = self.workspace.clone();
        let layers = self.current_layers();
        let path = relative.clone();
        self.answer(
            async move { core::try_enumerate(&layers, &path).await },
            move |projected| {
                let projected = match projected {
                    Ok(projected) => projected,
                    Err(err) => {
                        lore_error!("vfs readdir failed for {relative}: {err}");
                        return reply.error(Errno::EIO);
                    }
                };
                for entry in projected {
                    let child = join_path(&relative, &entry.name);
                    if workspace.projection.lock().whiteouts.contains(&child)
                        || !seen.insert(entry.name.clone())
                    {
                        continue;
                    }
                    let child_inode = workspace.inodes.lock().intern(&child);
                    listing.push((child_inode, entry_kind_to_file_type(entry.kind), entry.name));
                }
                for (index, (child_inode, kind, name)) in
                    listing.into_iter().enumerate().skip(offset as usize)
                {
                    // The offset is a resume cookie: the index of the *next* entry to emit.
                    if reply.add(INodeNo(child_inode), (index + 1) as u64, kind, name) {
                        break;
                    }
                }
                reply.ok();
            },
        );
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        serving!(self, reply);
        let relative = {
            let table = self.workspace.inodes.lock();
            let Some(path) = table.path(ino.0) else {
                reply.error(Errno::ENOENT);
                return;
            };
            path.to_string()
        };
        let _epoch = self.workspace.epoch.read();

        // Pass-through file: read straight from the backing directory.
        if let Some(backing) = self.backing_path(&relative)
            && backing.is_file()
        {
            match read_backing(&backing, offset, size) {
                Ok(data) => reply.data(&data),
                Err(err) => {
                    lore_error!("vfs pass-through read failed for {relative}: {err}");
                    reply.error(Errno::EIO);
                }
            }
            return;
        }

        if self.is_whiteout(&relative) {
            reply.error(Errno::ENOENT);
            return;
        }

        // A read that waited for the server and failed is not waited for twice: the kernel
        // asks again at once, for the page that a failed readahead was to bring.
        if self.workspace.read_failed_just_now(ino.0) {
            reply.error(Errno::EIO);
            return;
        }

        // Projected file: hydrate the requested window through the neutral core. Finding the
        // file and reading the window are one request, and share its time.
        enum Window {
            Missing,
            Directory,
            Content(Vec<u8>),
        }
        let started = Instant::now();
        let workspace = self.workspace.clone();
        let layers = self.current_layers();
        let path = relative.clone();
        self.answer(
            async move {
                let Some(resolved) = core::try_resolve(&layers, &path)
                    .await
                    .map_err(|err| err.to_string())?
                else {
                    return Ok(Window::Missing);
                };
                if resolved.kind() == EntryKind::Directory {
                    return Ok(Window::Directory);
                }
                let mut buffer = vec![0u8; size as usize];
                let read = core::read_range(&resolved, offset, &mut buffer)
                    .await
                    .map_err(|err| err.to_string())?;
                buffer.truncate(read);
                Ok::<_, String>(Window::Content(buffer))
            },
            move |window| match window {
                Ok(Window::Content(buffer)) => reply.data(&buffer),
                Ok(Window::Missing) => reply.error(Errno::ENOENT),
                Ok(Window::Directory) => reply.error(Errno::EISDIR),
                Err(err) => {
                    workspace.read_failed(ino.0, started.elapsed());
                    lore_error!("vfs projected read failed for {relative}: {err}");
                    reply.error(Errno::EIO);
                }
            },
        );
    }

    fn open(&self, _req: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        serving!(self, reply);
        let relative = {
            let table = self.workspace.inodes.lock();
            let Some(path) = table.path(ino.0) else {
                reply.error(Errno::ENOENT);
                return;
            };
            path.to_string()
        };
        // An open for reading changes nothing, and is recorded only so that a move to
        // another revision knows the file is being read.
        if flags.acc_mode() == OpenAccMode::O_RDONLY {
            return self.workspace.open_for_read(ino.0, relative, reply);
        }
        let _mutation = match self.mutation() {
            Ok(permit) => permit,
            Err(err) => return reply.error(err),
        };
        // Materialize the file so writes modify it in place.
        if let Err(err) = self.copy_up(&relative) {
            self.log_error(format_args!("vfs copy-up failed for {relative}: {err}"));
            reply.error(Errno::EIO);
            return;
        }
        let handle = self.workspace.register(
            &mut self.workspace.open_handles.lock(),
            relative,
            true,
            false,
        );
        reply.opened(handle, FopenFlags::FOPEN_DIRECT_IO);
    }

    fn write(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        serving!(self, reply);
        let _mutation = match self.mutation() {
            Ok(permit) => permit,
            Err(err) => return reply.error(err),
        };
        let mut handles = self.workspace.open_handles.lock();
        let Some(handle) = handles.get_mut(&fh.0).filter(|handle| handle.write) else {
            return reply.error(Errno::EBADF);
        };
        let relative = &handle.relative;
        let Some(backing) = self.backing_dir.as_ref() else {
            reply.error(Errno::EROFS);
            return;
        };
        match write_at(&backing.join(relative), offset, data) {
            Ok(written) => {
                if !handle.modified {
                    if let Err(err) = self.report_dirty(&[relative]) {
                        return reply.error(err);
                    }
                    handle.modified = true;
                }
                reply.written(written as u32);
            }
            Err(err) => {
                // write_all can return an error after a short write.
                reply.error(
                    self.tracking_failed(format!("FUSE write failed for {relative}: {err}")),
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        _mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<BsdFileFlags>,
        reply: ReplyAttr,
    ) {
        serving!(self, reply);
        let relative = {
            let table = self.workspace.inodes.lock();
            let Some(path) = table.path(ino.0) else {
                reply.error(Errno::ENOENT);
                return;
            };
            path.to_string()
        };

        // Only truncation is materialized; other attribute changes are accepted without
        // persistence (the mount reports revision/overlay metadata). Truncation (including the
        // size=0 the kernel issues for O_TRUNC) copies the file up and resizes it in the overlay.
        if let Some(new_size) = size {
            let _mutation = match self.mutation() {
                Ok(permit) => permit,
                Err(err) => return reply.error(err),
            };
            let Some(backing) = self.backing_dir.as_ref() else {
                reply.error(Errno::EROFS);
                return;
            };
            if let Err(err) = self.copy_up(&relative) {
                lore_error!("vfs copy-up (truncate) failed for {relative}: {err}");
                reply.error(Errno::EIO);
                return;
            }
            match OpenOptions::new()
                .write(true)
                .open(backing.join(&relative))
                .and_then(|file| file.set_len(new_size))
            {
                Ok(()) => {
                    if let Err(err) = self.report_dirty(&[&relative]) {
                        return reply.error(err);
                    }
                }
                Err(err) => {
                    lore_error!("vfs truncate failed for {relative}: {err}");
                    reply.error(Errno::EIO);
                    return;
                }
            }
        }

        let _epoch = self.workspace.epoch.read();
        self.reply_current_attr(ino.0, relative, reply);
    }

    fn release(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        serving!(self, reply);
        self.workspace.open_handles.lock().remove(&fh.0);
        reply.ok();
    }

    fn flush(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        serving!(self, reply);
        reply.ok();
    }

    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        _flags: i32,
        reply: ReplyCreate,
    ) {
        serving!(self, reply);
        let _mutation = match self.mutation() {
            Ok(permit) => permit,
            Err(err) => return reply.error(err),
        };
        let relative = match self.child_relative(parent, name) {
            Ok(relative) => relative,
            Err(err) => return reply.error(err),
        };
        let Some(backing) = self.backing_dir.as_ref() else {
            reply.error(Errno::EROFS);
            return;
        };
        let target = backing.join(&relative);
        if let Some(dir) = target.parent()
            && let Err(err) = std::fs::create_dir_all(dir)
        {
            lore_error!("vfs create (parent dirs) failed for {relative}: {err}");
            reply.error(Errno::EIO);
            return;
        }
        if let Err(err) = std::fs::File::create(&target) {
            lore_error!("vfs create failed for {relative}: {err}");
            reply.error(Errno::EIO);
            return;
        }
        self.workspace.projection.lock().whiteouts.remove(&relative);
        if let Err(err) = self.report_dirty(&[&relative]) {
            return reply.error(err);
        }

        let inode = self.workspace.inodes.lock().intern(&relative);
        match self.current_attr(inode, &relative) {
            Ok(Some(attr)) => {
                let handle = self.workspace.register(
                    &mut self.workspace.open_handles.lock(),
                    relative,
                    true,
                    true,
                );
                reply.created(
                    &TTL,
                    &attr,
                    Generation(0),
                    handle,
                    FopenFlags::FOPEN_DIRECT_IO,
                );
            }
            Ok(None) | Err(_) => reply.error(Errno::EIO),
        }
    }

    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        serving!(self, reply);
        let _mutation = match self.mutation() {
            Ok(permit) => permit,
            Err(err) => return reply.error(err),
        };
        let relative = match self.child_relative(parent, name) {
            Ok(relative) => relative,
            Err(err) => return reply.error(err),
        };
        let Some(backing) = self.backing_dir.as_ref() else {
            reply.error(Errno::EROFS);
            return;
        };
        if let Err(err) = std::fs::create_dir_all(backing.join(&relative)) {
            lore_error!("vfs mkdir failed for {relative}: {err}");
            reply.error(Errno::EIO);
            return;
        }
        self.workspace.projection.lock().whiteouts.remove(&relative);
        if let Err(err) = self.report_dirty(&[&relative]) {
            return reply.error(err);
        }
        let inode = self.workspace.inodes.lock().intern(&relative);
        match self.current_attr(inode, &relative) {
            Ok(Some(attr)) => reply.entry(&TTL, &attr, Generation(0)),
            Ok(None) | Err(_) => reply.error(Errno::EIO),
        }
    }

    // The overlay is the mount's own scratch/upper layer (not repository-internal storage), so
    // these operate on it with raw filesystem calls; the tracked change is reported through the
    // write-token-gated dirty anchor.
    #[allow(clippy::disallowed_methods)]
    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        serving!(self, reply);
        let _mutation = match self.mutation() {
            Ok(permit) => permit,
            Err(err) => return reply.error(err),
        };
        let relative = match self.child_relative(parent, name) {
            Ok(relative) => relative,
            Err(err) => return reply.error(err),
        };
        if self
            .workspace
            .open_handles
            .lock()
            .values()
            .any(|h| h.write && h.relative == relative)
        {
            return reply.error(Errno::EBUSY);
        }
        if let Some(target) = self.backing_path(&relative)
            && let Err(err) = std::fs::remove_file(target)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            lore_error!("vfs unlink failed for {relative}: {err}");
            return reply.error(Errno::EIO);
        }
        // Hide the projected entry so the delete sticks, and report it.
        self.workspace
            .projection
            .lock()
            .whiteouts
            .insert(relative.clone());
        if let Err(err) = self.report_dirty(&[&relative]) {
            return reply.error(err);
        }
        reply.ok();
    }

    #[allow(clippy::disallowed_methods)] // overlay scratch write; see `unlink`
    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        serving!(self, reply);
        let _mutation = match self.mutation() {
            Ok(permit) => permit,
            Err(err) => return reply.error(err),
        };
        let relative = match self.child_relative(parent, name) {
            Ok(relative) => relative,
            Err(err) => return reply.error(err),
        };
        // A cold projected directory need not have a backing directory. Check its logical
        // children before touching the upper or we could silently remove a nonempty tree.
        match self.enumerate(&relative) {
            Ok(entries)
                if entries
                    .iter()
                    .any(|e| !self.is_whiteout(&join_path(&relative, &e.name))) =>
            {
                return reply.error(Errno::ENOTEMPTY);
            }
            Err(_) => return reply.error(Errno::EIO),
            Ok(_) => {}
        }
        if let Some(backing) = self.backing_dir.as_ref() {
            let target = backing.join(&relative);
            if target.is_dir()
                && let Err(err) = std::fs::remove_dir(&target)
            {
                lore_error!("vfs rmdir failed for {relative}: {err}");
                reply.error(Errno::EIO);
                return;
            }
        }
        self.workspace
            .projection
            .lock()
            .whiteouts
            .insert(relative.clone());
        if let Err(err) = self.report_dirty(&[&relative]) {
            return reply.error(err);
        }
        reply.ok();
    }

    #[allow(clippy::disallowed_methods)] // overlay scratch write; see `unlink`
    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        reply: ReplyEmpty,
    ) {
        serving!(self, reply);
        let _mutation = match self.mutation() {
            Ok(permit) => permit,
            Err(err) => return reply.error(err),
        };
        let (from, to) = match (
            self.child_relative(parent, name),
            self.child_relative(newparent, newname),
        ) {
            (Ok(from), Ok(to)) => (from, to),
            (Err(err), _) | (_, Err(err)) => return reply.error(err),
        };
        let Some(backing) = self.backing_dir.as_ref() else {
            reply.error(Errno::EROFS);
            return;
        };
        if from == to {
            return reply.ok();
        }
        if self
            .workspace
            .open_handles
            .lock()
            .values()
            .any(|h| h.write && (h.relative == from || h.relative == to))
        {
            return reply.error(Errno::EBUSY);
        }
        // Moving just the upper directory would lose the projected part of its subtree.
        // Reject directory moves rather than materializing or dropping those cold children.
        match self.current_attr(0, &from) {
            Ok(Some(attr)) if attr.kind == FileType::RegularFile => {}
            Ok(Some(_)) => return reply.error(Errno::EOPNOTSUPP),
            Ok(None) => return reply.error(Errno::ENOENT),
            Err(_) => return reply.error(Errno::EIO),
        }
        if flags.bits() & !libc::RENAME_NOREPLACE != 0 {
            return reply.error(Errno::EOPNOTSUPP);
        }
        match self.current_attr(0, &to) {
            Ok(Some(_)) if flags.bits() & libc::RENAME_NOREPLACE != 0 => {
                return reply.error(Errno::EEXIST);
            }
            Ok(Some(attr)) if attr.kind != FileType::RegularFile => {
                return reply.error(Errno::EISDIR);
            }
            Err(_) => return reply.error(Errno::EIO),
            _ => {}
        }
        // Materialize the source so there is a file to move.
        if let Err(err) = self.copy_up(&from) {
            lore_error!("vfs rename copy-up failed for {from}: {err}");
            reply.error(Errno::EIO);
            return;
        }
        let destination = backing.join(&to);
        if let Some(dir) = destination.parent()
            && let Err(err) = std::fs::create_dir_all(dir)
        {
            lore_error!("vfs rename (parent dirs) failed for {to}: {err}");
            reply.error(Errno::EIO);
            return;
        }
        if let Err(err) = std::fs::rename(backing.join(&from), &destination) {
            lore_error!("vfs rename failed for {from} -> {to}: {err}");
            reply.error(Errno::EIO);
            return;
        }
        {
            let mut projection = self.workspace.projection.lock();
            projection.whiteouts.insert(from.clone());
            projection.whiteouts.remove(&to);
        }
        if let Err(err) = self.report_dirty(&[&from, &to]) {
            return reply.error(err);
        }
        reply.ok();
    }
}

/// Serve a virtual workspace at `mountpoint`, blocking until it is unmounted. `backing_dir` is
/// the writable overlay/pass-through layer; when `None` it falls back to the `LORE_VFS_BACKING`
/// environment variable.
pub fn serve(
    mountpoint: impl AsRef<Path>,
    repository: Arc<RepositoryContext>,
    state: Arc<State>,
    layer: Option<VirtualLayer>,
    prefetch: Option<&str>,
    backing_dir: Option<PathBuf>,
    mount_options: VfsMountOptions,
) -> Result<(), String> {
    let backing_dir =
        backing_dir.or_else(|| std::env::var_os("LORE_VFS_BACKING").map(PathBuf::from));

    let mount = std::fs::canonicalize(mountpoint.as_ref()).map_err(|err| err.to_string())?;
    let metadata = std::fs::canonicalize(
        repository
            .require_metadata_path()
            .map_err(|err| err.to_string())?,
    )
    .map_err(|err| err.to_string())?;
    let backing_dir = backing_dir
        .map(std::fs::canonicalize)
        .transpose()
        .map_err(|err| err.to_string())?;
    if metadata.starts_with(&mount)
        || backing_dir
            .as_ref()
            .is_some_and(|upper| upper.starts_with(&mount) || mount.starts_with(upper))
    {
        return Err(
            "FUSE must not cover its repository metadata or overlap its backing directory".into(),
        );
    }
    // A read-only or shared mount answers too: the transport admits only the same OS user
    // whoever may read the mount, and a read-only mount only commands that change nothing.
    let commands = layer.is_none()
        && backing_dir.as_ref().is_some_and(|upper| {
            !metadata.starts_with(upper)
                && !upper.starts_with(metadata.join(repository.format.dot_dir()))
        });
    let fuse = LoreFuse::new(
        repository.clone(),
        state.clone(),
        layer,
        backing_dir,
        execution_context(),
    )
    .with_mount_options(mount_options);
    if commands {
        // Listen before the mount appears, so there is no moment at which a workspace is
        // served but its repository cannot be queried. A command never goes through the
        // mountpoint: it reads the overlay and the stores.
        fuse.seed()?;
        let commands = served::open(served::Owner {
            repository: fuse.base_module(),
            mountpoint: mount.clone(),
            read_only: fuse.mount_options.read_only,
            gate: fuse.workspace.gate.clone(),
            provider: fuse.workspace.clone(),
        })?;
        *fuse.workspace.commands.lock() = Some(commands);
    }

    if let Some(prefetch) = prefetch
        && let Ok(file) = std::fs::File::open(prefetch)
    {
        use std::io::BufRead;
        let paths: Vec<String> = std::io::BufReader::new(file)
            .lines()
            .map_while(Result::ok)
            .collect();
        lore_info!("Prefetching {} files", paths.len());
        let repository = repository.clone();
        let state = state.clone();
        lore_spawn!(async move {
            core::prefetch(repository, state, paths).await;
        });
    }

    lore_info!(
        "Serving Lore FUSE mount at {}",
        mountpoint.as_ref().display()
    );
    fuse.run(mount)
        .map_err(|err| format!("Lore FUSE mount failed: {err}"))?;
    lore_info!("Lore FUSE mount exited");
    Ok(())
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;

    use super::*;
    use crate::repository::served::Fence;
    use crate::repository::served::Provider;
    use crate::repository::served::Refusal;

    fn workspace() -> FuseWorkspace {
        FuseWorkspace {
            projection: Mutex::new(Projection {
                layers: Arc::new(Vec::new()),
                revision_ms: 0,
                anchors: None,
                staged_revision: None,
                whiteouts: HashSet::new(),
            }),
            epoch: RwLock::new(()),
            inodes: Mutex::new(InodeTable::new()),
            open_handles: Mutex::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
            transition: Mutex::new(Transition::Idle),
            notifier: OnceLock::new(),
            gate: Arc::default(),
            tracking_error: Mutex::new(None),
            over: RwLock::new(false),
            late: Mutex::new(0),
            none_late: Condvar::new(),
            read_failures: Mutex::new(HashMap::new()),
            commands: Mutex::new(None),
            reconcile_stop: AtomicBool::new(false),
            reconcile_handle: Mutex::new(None),
            tracking: Mutex::new(None),
        }
    }

    fn open(workspace: &FuseWorkspace, handle: u64, relative: &str) {
        open_as(workspace, handle, relative, true);
    }

    fn open_as(workspace: &FuseWorkspace, handle: u64, relative: &str, write: bool) {
        workspace.open_handles.lock().insert(
            handle,
            OpenHandle {
                relative: relative.to_string(),
                write,
                modified: false,
            },
        );
    }

    #[test]
    fn a_command_runs_when_nothing_is_open_for_writing() {
        assert!(block_on(workspace().before(Fence::Recorded)).is_ok());
    }

    #[test]
    fn a_command_is_refused_while_files_are_open_for_writing() {
        let workspace = workspace();
        for (handle, relative) in [
            (1, "d.bin"),
            (2, "a.bin"),
            (3, "a.bin"),
            (4, "c.bin"),
            (5, "b.bin"),
        ] {
            open(&workspace, handle, relative);
        }
        let Err(Refusal::Writers(reason)) = block_on(workspace.before(Fence::Recorded)) else {
            panic!("open write handles must refuse the command as a writer conflict");
        };
        assert!(
            reason.contains("(a.bin, b.bin, c.bin and 1 more)"),
            "{reason}"
        );

        // The refusal lasts exactly as long as the handles do.
        workspace.open_handles.lock().clear();
        assert!(block_on(workspace.before(Fence::Recorded)).is_ok());
    }

    #[test]
    fn readers_do_not_refuse_a_command_and_a_move_is_told_of_every_open_file() {
        let workspace = workspace();
        open_as(&workspace, 1, "read.bin", false);
        assert!(block_on(workspace.before(Fence::Recorded)).is_ok());
        open(&workspace, 2, "written.bin");
        // Which of them stand in the way depends on where the move goes: it is asked.
        assert!(block_on(workspace.before(Fence::Moved)).is_ok());
        let mut open = workspace.begin_transition().expect("begin");
        open.sort();
        assert_eq!(open, ["read.bin", "written.bin"]);
        assert!(workspace.begin_transition().is_err(), "one move at a time");
        // The projection of this bare workspace has no repository to refresh from; ending
        // the move is what is under test.
        assert!(workspace.end_transition(Ok(())).is_ok());
        assert!(workspace.begin_transition().is_ok());
        assert!(workspace.end_transition(Err("no".into())).is_err());
        let refused = workspace.begin_transition().expect_err("failed for good");
        assert!(refused.contains("remount it"), "{refused}");
    }

    #[test]
    fn a_command_is_refused_once_a_change_went_unrecorded() {
        let workspace = workspace();
        *workspace.tracking_error.lock() = Some("Cannot track [\"a.bin\"]: store failed".into());
        let Err(Refusal::Unknown(reason)) = block_on(workspace.before(Fence::Recorded)) else {
            panic!("an unrecorded change must refuse the command for good");
        };
        assert!(reason.contains("Cannot track"), "{reason}");
        // Nothing but a remount clears it: the staged state no longer matches the overlay.
        assert!(matches!(
            block_on(workspace.before(Fence::Recorded)),
            Err(Refusal::Unknown(_))
        ));
    }

    #[test]
    fn a_session_that_ends_waits_for_its_callbacks_and_refuses_the_next() {
        let workspace = Arc::new(workspace());
        let answering = workspace
            .serving()
            .expect("a callback is answered while the session lasts");
        let ending = thread::spawn({
            let workspace = workspace.clone();
            move || workspace.end()
        });
        // The callback is still answering: the end has to wait for it.
        thread::sleep(Duration::from_millis(100));
        assert!(!ending.is_finished());
        drop(answering);
        ending.join().expect("end");
        assert!(workspace.serving().is_none());
        // Ending twice is ending once.
        workspace.end();
        assert!(workspace.serving().is_none());
    }

    #[test]
    fn deferred_replies_are_bounded_and_return_their_slots() {
        let workspace = Arc::new(workspace());
        // These are accounting tokens only; no requests or threads are started.
        let mut permits: Vec<_> = (0..LATE_REQUESTS)
            .map(|_| Late::new(&workspace).expect("slot"))
            .collect();
        assert!(Late::new(&workspace).is_none());
        drop(permits.pop());
        assert!(Late::new(&workspace).is_some());
        drop(permits);
        assert_eq!(*workspace.late.lock(), 0);
    }

    #[test]
    fn shutdown_and_projection_replacement_drain_deferred_replies() {
        for shutdown in [false, true] {
            let workspace = Arc::new(workspace());
            let late = {
                let _serving = workspace.serving().expect("session open");
                let _epoch = workspace.epoch.read();
                Late::new(&workspace).expect("slot")
            };
            let (done, completed) = mpsc::channel();
            let worker = thread::spawn({
                let workspace = workspace.clone();
                move || {
                    if shutdown {
                        workspace.end();
                    } else {
                        workspace.replace_projection(Projection {
                            layers: Arc::default(),
                            revision_ms: 1,
                            anchors: None,
                            staged_revision: None,
                            whiteouts: HashSet::new(),
                        });
                    }
                    let _ = done.send(());
                }
            });
            // Observe the fence, not an arbitrary sleep. No new callback can join the
            // draining set once shutdown is visible or the writer owns the epoch.
            let until = Instant::now() + Duration::from_secs(5);
            let fenced = || {
                if shutdown {
                    workspace.serving().is_none()
                } else {
                    workspace.epoch.try_read().is_none()
                }
            };
            while !fenced() {
                assert!(Instant::now() < until, "the fence did not start");
                assert_eq!(
                    completed.recv_timeout(Duration::from_millis(10)),
                    Err(mpsc::RecvTimeoutError::Timeout),
                    "the fence finished without draining replies"
                );
            }
            assert_eq!(
                completed.recv_timeout(Duration::from_millis(50)),
                Err(mpsc::RecvTimeoutError::Timeout),
                "the fence returned before the deferred reply landed"
            );
            assert_eq!(workspace.projection.lock().revision_ms, 0);
            drop(late);
            completed
                .recv_timeout(Duration::from_secs(5))
                .expect("fence released");
            worker.join().expect("fence");
            assert_eq!(workspace.projection.lock().revision_ms, u64::from(!shutdown));
        }
    }
}
