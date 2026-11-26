// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::collections::HashMap;
use std::collections::HashSet;
use std::fs::File;
use std::io::BufRead;
use std::io::Read;
use std::io::Write;
#[cfg(target_os = "windows")]
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use dashmap::DashMap;
use futures::future::BoxFuture;
use lore_base::lore_spawn;
use lore_base::runtime::LORE_CONTEXT;
use lore_base::runtime::runtime;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::RwLock;
use parking_lot::RwLockReadGuard;
use tokio::io::AsyncReadExt;
use tokio::time::Instant;
use windows_sys::Win32;
use windows_sys::Win32::Storage::ProjectedFileSystem;

use crate::change::FileAction;
use crate::filter::FilterMode;
use crate::interface::ExecutionContext;
use crate::lore::Context;
use crate::lore::Hash;
use crate::lore::execution_context;
use crate::lore_debug;
use crate::lore_error;
use crate::lore_info;
use crate::repository::RepositoryContext;
use crate::repository::clone::VirtualLayer;
use crate::repository::served;
use crate::state::State;
use crate::util::path::RelativePath;
use crate::vfs::core;
use crate::vfs::core::EntryKind;
use crate::vfs::core::ResolvedNode;

pub(crate) const DOT_PROJFSID: &str = ".projfsid";

#[repr(transparent)]
#[derive(Debug, Copy, Clone, PartialEq)]
struct Win32Error(u32);

impl Win32Error {
    pub fn from(error_code: i32) -> Self {
        Self(error_code as u32)
    }

    pub fn get_last_error() -> Self {
        Self(unsafe { Win32::Foundation::GetLastError() })
    }
}

impl std::fmt::Display for Win32Error {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let error_code = self.0;
        let mut buffer = Vec::with_capacity(1000);

        let length = unsafe {
            Win32::System::Diagnostics::Debug::FormatMessageW(
                Win32::System::Diagnostics::Debug::FORMAT_MESSAGE_FROM_SYSTEM
                    | Win32::System::Diagnostics::Debug::FORMAT_MESSAGE_IGNORE_INSERTS,
                std::ptr::null(),
                error_code,
                0,
                buffer.as_mut_ptr(),
                buffer.capacity() as u32,
                std::ptr::null_mut(),
            )
        } as usize;

        let message = if length == 0 {
            None
        } else {
            unsafe {
                buffer.set_len(length);
            }
            String::from_utf16(&buffer).ok()
        };

        if let Some(message) = message {
            write!(fmt, "{message} ({error_code:#08x})")
        } else {
            write!(fmt, "{error_code:#08x}")
        }
    }
}

struct InstanceContext {
    execution: std::sync::Arc<ExecutionContext>,
    instance: ProjectedFileSystem::PRJ_NAMESPACE_VIRTUALIZATION_CONTEXT,
    instance_info: ProjectedFileSystem::PRJ_VIRTUALIZATION_INSTANCE_INFO,
    /// The projection layers. Held behind a lock so the served revision can be swapped when the
    /// branch anchor advances (reconciliation after sync); callbacks clone the inner `Arc` out
    /// of the lock rather than holding it across async work.
    layers: Arc<Mutex<Arc<Vec<VirtualLayer>>>>,
    entry_map: DashMap<Context, EnumerationInstance>,
    file_log: Option<Mutex<File>>,
    /// Notifications contain mount-relative paths, not store writes. The owner drains them
    /// under the same gate as commands, never while ProjFS is waiting on a callback.
    pending: Arc<Mutex<HashSet<String>>>,
    /// Repository-relative paths with a staged delete, hidden from the projection so a delete
    /// performed outside this mount (CLI, sync from elsewhere) is not undone by the projected
    /// entry reappearing. Local deletes through the mount are additionally tombstoned on disk
    /// by ProjFS itself, which is what persists them across remounts.
    hidden: Arc<Mutex<HashSet<String>>>,
    shared: Arc<MountState>,
}

impl InstanceContext {
    /// Snapshot of the current projection layers (cloned out of the swap lock).
    fn current_layers(&self) -> Arc<Vec<VirtualLayer>> {
        self.layers.lock().clone()
    }

    /// Whether a repository-relative path has a staged delete and is hidden from projection.
    fn is_hidden(&self, relative: &str) -> bool {
        self.hidden.lock().contains(relative)
    }
}

/// Tells whether a move to another revision changes what the workspace holds at a path.
/// `true` also when that cannot be told.
pub(crate) type Changes = Arc<dyn Fn(String) -> BoxFuture<'static, bool> + Send + Sync>;

enum Transition {
    Idle,
    /// A command is moving the workspace to another revision. Until it ends, a path the move
    /// changes is not answered from the projection: the answer would be of the revision the
    /// workspace is leaving.
    Moving(Changes),
    /// What is on disk is no longer known to match the revision the workspace is at.
    Failed(String),
}

/// A file or directory other processes hold handles to.
struct Open {
    /// As its first opener spelled it.
    path: String,
    directory: bool,
    handles: usize,
}

/// What the `ProjFS` callbacks and the commands the owner runs agree on.
struct MountState {
    /// Held shared by a callback from the moment it reads the projection until it has
    /// answered, and exclusively while the projection is replaced: an answer made from the
    /// old revision is on disk before the new one is served, where the replacement finds it.
    epoch: RwLock<()>,
    transition: Mutex<Transition>,
    /// Signalled when a move ends.
    moved: Condvar,
    /// By lowercased workspace path. `ProjFS` tells of every handle another process opens
    /// before that process is given it, and of its close.
    opens: Mutex<HashMap<String, Open>>,
    /// Nonzero while the owner lists what is on disk: its own enumerations then project
    /// nothing, so what a listing returns is exactly what the directory holds.
    disk_only: AtomicUsize,
}

impl MountState {
    fn opened(&self, path: &str, directory: bool) {
        self.opens
            .lock()
            .entry(path.to_lowercase())
            .or_insert_with(|| Open {
                path: path.to_owned(),
                directory,
                handles: 0,
            })
            .handles += 1;
    }

    /// A close with no open on record is of a handle older than the mount.
    fn closed(&self, path: &str) {
        let mut opens = self.opens.lock();
        let key = path.to_lowercase();
        if let Some(open) = opens.get_mut(&key) {
            open.handles -= 1;
            if open.handles == 0 {
                opens.remove(&key);
            }
        }
    }

    /// A handle keeps following its file: closes are reported under the new name, also for
    /// everything beneath a renamed directory.
    fn renamed(&self, from: &str, to: &str) {
        let mut opens = self.opens.lock();
        let from_key = from.to_lowercase();
        let beneath = format!("{from_key}/");
        let moved: Vec<String> = opens
            .keys()
            .filter(|key| **key == from_key || key.starts_with(&beneath))
            .cloned()
            .collect();
        for key in moved {
            let Some(mut open) = opens.remove(&key) else {
                continue;
            };
            // Renamed out of the mount: its close is no longer reported.
            if to.is_empty() {
                continue;
            }
            open.path = format!("{to}{}", &open.path[from.len()..]);
            match opens.entry(open.path.to_lowercase()) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    entry.get_mut().handles += open.handles;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(open);
                }
            }
        }
    }

    fn is_open(&self, path: &str) -> bool {
        self.opens.lock().contains_key(&path.to_lowercase())
    }

    fn failure(&self) -> Option<String> {
        match &*self.transition.lock() {
            Transition::Failed(reason) => Some(reason.clone()),
            _ => None,
        }
    }
}

/// What `ProjFS` holds on disk for a file or directory of the workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileState {
    /// A stand-in for what the provider projected at the time it was created, with or
    /// without the content. It still stands for that as long as nothing renamed it.
    Placeholder,
    /// A placeholder whose timestamps or attributes were changed.
    DirtyPlaceholder,
    /// Local content: written, created or copied here.
    Full,
}

/// An entry that exists on disk, as opposed to one the provider only projects.
pub(crate) struct OnDisk {
    /// Workspace path, with forward slashes.
    pub path: String,
    pub directory: bool,
    pub state: FileState,
}

/// What [`Provider::remove`] found.
#[derive(Debug)]
pub(crate) enum Removed {
    /// Nothing is on disk there.
    Absent,
    Deleted,
    /// Something is there that the flags given do not allow to be removed. The causes are
    /// those of `PRJ_UPDATE_FAILURE_CAUSES`.
    Local(i32),
    /// A directory that still holds something on disk.
    NotEmpty,
    Failed(String),
}

pub(crate) const ALLOW_NONE: i32 = ProjectedFileSystem::PRJ_UPDATE_NONE;
pub(crate) const ALLOW_DIRTY_METADATA: i32 = ProjectedFileSystem::PRJ_UPDATE_ALLOW_DIRTY_METADATA;
pub(crate) const ALLOW_DIRTY_DATA: i32 = ProjectedFileSystem::PRJ_UPDATE_ALLOW_DIRTY_DATA;
pub(crate) const ALLOW_TOMBSTONE: i32 = ProjectedFileSystem::PRJ_UPDATE_ALLOW_TOMBSTONE;
pub(crate) const ALLOW_READ_ONLY: i32 = ProjectedFileSystem::PRJ_UPDATE_ALLOW_READ_ONLY;
pub(crate) const CAUSE_DIRTY_DATA: i32 = ProjectedFileSystem::PRJ_UPDATE_FAILURE_CAUSE_DIRTY_DATA;
pub(crate) const CAUSE_TOMBSTONE: i32 = ProjectedFileSystem::PRJ_UPDATE_FAILURE_CAUSE_TOMBSTONE;

/// Handles that keep every other process from opening the entries a move replaces, held
/// from the moment the move is found possible until the entries are gone.
///
/// `ProjFS` reports an open after the fact and cannot refuse it, and it replaces a file
/// under a handle that shares deletion: the reader would go on reading the old revision.
/// A handle with delete access that shares only deletion is what stops that. It cannot be
/// opened while any other handle can read or write the file, no handle that can is opened
/// while it is held, and `ProjFS` can still remove the entry beneath it.
pub(crate) struct Held(#[allow(dead_code)] Vec<File>);

fn fence_entry(path: &Path) -> std::io::Result<File> {
    std::fs::OpenOptions::new()
        .access_mode(Win32::Storage::FileSystem::DELETE)
        .share_mode(Win32::Storage::FileSystem::FILE_SHARE_DELETE)
        .custom_flags(
            Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS
                | Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT,
        )
        .open(path)
}

/// Whether some handle to the file can write it, or keeps everyone else from reading it:
/// either way its content cannot be recorded now. Opening it for reading while refusing to
/// share it with writers fails exactly then.
fn open_for_writing(path: &Path) -> bool {
    let opened = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(
            Win32::Storage::FileSystem::FILE_SHARE_READ
                | Win32::Storage::FileSystem::FILE_SHARE_DELETE,
        )
        .custom_flags(Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path);
    match opened {
        Ok(_) => false,
        // Closed and deleted since it was reported open.
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => true,
    }
}

/// What `ProjFS` holds on disk at `path`; `None` when nothing is there.
pub(crate) fn on_disk_state(path: &Path) -> Result<Option<FileState>, String> {
    let wide: Vec<_> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut state = 0;
    // Safety: Win32 API call with a valid, null-terminated path
    let result = unsafe { ProjectedFileSystem::PrjGetOnDiskFileState(wide.as_ptr(), &mut state) };
    if result == ERROR_FILE_NOT_FOUND || result == ERROR_PATH_NOT_FOUND {
        return Ok(None);
    }
    if result != 0 {
        return Err(format!(
            "Cannot tell what {} is on disk: {}",
            path.display(),
            Win32Error::from(result)
        ));
    }
    if state & ProjectedFileSystem::PRJ_FILE_STATE_TOMBSTONE != 0 {
        return Ok(None);
    }
    // An entry of a directory that was created here has no state of its own.
    if state == 0 || state & ProjectedFileSystem::PRJ_FILE_STATE_FULL != 0 {
        return Ok(Some(FileState::Full));
    }
    if state & ProjectedFileSystem::PRJ_FILE_STATE_DIRTY_PLACEHOLDER != 0 {
        return Ok(Some(FileState::DirtyPlaceholder));
    }
    Ok(Some(FileState::Placeholder))
}

/// Everything beneath `root` that is on disk, with its state. Run while the provider's own
/// enumerations project nothing. A directory created here that the workspace's filters
/// exclude is not entered: nothing of the projection can be inside it.
fn walk_disk(
    root: &Path,
    repository: &RepositoryContext,
    filter_mode: FilterMode,
) -> Result<Vec<OnDisk>, String> {
    let mut found = Vec::new();
    let mut pending = vec![String::new()];
    while let Some(directory) = pending.pop() {
        let absolute = if directory.is_empty() {
            root.to_path_buf()
        } else {
            root.join(&directory)
        };
        let failed = |err: std::io::Error| format!("Cannot list {}: {err}", absolute.display());
        for entry in std::fs::read_dir(&absolute).map_err(failed)? {
            let entry = entry.map_err(failed)?;
            // A name that is not valid Unicode cannot be a workspace path.
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let path = join_path(&directory, &name);
            if is_internal_path(&path) {
                continue;
            }
            let is_directory = entry.file_type().map_err(failed)?.is_dir();
            let Some(state) = on_disk_state(&entry.path())? else {
                continue;
            };
            if is_directory {
                let excluded = state == FileState::Full
                    && RelativePath::new_from_initial_path(&path)
                        .is_ok_and(|path| repository.filter.excludes(&path, true, filter_mode));
                if excluded {
                    continue;
                }
                pending.push(path.clone());
            }
            found.push(OnDisk {
                path,
                directory: is_directory,
                state,
            });
        }
    }
    Ok(found)
}

struct EnumerationEntry {
    entry: core::DirEntry,
    file_name: Vec<u16>,
}

struct EnumerationInstance {
    search: String,
    search_wide: Vec<u16>,
    base_path: String,
    file: Vec<EnumerationEntry>,
    last_index: Option<usize>,
    capture_search: bool,
    done: bool,
}

#[cfg(not(target_os = "windows"))]
fn is_supported() -> bool {
    false
}

#[cfg(target_os = "windows")]
fn is_supported() -> bool {
    true
}

/// A size-matched committed file can skip a scan's content read only if ProjFS certifies an
/// untouched, unhydrated placeholder. Full/dirty/unknown items take the ordinary comparison
/// path. Hydrated placeholders can be compared without fetching anything (and may cache data
/// from a previously served revision).
pub(crate) fn is_clean_placeholder(path: &Path) -> bool {
    let wide: Vec<_> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut state = 0;
    let query =
        |state: &mut _| unsafe { ProjectedFileSystem::PrjGetOnDiskFileState(wide.as_ptr(), state) };
    let mut result = query(&mut state);
    if result == ERROR_FILE_NOT_FOUND {
        // Enumeration does not necessarily leave a placeholder on disk. Request only file
        // attributes to instantiate its metadata, never its contents.
        let Ok(_metadata) = std::fs::OpenOptions::new()
            .access_mode(Win32::Storage::FileSystem::FILE_READ_ATTRIBUTES)
            .open(path)
        else {
            return false;
        };
        result = query(&mut state);
    }
    result == 0 && state == ProjectedFileSystem::PRJ_FILE_STATE_PLACEHOLDER
}

pub fn serve(
    path: impl AsRef<Path>,
    repository: Arc<RepositoryContext>,
    state: Arc<State>,
    layer: Option<VirtualLayer>,
    prefetch: Option<&str>,
) -> Result<(), String> {
    if !is_supported() {
        return Err("ProjectedFS not supported".to_string());
    }
    if repository.try_write_token().is_none() {
        return Err("ProjectedFS workspace requires a writable owner context".to_string());
    }
    // The files of the workspace are written by other programs while this process records
    // them: it reads a file only while none of them holds it open for writing.
    lore_storage::defragment::exclude_writers();

    let file_log = if let Ok(value) = std::env::var("LORE_VIRTUAL_FILE_LOG") {
        if value == "1" && prefetch.is_none() {
            std::fs::OpenOptions::new()
                .write(true)
                .read(true)
                .truncate(true)
                .create(true)
                .open("file_access.log")
                .map(|file| Mutex::new(file))
                .ok()
        } else {
            None
        }
    } else {
        None
    };

    let prefetch = if let Some(prefetch) = prefetch {
        if let Ok(prefetch) = std::fs::OpenOptions::new()
            .write(false)
            .read(true)
            .truncate(false)
            .create(false)
            .open(prefetch)
        {
            let lines: Vec<String> = std::io::BufReader::new(prefetch)
                .lines()
                .filter_map(|res| res.ok())
                .collect();
            Some(lines)
        } else {
            None
        }
    } else {
        None
    };

    let mountpoint = std::path::absolute(path.as_ref())
        .map_err(|err| format!("Invalid ProjectedFS mountpoint: {err}"))?;
    let repository = Arc::new(repository.for_served_working_root(mountpoint.clone(), false));
    let id_path = mountpoint
        .join(crate::repository::RepositoryFormat::detect(&mountpoint).dot_dir())
        .join(DOT_PROJFSID);
    let mut uuid = uuid::Uuid::nil();
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .truncate(false)
        .read(true)
        .write(false)
        .create(false)
        .open(id_path.as_path())
    {
        let mut data = [0; 16];
        if let Ok(numread) = file.read(&mut data) {
            if numread == data.len() {
                uuid = uuid::Uuid::from_bytes(data);
            }
        }
    }

    let pathref = mountpoint.as_path();
    let mut path: Vec<u16> = {
        #[cfg(not(target_os = "windows"))]
        {
            pathref
                .as_os_str()
                .to_string_lossy()
                .encode_utf16()
                .collect()
        }
        #[cfg(target_os = "windows")]
        {
            pathref.as_os_str().encode_wide().collect()
        }
    };
    path.push(0);

    if uuid.is_nil() {
        uuid = uuid::Uuid::now_v7();

        // Write the instance id under the dot directory before marking the root: once the root
        // is a placeholder, creating new entries beneath it requires a running provider (a
        // fresh `lore mount` mountpoint has no dot directory yet).
        if let Some(parent) = id_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let id_write = std::fs::OpenOptions::new()
            .truncate(true)
            .read(true)
            .write(true)
            .create(true)
            .open(id_path.as_path())
            .and_then(|mut file| file.write_all(uuid.as_bytes()));
        if let Err(err) = id_write {
            return Err(format!("Failed to write ProjectedFS UUID: {err}"));
        }

        // Safety: Win32 API call
        let res = unsafe {
            ProjectedFileSystem::PrjMarkDirectoryAsPlaceholder(
                path.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                (&raw const uuid).cast::<windows_sys::core::GUID>(),
            )
        };
        if res != 0 {
            // The id only describes a successfully marked root; a stale one would make the
            // next serve skip the marking and fail to start.
            // Removing a file this module just created; not repository-tracked content.
            #[allow(clippy::disallowed_methods)]
            let _ = std::fs::remove_file(id_path.as_path());
            return Err(format!(
                "Failed to mark directory as ProjectedFS placeholder: {}",
                Win32Error::from(res)
            ));
        }
    }

    let callback_table = ProjectedFileSystem::PRJ_CALLBACKS {
        StartDirectoryEnumerationCallback: Some(start_directory_enumeration),
        EndDirectoryEnumerationCallback: Some(end_directory_enumeration),
        GetDirectoryEnumerationCallback: Some(get_directory_enumeration),
        GetPlaceholderInfoCallback: Some(get_placeholder_info),
        GetFileDataCallback: Some(get_file_data),
        QueryFileNameCallback: Some(query_file_name),
        NotificationCallback: Some(notification),
        CancelCommandCallback: None,
    };

    // Changes dirty the workspace. Opens and closes are counted: a command must know which
    // files other processes hold. Neither the store beneath the dot directory nor a git
    // repository's own directory at the root is part of the workspace, and git reads and
    // writes its directory far too often to be told of each time.
    let notification_root: Vec<u16> = vec![0];
    let internal_root: Vec<u16> = crate::repository::RepositoryFormat::detect(&mountpoint)
        .dot_dir()
        .encode_utf16()
        .chain(Some(0))
        .collect();
    let git_root: Vec<u16> = DOT_GIT.encode_utf16().chain(Some(0)).collect();
    let mut notification_mappings = [
        ProjectedFileSystem::PRJ_NOTIFICATION_MAPPING {
            NotificationBitMask: ProjectedFileSystem::PRJ_NOTIFY_FILE_OPENED
                | ProjectedFileSystem::PRJ_NOTIFY_NEW_FILE_CREATED
                | ProjectedFileSystem::PRJ_NOTIFY_FILE_OVERWRITTEN
                | ProjectedFileSystem::PRJ_NOTIFY_FILE_RENAMED
                | ProjectedFileSystem::PRJ_NOTIFY_FILE_HANDLE_CLOSED_NO_MODIFICATION
                | ProjectedFileSystem::PRJ_NOTIFY_FILE_HANDLE_CLOSED_FILE_MODIFIED
                | ProjectedFileSystem::PRJ_NOTIFY_FILE_HANDLE_CLOSED_FILE_DELETED,
            NotificationRoot: notification_root.as_ptr(),
        },
        ProjectedFileSystem::PRJ_NOTIFICATION_MAPPING {
            NotificationBitMask: ProjectedFileSystem::PRJ_NOTIFY_SUPPRESS_NOTIFICATIONS,
            NotificationRoot: internal_root.as_ptr(),
        },
        ProjectedFileSystem::PRJ_NOTIFICATION_MAPPING {
            NotificationBitMask: ProjectedFileSystem::PRJ_NOTIFY_SUPPRESS_NOTIFICATIONS,
            NotificationRoot: git_root.as_ptr(),
        },
    ];

    let capped_core_count = std::cmp::min(
        32,
        std::cmp::max(
            std::thread::available_parallelism()
                .map(|count| count.get())
                .unwrap_or(8),
            8,
        ),
    );
    let instance_options = ProjectedFileSystem::PRJ_STARTVIRTUALIZING_OPTIONS {
        Flags: 0,
        PoolThreadCount: capped_core_count as u32,
        ConcurrentThreadCount: capped_core_count as u32,
        NotificationMappings: notification_mappings.as_mut_ptr(),
        NotificationMappingsCount: notification_mappings.len() as u32,
    };

    let mut layers = vec![VirtualLayer {
        module: repository.clone(),
        module_path: RelativePath::default(),
        layer_path: RelativePath::default(),
        state: state.clone(),
    }];
    if let Some(layer) = layer {
        layers.push(layer);
    }

    // Seed the hidden set from the persisted staged deletes so deletions staged outside this
    // mount stay gone. Runs on a scratch thread: `serve` may be called from inside the async
    // runtime (the clone path), where a direct `block_on` would panic.
    let hidden = Arc::new(Mutex::new(HashSet::new()));
    {
        let hidden = hidden.clone();
        let execution = execution_context();
        let seed_repository = repository.clone();
        std::thread::spawn(move || {
            runtime().block_on(LORE_CONTEXT.scope(execution, async move {
                let deleted = core::staged_delete_paths(seed_repository).await;
                hidden.lock().extend(deleted);
            }));
        })
        .join()
        .map_err(|_| "Failed to initialize ProjectedFS staged deletes".to_string())?;
    }

    let mut instance_context = InstanceContext {
        execution: execution_context(),
        instance: std::ptr::null_mut(),
        instance_info: ProjectedFileSystem::PRJ_VIRTUALIZATION_INSTANCE_INFO {
            InstanceID: windows_sys::core::GUID::from_u128(0),
            WriteAlignment: 0,
        },
        layers: Arc::new(Mutex::new(Arc::new(layers))),
        entry_map: DashMap::default(),
        file_log,
        pending: Arc::default(),
        hidden,
        shared: Arc::new(MountState {
            epoch: RwLock::new(()),
            transition: Mutex::new(Transition::Idle),
            moved: Condvar::new(),
            opens: Mutex::default(),
            disk_only: AtomicUsize::new(0),
        }),
    };

    // Safety: Win32 API call, all passed in raw pointers are valid
    let res = unsafe {
        ProjectedFileSystem::PrjStartVirtualizing(
            path.as_ptr(),
            &callback_table,
            (&raw const instance_context).cast(),
            (&raw const instance_options).cast(),
            (&raw mut instance_context.instance).cast(),
        )
    };
    if res != 0 {
        return Err(format!(
            "Failed to start ProjectedFS virtualization: {}",
            Win32Error::from(res)
        ));
    }

    // Safety: Win32 API call, pointers are valid
    let info_result = unsafe {
        ProjectedFileSystem::PrjGetVirtualizationInstanceInfo(
            instance_context.instance,
            &raw mut instance_context.instance_info,
        )
    };
    let instance = InstanceHandle(instance_context.instance);
    if info_result != 0 {
        unsafe { ProjectedFileSystem::PrjStopVirtualizing(instance.0) };
        return Err(format!(
            "Failed to query ProjectedFS instance: {}",
            Win32Error::from(info_result)
        ));
    }

    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let provider = Arc::new(Provider {
        instance,
        instance_id: instance_context.instance_info.InstanceID,
        repository: repository.clone(),
        root: mountpoint.clone(),
        record: id_path.with_file_name(CACHED_REVISION),
        recorded: Mutex::new(None),
        layers: instance_context.layers.clone(),
        hidden: instance_context.hidden.clone(),
        pending: instance_context.pending.clone(),
        shared: instance_context.shared.clone(),
    });

    // What is on disk was made for the revision on record. If that is not the revision the
    // workspace is at (a move that did not end, anchors moved while nothing served the
    // mount, a mountpoint older than the record), a placeholder may stand for content the
    // workspace has left. Nothing is served, and no command answered, before that is put
    // right.
    let repair = {
        let provider = provider.clone();
        let execution = instance_context.execution.clone();
        std::thread::spawn(move || {
            runtime().block_on(LORE_CONTEXT.scope(execution, provider.vouch()))
        })
        .join()
        .unwrap_or_else(|_| Err("the check panicked".to_string()))
    };
    if let Err(err) = repair {
        unsafe { ProjectedFileSystem::PrjStopVirtualizing(instance.0) };
        return Err(format!(
            "The mountpoint holds files of another revision than the workspace is at, and \
             they could not be replaced: {err}. Close the programs that use its files and \
             mount it again"
        ));
    }
    let owner = match served::open(served::Owner {
        repository: repository.clone(),
        mountpoint: mountpoint.clone(),
        read_only: false,
        gate: gate.clone(),
        provider: provider.clone(),
    }) {
        Ok(owner) => owner,
        Err(err) => {
            unsafe { ProjectedFileSystem::PrjStopVirtualizing(instance.0) };
            return Err(format!(
                "Failed to register ProjectedFS command owner: {err}"
            ));
        }
    };

    // is_serving() discovers this event: publish it only after both ProjFS and the command
    // owner are ready. Never leave a live mount with no way to control or unmount it.
    let name = stop_event_name(pathref);
    let stop_event =
        unsafe { Win32::System::Threading::CreateEventW(std::ptr::null(), 1, 0, name.as_ptr()) };
    if stop_event.is_null() {
        let err = Win32Error::get_last_error();
        drop(owner);
        unsafe { ProjectedFileSystem::PrjStopVirtualizing(instance.0) };
        return Err(format!("Failed to create ProjectedFS unmount event: {err}"));
    }

    lore_info!("Started ProjectedFS service for {}", pathref.display());

    if let Some(prefetch) = prefetch {
        let prefetch_count = prefetch.len();
        lore_info!("Start prefetching {prefetch_count} files");
        lore_spawn!(prefetch_files(repository.clone(), state.clone(), prefetch));
    }

    // Reconcile the served revision if the branch anchor advances while mounted.
    let poller_stop = Arc::new(AtomicBool::new(false));
    let poller = spawn_reconcile_poller(
        provider.clone(),
        gate,
        instance_context.execution.clone(),
        poller_stop.clone(),
    );

    // Block until an unmount signals the per-mountpoint stop event.
    loop {
        // Safety: Win32 wait on the event created above
        let wait = unsafe { Win32::System::Threading::WaitForSingleObject(stop_event, 1000) };
        match wait {
            Win32::Foundation::WAIT_OBJECT_0 => break,
            Win32::Foundation::WAIT_TIMEOUT => {}
            _ => std::thread::sleep(Duration::from_secs(1)),
        }
    }

    // Withdraw readiness and finish in-flight commands before invalidating the instance.
    unsafe { Win32::Foundation::CloseHandle(stop_event) };
    drop(owner);
    lore_info!("Stopping ProjectedFS service for {}", pathref.display());
    poller_stop.store(true, Ordering::Relaxed);
    let poller_result = poller.join();
    // StopVirtualizing waits for outstanding callbacks; no paths can be enqueued afterwards.
    unsafe { ProjectedFileSystem::PrjStopVirtualizing(instance.0) };
    if provider.shared.failure().is_none() && !provider.pending.lock().is_empty() {
        // Catch any final writes that raced StopVirtualizing after the live shutdown flush.
        let execution = instance_context.execution.clone();
        std::thread::spawn(move || {
            runtime().block_on(LORE_CONTEXT.scope(execution, provider.flush()))
        })
        .join()
        .map_err(|_| "ProjectedFS shutdown flush panicked".to_string())??;
    }
    poller_result.map_err(|_| "ProjectedFS reconcile poller panicked".to_string())
}

/// Name of the per-mountpoint Win32 event `unmount` uses to signal the serving process.
fn stop_event_name(mountpoint: &Path) -> Vec<u16> {
    let canonical =
        std::fs::canonicalize(mountpoint).unwrap_or_else(|_| mountpoint.to_path_buf());
    let key = canonical.to_string_lossy().to_lowercase();
    let hash = xxhash_rust::xxh3::xxh3_64(key.as_bytes());
    let mut wide: Vec<u16> = format!("Local\\LoreVfsStop-{hash:016x}").encode_utf16().collect();
    wide.push(0);
    wide
}

/// Whether some process is currently serving a ProjFS mount at `mountpoint`: the serving
/// process holds the mount's named stop event open for the mount's lifetime.
pub fn is_serving(mountpoint: impl AsRef<Path>) -> bool {
    let name = stop_event_name(mountpoint.as_ref());
    // Safety: Win32 API calls with a valid, null-terminated name; the handle is closed
    unsafe {
        let event = Win32::System::Threading::OpenEventW(
            Win32::System::Threading::EVENT_MODIFY_STATE,
            0,
            name.as_ptr(),
        );
        if event.is_null() {
            return false;
        }
        Win32::Foundation::CloseHandle(event);
        true
    }
}

/// Signal the process serving a ProjFS mount at `mountpoint` to stop virtualizing and return
/// (the Windows counterpart of `fusermount3 -u`).
pub fn unmount(mountpoint: impl AsRef<Path>) -> Result<(), String> {
    let name = stop_event_name(mountpoint.as_ref());
    // Safety: Win32 API calls with a valid, null-terminated name; the handle is closed below
    unsafe {
        let event = Win32::System::Threading::OpenEventW(
            Win32::System::Threading::EVENT_MODIFY_STATE,
            0,
            name.as_ptr(),
        );
        if event.is_null() {
            return Err(format!(
                "no Lore virtual mount found at {}",
                mountpoint.as_ref().display()
            ));
        }
        let res = Win32::System::Threading::SetEvent(event);
        Win32::Foundation::CloseHandle(event);
        if res == 0 {
            return Err(format!(
                "failed to signal mount at {}: {}",
                mountpoint.as_ref().display(),
                Win32Error::get_last_error()
            ));
        }
    }
    Ok(())
}

/// How often the background poller checks whether the branch anchor has advanced.
const RECONCILE_POLL: Duration = Duration::from_secs(3);

/// ProjFS instance handle usable from the reconcile thread. The handle is an opaque token
/// ProjFS accepts from any thread (callbacks already arrive on a thread pool); it is only
/// dereferenced by ProjFS itself.
#[derive(Clone, Copy)]
struct InstanceHandle(ProjectedFileSystem::PRJ_NAMESPACE_VIRTUALIZATION_CONTEXT);

// Safety: See [`InstanceHandle`] — the raw pointer is an opaque, thread-safe ProjFS token.
unsafe impl Send for InstanceHandle {}
unsafe impl Sync for InstanceHandle {}

/// The file in the dot directory that records the revision the placeholders on disk were
/// made for. While a move replaces them it says so instead, from before the first one is
/// replaced until the mount serves the revision it moved to.
const CACHED_REVISION: &str = "projfs-revision";

/// Open-for-write paths named in a command refusal; the rest are only counted.
const MAX_REPORTED_OPEN: usize = 3;

pub struct Provider {
    instance: InstanceHandle,
    instance_id: windows_sys::core::GUID,
    repository: Arc<RepositoryContext>,
    root: PathBuf,
    record: PathBuf,
    /// The revision on record, when this process wrote or verified it.
    recorded: Mutex<Option<Hash>>,
    layers: Arc<Mutex<Arc<Vec<VirtualLayer>>>>,
    hidden: Arc<Mutex<HashSet<String>>>,
    pending: Arc<Mutex<HashSet<String>>>,
    shared: Arc<MountState>,
}

impl Provider {
    // Classify the final filesystem state, not each handle transition. In particular a create
    // followed by a close remains an add, a reverted add disappears, and a directory rename
    // covers both subtrees. dirty_relative_paths stats only notified paths; it never reads
    // clean projected file contents. A path in `defer` stays pending: its file is still open
    // for writing, and what it holds is recorded once it is closed.
    async fn drain(&self, defer: &[String]) -> Result<(), String> {
        let mut pending = std::mem::take(&mut *self.pending.lock());
        let deferred: Vec<String> = pending
            .iter()
            .filter(|path| defer.iter().any(|open| open.eq_ignore_ascii_case(path)))
            .cloned()
            .collect();
        for path in &deferred {
            pending.remove(path);
        }
        self.pending.lock().extend(deferred);
        if pending.is_empty() {
            return Ok(());
        }
        let result = async {
            let paths = pending
                .iter()
                .map(RelativePath::new_from_initial_path)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|err| err.to_string())?;
            crate::file::dirty::dirty_relative_paths(self.repository.clone(), paths)
                .await
                .map(|_| ())
                .map_err(|err| err.to_string())
        }
        .await;
        if result.is_err() {
            self.pending.lock().extend(pending);
        }
        result
    }

    /// Record the changes still pending and make the staged state durable: the last thing
    /// a mount does once no further notification can arrive.
    async fn flush(&self) -> Result<(), String> {
        self.drain(&[]).await?;
        self.repository
            .flush(true)
            .await
            .map_err(|err| err.to_string())
    }

    /// The files other processes hold open that one of them can write.
    fn writers(&self) -> Vec<String> {
        let open: Vec<String> = self
            .shared
            .opens
            .lock()
            .values()
            .filter(|open| !open.directory)
            .map(|open| open.path.clone())
            .collect();
        let mut writers: Vec<String> = open
            .into_iter()
            .filter(|path| open_for_writing(&self.root.join(path)))
            .collect();
        writers.sort_unstable();
        writers
    }

    /// The workspace paths of the files and directories other processes hold open.
    pub(crate) fn open_paths(&self) -> Vec<String> {
        self.shared
            .opens
            .lock()
            .values()
            .map(|open| open.path.clone())
            .collect()
    }

    /// Changes made through the mount that are not in the staged state yet.
    pub(crate) fn unrecorded(&self) -> Vec<String> {
        self.pending.lock().iter().cloned().collect()
    }

    /// The workspace is about to move to another revision. From here until the command
    /// ends, a request of another process for a path `changes` names waits, and is then
    /// answered from the revision the workspace moved to. Requests that found the mount
    /// idle have been answered when this returns.
    pub(crate) fn begin_move(&self, changes: Changes) -> Result<(), String> {
        let _epoch = self.shared.epoch.write();
        let mut transition = self.shared.transition.lock();
        match &*transition {
            Transition::Idle => {}
            Transition::Moving(_) => {
                return Err("the mount is already moving to another revision".into());
            }
            Transition::Failed(reason) => return Err(reason.clone()),
        }
        *transition = Transition::Moving(changes);
        Ok(())
    }

    /// End the move under way, if there is one. A failure is kept: the mount answers no
    /// other process and runs no command until it is mounted again.
    pub(crate) fn end_move(&self, result: Result<(), String>) -> Result<(), String> {
        let mut transition = self.shared.transition.lock();
        match &result {
            Ok(()) => {
                if matches!(*transition, Transition::Moving(_)) {
                    *transition = Transition::Idle;
                }
            }
            Err(reason) => {
                if !matches!(*transition, Transition::Failed(_)) {
                    *transition = Transition::Failed(format!(
                        "The mount no longer knows that what is on disk is of the revision \
                         the workspace is at ({reason}); unmount it and mount it again"
                    ));
                }
            }
        }
        self.shared.moved.notify_all();
        result
    }

    /// Everything of the workspace that is on disk, with its state.
    pub(crate) async fn on_disk(&self, filter_mode: FilterMode) -> Result<Vec<OnDisk>, String> {
        struct DiskOnly(Arc<MountState>);
        impl Drop for DiskOnly {
            fn drop(&mut self) {
                self.0.disk_only.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let root = self.root.clone();
        let repository = self.repository.clone();
        let shared = self.shared.clone();
        lore_base::lore_spawn_blocking!(move || {
            shared.disk_only.fetch_add(1, Ordering::SeqCst);
            let _disk_only = DiskOnly(shared);
            walk_disk(&root, &repository, filter_mode)
        })
        .await
        .map_err(|err| format!("Listing the mount failed: {err}"))?
    }

    /// Keep every other process from opening the entries at `paths` until the returned
    /// handles are dropped. Fails, naming the entry, when one of them is open now.
    pub(crate) fn fence<'a>(
        &self,
        paths: impl Iterator<Item = &'a str>,
    ) -> Result<Held, (String, std::io::Error)> {
        let mut handles = Vec::new();
        for path in paths {
            match fence_entry(&self.root.join(path)) {
                Ok(handle) => handles.push(handle),
                // Gone since it was listed: nothing left to replace.
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err((path.to_owned(), err)),
            }
        }
        Ok(Held(handles))
    }

    /// Record that a move away from `revision` is replacing what is on disk.
    pub(crate) fn mark_move(&self, revision: Hash) -> Result<(), String> {
        *self.recorded.lock() = None;
        self.write_record(&format!("moving from {revision}"))
            .map_err(|err| format!("Cannot record the move in {}: {err}", self.record.display()))
    }

    fn write_record(&self, content: &str) -> std::io::Result<()> {
        let mut record = std::fs::File::create(&self.record)?;
        record.write_all(content.as_bytes())?;
        record.sync_all()
    }

    /// Record that what is on disk was made for the revision now projected.
    fn record_revision(&self) {
        let revision = self.layers.lock()[0].state.revision();
        let mut recorded = self.recorded.lock();
        if *recorded == Some(revision) {
            return;
        }
        match self.write_record(&revision.to_string()) {
            Ok(()) => *recorded = Some(revision),
            // The next mount then replaces every placeholder: slower, never wrong.
            Err(err) => lore_error!("Failed to write {}: {err}", self.record.display()),
        }
    }

    /// Make sure, before anything is served, that the placeholders on disk were made for
    /// the revision projected, or replace them.
    async fn vouch(&self) -> Result<(), String> {
        let revision = self.layers.lock()[0].state.revision();
        let on_record = std::fs::read_to_string(&self.record).unwrap_or_default();
        if on_record.trim() == revision.to_string() {
            *self.recorded.lock() = Some(revision);
            return Ok(());
        }
        let everything: Changes = Arc::new(|_| Box::pin(async { true }));
        self.begin_move(everything)?;
        let repaired = self.drop_placeholders().await;
        self.end_move(repaired)?;
        self.record_revision();
        Ok(())
    }

    /// Remove what is on disk at a workspace path, as far as `allow` goes: with no flag
    /// only an untouched placeholder, which leaves the path to be projected again. Nothing
    /// is created for a path that has nothing on disk.
    pub(crate) fn remove(&self, relative: &str, allow: i32) -> Removed {
        let mut wide: Vec<u16> = relative.replace('/', "\\").encode_utf16().collect();
        wide.push(0);
        let mut cause = ProjectedFileSystem::PRJ_UPDATE_FAILURE_CAUSE_NONE;
        // Safety: Win32 API call; the instance and path are valid
        let result = unsafe {
            ProjectedFileSystem::PrjDeleteFile(self.instance.0, wide.as_ptr(), allow, &mut cause)
        };
        match result {
            0 => Removed::Deleted,
            ERROR_FILE_NOT_FOUND | ERROR_PATH_NOT_FOUND => Removed::Absent,
            ERROR_DIR_NOT_EMPTY => Removed::NotEmpty,
            ERROR_VIRTUALIZATION_INVALID_OPERATION
                if cause != ProjectedFileSystem::PRJ_UPDATE_FAILURE_CAUSE_NONE =>
            {
                Removed::Local(cause)
            }
            _ => Removed::Failed(Win32Error::from(result).to_string()),
        }
    }

    /// Make a placeholder a file in its own right, with its content on disk. One that was
    /// renamed still fetches its content under the name it was created with, which the
    /// next revision may no longer hold.
    pub(crate) fn materialize(&self, relative: &str) -> Result<(), String> {
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.root.join(relative))
            .map(|_| ())
            .map_err(|err| format!("Cannot bring the content of {relative} to disk: {err}"))
    }

    /// Have a directory that was created here show what the projection holds at its path.
    pub(crate) fn project_into(&self, relative: &str) -> Result<(), String> {
        let wide =
            |path: &Path| -> Vec<u16> { path.as_os_str().encode_wide().chain(Some(0)).collect() };
        let version = ProjectedFileSystem::PRJ_PLACEHOLDER_VERSION_INFO::default();
        // Safety: Win32 API call; the paths are null-terminated and the pointers valid
        let result = unsafe {
            ProjectedFileSystem::PrjMarkDirectoryAsPlaceholder(
                wide(&self.root).as_ptr(),
                wide(&self.root.join(relative.replace('/', "\\"))).as_ptr(),
                &version,
                &self.instance_id,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(format!(
                "Cannot project into the directory {relative}: {}",
                Win32Error::from(result)
            ))
        }
    }

    /// Remove from disk what stands for content the workspace is no longer at, at the
    /// paths that differ between `old` and the revision now projected: an untouched
    /// placeholder, a deletion mark nothing tracks any more, a directory the revision no
    /// longer has. Local content stays. Anything that cannot be removed is an error: it
    /// would be served as the new revision's.
    async fn replace_stale(&self, old: Arc<State>, new: Arc<State>) -> Result<(), String> {
        let changes = crate::state::diff_collect(
            self.repository.clone(),
            old,
            self.repository.clone(),
            new,
            None,
            FilterMode::empty(),
        )
        .await
        .map_err(|err| err.to_string())?;
        let mut paths: Vec<String> = Vec::with_capacity(changes.len());
        for change in &changes {
            paths.push(change.path.as_str().to_owned());
            if change.action == FileAction::Move
                && let Some(from) = change.from_path.as_ref()
            {
                paths.push(from.as_str().to_owned());
            }
        }
        // Entries before the directories that hold them.
        paths.sort_unstable_by(|a, b| b.cmp(a));
        paths.dedup();

        let layers = self.layers.lock().clone();
        // After a move, an entry that cannot be removed would be served as the new revision's:
        // an error. After a commit, what is at the paths it recorded is what it recorded
        // there (a file written here, a placeholder renamed to the path) or the mark of a
        // deletion it recorded: nothing stale, and nothing to fail the mount for.
        let moving = matches!(*self.shared.transition.lock(), Transition::Moving(_));
        let failed = |path: &str, reason: &str| -> Result<(), String> {
            let message = format!(
                "{path} is still on disk as the revision the workspace left had it ({reason})"
            );
            if moving {
                return Err(message);
            }
            lore_debug!("Reconcile: {message}");
            Ok(())
        };
        let mut directories: Vec<&str> = Vec::new();
        for path in &paths {
            let mut parent = path.as_str();
            while let Some((ancestor, _)) = parent.rsplit_once('/') {
                directories.push(ancestor);
                parent = ancestor;
            }
            match self.remove(path, ALLOW_NONE) {
                Removed::Absent => {}
                Removed::Deleted => {
                    // Whoever opened it holds the old revision's file.
                    if moving && self.shared.is_open(path) {
                        failed(path, "it was opened while the workspace moved")?;
                    }
                }
                Removed::Local(cause) if cause & CAUSE_TOMBSTONE != 0 => {
                    // A deletion that is still tracked hides what the revision has there.
                    let tracked = self.hidden.lock().contains(path)
                        && core::resolve(&layers, path).await.is_some();
                    if !tracked
                        && let Removed::Failed(reason) =
                            self.remove(path, ALLOW_TOMBSTONE).describe()
                    {
                        failed(path, &reason)?;
                    }
                }
                // Local content: it is compared with the revision like any other edit.
                Removed::Local(cause) if cause & CAUSE_DIRTY_DATA != 0 => {}
                Removed::Local(_) => {
                    // A placeholder whose timestamps were changed: a file's content is
                    // still the old revision's. A directory is replaced below.
                    let is_directory = std::fs::symlink_metadata(self.root.join(path))
                        .is_ok_and(|metadata| metadata.is_dir());
                    if !is_directory
                        && let Removed::Failed(reason) =
                            self.remove(path, ALLOW_DIRTY_METADATA).describe()
                    {
                        failed(path, &reason)?;
                    }
                }
                // A directory is replaced below, once what it held is gone.
                Removed::NotEmpty => directories.push(path.as_str()),
                Removed::Failed(reason) => failed(path, &reason)?,
            }
        }

        // Directories the revision no longer has, the deepest first. One that still holds
        // local files stays, unless the revision has a file at its path.
        directories.sort_unstable_by(|a, b| b.cmp(a));
        directories.dedup();
        for directory in directories {
            let resolved = core::try_resolve(&layers, directory)
                .await
                .map_err(|err| err.to_string())?;
            if resolved
                .as_ref()
                .is_some_and(|node| node.kind() == EntryKind::Directory)
            {
                continue;
            }
            match self.remove(directory, ALLOW_DIRTY_METADATA | ALLOW_TOMBSTONE) {
                Removed::Absent | Removed::Deleted => {}
                Removed::NotEmpty | Removed::Local(_) if resolved.is_none() => {}
                Removed::NotEmpty | Removed::Local(_) => {
                    failed(directory, "a directory with local files in it")?;
                }
                Removed::Failed(reason) => failed(directory, &reason)?,
            }
        }
        Ok(())
    }

    /// Bring the projection and what is on disk up to date with the anchors.
    async fn reconcile(&self) -> Result<(), String> {
        let (current, _staged, _branch) =
            State::deserialize_current_and_staged(self.repository.clone())
                .await
                .map_err(|err| err.to_string())?;
        let new_revision = current.revision();
        let old_state = self.layers.lock()[0].state.clone();
        // An unset anchor means "no persisted revision", never "reconcile to empty".
        let advance = !new_revision.is_zero() && old_state.revision() != new_revision;

        // Deletions staged against the anchor stay hidden from the projection, and so do
        // the ones made through the mount that are not recorded yet.
        let deleted: HashSet<String> = core::staged_delete_paths(self.repository.clone())
            .await
            .into_iter()
            .collect();
        let replace_hidden = || {
            let pending = self.pending.lock();
            let mut hidden = self.hidden.lock();
            hidden.retain(|path| pending.contains(path));
            hidden.extend(deleted.iter().cloned());
        };
        if !advance {
            replace_hidden();
            return Ok(());
        }

        // The projection is replaced only once every callback answering from the old one
        // has replied: what such an answer left on disk is found below.
        {
            let _epoch = self.shared.epoch.write();
            let mut guard = self.layers.lock();
            let mut updated = (**guard).clone();
            if let Some(base) = updated.first_mut() {
                base.state = current.clone();
            }
            *guard = Arc::new(updated);
        }
        replace_hidden();
        self.replace_stale(old_state, current).await?;
        lore_info!("VFS mount reconciled to revision {new_revision}");
        Ok(())
    }

    /// Drop every placeholder that caches a file of the projection, so that each is created
    /// again from the revision the workspace is at. Local content stays as it is, and so
    /// does a placeholder that was renamed: it is a local file, at a path the revision does
    /// not have or one a tracked change covers.
    async fn drop_placeholders(&self) -> Result<(), String> {
        let mut disk = self.on_disk(FilterMode::Full).await?;
        // Entries before the directories that hold them.
        disk.sort_unstable_by(|a, b| b.path.cmp(&a.path));
        let layers = self.layers.lock().clone();
        let mut tracked: HashSet<String> = HashSet::new();
        if let Ok((_current, Some(staged), _branch)) =
            State::deserialize_current_and_staged(self.repository.clone()).await
        {
            let paths = staged
                .collect_dirty_paths(
                    self.repository.clone(),
                    crate::node::ROOT_NODE,
                    crate::util::path::RelativePathBuf::default(),
                )
                .await
                .map_err(|err| err.to_string())?;
            tracked.extend(paths.iter().map(|path| path.as_lowercase_str().to_owned()));
        }
        let is_tracked = |path: &str| {
            let lower = path.to_lowercase();
            let mut path = lower.as_str();
            loop {
                if tracked.contains(path) {
                    return true;
                }
                match path.rsplit_once('/') {
                    Some((parent, _)) => path = parent,
                    None => return false,
                }
            }
        };
        for entry in &disk {
            if entry.state == FileState::Full {
                continue;
            }
            let removed = if entry.directory {
                let resolved = core::try_resolve(&layers, &entry.path)
                    .await
                    .map_err(|err| err.to_string())?;
                if resolved.is_some_and(|node| node.kind() == EntryKind::Directory) {
                    continue;
                }
                self.remove(&entry.path, ALLOW_DIRTY_METADATA | ALLOW_TOMBSTONE)
            } else {
                let resolved = core::try_resolve(&layers, &entry.path)
                    .await
                    .map_err(|err| err.to_string())?;
                if !resolved.is_some_and(|node| node.kind() == EntryKind::File)
                    || is_tracked(&entry.path)
                {
                    continue;
                }
                self.remove(&entry.path, ALLOW_DIRTY_METADATA | ALLOW_READ_ONLY)
            };
            match removed {
                Removed::Absent | Removed::Deleted => {}
                // A directory the revision does not have, holding local files.
                Removed::NotEmpty if entry.directory => {}
                other => {
                    return Err(format!(
                        "{} could not be replaced ({})",
                        entry.path,
                        other.describe().reason()
                    ));
                }
            }
        }
        Ok(())
    }

    /// Bring the mount up to date after a command, or once the anchors moved without one.
    async fn settle(&self) -> Result<(), String> {
        let reconciled = self
            .reconcile()
            .await
            .map_err(|err| format!("Cannot reconcile ProjectedFS projection: {err}"));
        self.end_move(reconciled)?;
        self.record_revision();
        Ok(())
    }
}

impl Removed {
    /// A refusal for local content, told as a failure.
    fn describe(self) -> Removed {
        match self {
            Removed::Local(cause) => Removed::Failed(format!(
                "it holds local changes ProjFS will not discard (cause {cause:#x})"
            )),
            Removed::NotEmpty => Removed::Failed("the directory is not empty".into()),
            other => other,
        }
    }

    fn reason(self) -> String {
        match self {
            Removed::Failed(reason) => reason,
            other => format!("{other:?}"),
        }
    }
}

impl served::Provider for Provider {
    fn before(&self, fence: served::Fence) -> BoxFuture<'_, Result<(), served::Refusal>> {
        Box::pin(async move {
            if let Some(reason) = self.shared.failure() {
                return Err(served::Refusal::Unknown(reason));
            }
            // A file still open for writing can change after it is hashed. A command that
            // reports or records the working tree is refused; one that moves the workspace
            // learns which open files stand in its way once it knows where it is going.
            let writers = self.writers();
            if fence == served::Fence::Recorded && !writers.is_empty() {
                let more = writers.len().saturating_sub(MAX_REPORTED_OPEN);
                let mut listed = writers[..writers.len() - more].join(", ");
                if more > 0 {
                    listed.push_str(&format!(" and {more} more"));
                }
                return Err(served::Refusal::Writers(format!(
                    "The mounted workspace has files open for writing ({listed}); close them \
                     and retry"
                )));
            }
            self.drain(&writers).await.map_err(served::Refusal::Unknown)
        })
    }

    fn transitions(&self) -> bool {
        true
    }

    fn after(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(self.settle())
    }

    fn abandon(&self) {
        let _ = self.end_move(Err(
            "a repository command ended before the mount was brought up to date".into(),
        ));
    }

    fn projection(&self) -> Option<&Provider> {
        Some(self)
    }
}

/// Start a background thread that reconciles the mount to the branch anchor whenever it
/// advances (e.g. after a sync), so a live mount picks up new revisions without a remount.
fn spawn_reconcile_poller(
    provider: Arc<Provider>,
    gate: Arc<tokio::sync::Mutex<()>>,
    execution: Arc<ExecutionContext>,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            // Sleep in small steps so unmount stops the poller promptly.
            let mut waited = Duration::ZERO;
            while waited < RECONCILE_POLL {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(250));
                waited += Duration::from_millis(250);
            }
            runtime().block_on(LORE_CONTEXT.scope(execution.clone(), async {
                let _guard = gate.lock().await;
                if provider.shared.failure().is_some() {
                    return;
                }
                let writers = provider.writers();
                if let Err(err) = provider.drain(&writers).await {
                    lore_error!("Failed to record ProjectedFS edits: {err}");
                } else if let Err(err) = provider.settle().await {
                    lore_error!("Failed to reconcile ProjectedFS: {err}");
                }
            }));
        }
    })
}

unsafe fn wcslen(str: *const u16) -> usize {
    if str.is_null() {
        return 0;
    }

    // Safety: The given pointer is guaranteed to be zero terminated
    unsafe {
        let mut len = 0;
        while *str.wrapping_add(len) != 0 {
            len += 1;
        }

        len
    }
}

/// Convert milliseconds since Unix Epoch to MS filetime, which is
/// the count of 100‑nanosecond intervals since 1601‑01‑01T00:00:00Z
fn ms_filetime(ms: u64) -> u64 {
    const MS_OFFSET_TIME: u64 = 116444736000000000;
    (ms * 10_000) + MS_OFFSET_TIME
}

fn instance_context(cbdata: &*const ProjectedFileSystem::PRJ_CALLBACK_DATA) -> &InstanceContext {
    // Safety: This is guaranteed to be the existing object we passed it an instance creation
    unsafe { &*(**cbdata).InstanceContext.cast::<InstanceContext>() }
}

fn context_from_guid(guid: *const windows_sys::core::GUID) -> Context {
    // Safety: Only valid pointers from ProjFS are passed to this function.
    // GUID and Context are the same binary size and just raw data.
    unsafe { std::mem::transmute_copy::<windows_sys::core::GUID, Context>(&*guid) }
}

/// Join a repository-relative parent path with a child name.
fn join_path(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
}

/// Whether a repository-relative path is repository-internal (inside the `.urc`/`.lore` dot
/// directory). Unlike FUSE, where the repository directory lives outside the mount, the ProjFS
/// virtualization root can be the repository directory itself (`clone --virtually`), so Lore's
/// own writes to the dot directory raise notifications and must not be tracked as workspace
/// changes.
fn is_internal_path(path: &str) -> bool {
    let first = path.split('/').next().unwrap_or(path);
    first.eq_ignore_ascii_case(crate::repository::DOT_URC)
        || first.eq_ignore_ascii_case(crate::repository::DOT_LORE)
}

/// The directory of a git repository whose working tree shares the mountpoint.
const DOT_GIT: &str = ".git";

/// Whether a path is inside git's own directory at the root of the mountpoint: never part
/// of the workspace, whatever the workspace's filters say.
fn is_git_path(path: &str) -> bool {
    path.split('/')
        .next()
        .is_some_and(|first| first.eq_ignore_ascii_case(DOT_GIT))
}

/// Count and enqueue only: the initiating syscall can hold a filesystem lock that an owner
/// command needs. In particular do not wait on the command gate or reload the staged anchor
/// here. `ProjFS` reports nothing the provider's own process does.
unsafe extern "system" fn notification(
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
    is_directory: bool,
    notification: ProjectedFileSystem::PRJ_NOTIFICATION,
    destination_file_name: windows_sys::core::PCWSTR,
    _operation_parameters: *mut ProjectedFileSystem::PRJ_NOTIFICATION_PARAMETERS,
) -> i32 {
    if unsafe { (*cbdata).TriggeringProcessId } == std::process::id() {
        return 0;
    }
    let instance_context = instance_context(&cbdata);
    // The rename destination may be absent for a move outside the virtualization root.
    let read_path = |ptr: windows_sys::core::PCWSTR| {
        if ptr.is_null() {
            String::new()
        } else {
            String::from_utf16_lossy(unsafe { slice::from_raw_parts(ptr, wcslen(ptr)) })
                .replace('\\', "/")
        }
    };
    let path = read_path(unsafe { (*cbdata).FilePathName });
    let tracked = |path: &str| !path.is_empty() && !is_internal_path(path) && !is_git_path(path);

    // Every handle another process holds, from before it is given the handle until it has
    // closed it. The root itself is never replaced.
    let shared = &instance_context.shared;
    match notification {
        ProjectedFileSystem::PRJ_NOTIFICATION_FILE_OPENED
        | ProjectedFileSystem::PRJ_NOTIFICATION_NEW_FILE_CREATED
        | ProjectedFileSystem::PRJ_NOTIFICATION_FILE_OVERWRITTEN => {
            if tracked(&path) {
                shared.opened(&path, is_directory);
            }
        }
        ProjectedFileSystem::PRJ_NOTIFICATION_FILE_HANDLE_CLOSED_NO_MODIFICATION
        | ProjectedFileSystem::PRJ_NOTIFICATION_FILE_HANDLE_CLOSED_FILE_MODIFIED
        | ProjectedFileSystem::PRJ_NOTIFICATION_FILE_HANDLE_CLOSED_FILE_DELETED => {
            if tracked(&path) {
                shared.closed(&path);
            }
        }
        ProjectedFileSystem::PRJ_NOTIFICATION_FILE_RENAMED => {
            if tracked(&path) {
                let destination = read_path(destination_file_name);
                shared.renamed(
                    &path,
                    if tracked(&destination) {
                        &destination
                    } else {
                        ""
                    },
                );
            }
        }
        _ => {}
    }

    let mut pending = instance_context.pending.lock();
    let mut queue = |path: String, deleted: bool| {
        if !tracked(&path) {
            return;
        }
        if deleted {
            instance_context.hidden.lock().insert(path.clone());
        } else {
            instance_context.hidden.lock().remove(&path);
        }
        pending.insert(path);
    };
    match notification {
        ProjectedFileSystem::PRJ_NOTIFICATION_NEW_FILE_CREATED
        | ProjectedFileSystem::PRJ_NOTIFICATION_FILE_OVERWRITTEN
        | ProjectedFileSystem::PRJ_NOTIFICATION_FILE_HANDLE_CLOSED_FILE_MODIFIED => {
            queue(path, false);
        }
        ProjectedFileSystem::PRJ_NOTIFICATION_FILE_HANDLE_CLOSED_FILE_DELETED => queue(path, true),
        ProjectedFileSystem::PRJ_NOTIFICATION_FILE_RENAMED => {
            queue(path, true);
            queue(read_path(destination_file_name), false);
        }
        _ => {}
    }

    0
}

/// Hold a request until it can be answered from the revision the workspace is at, and keep
/// the projection from being replaced while it is answered.
///
/// The owner's own requests are always answered: a command reads the workspace it is
/// moving. What they leave on disk of the revision being left is removed once the
/// projection has been replaced.
fn admit<'a>(
    context: &'a InstanceContext,
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
    path: &str,
) -> Result<RwLockReadGuard<'a, ()>, i32> {
    // Safety: Guaranteed by ProjectedFS API to be valid
    if unsafe { (*cbdata).TriggeringProcessId } == std::process::id() {
        return Ok(context.shared.epoch.read_recursive());
    }
    loop {
        let epoch = context.shared.epoch.read();
        let changes = match &*context.shared.transition.lock() {
            Transition::Idle => return Ok(epoch),
            Transition::Failed(_) => return Err(ERROR_VIRTUALIZATION_UNAVAILABLE),
            Transition::Moving(changes) => changes.clone(),
        };
        let changed = runtime().block_on(
            LORE_CONTEXT.scope(context.execution.clone(), changes(path.replace('\\', "/"))),
        );
        if !changed {
            return Ok(epoch);
        }
        drop(epoch);
        let mut transition = context.shared.transition.lock();
        while matches!(*transition, Transition::Moving(_)) {
            context.shared.moved.wait(&mut transition);
        }
    }
}

unsafe extern "system" fn start_directory_enumeration(
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
    enumeration_id: *const windows_sys::core::GUID,
) -> i32 {
    // Safety: Guaranteed by ProjectedFS API to be valid
    let path: &[u16] =
        unsafe { slice::from_raw_parts((*cbdata).FilePathName, wcslen((*cbdata).FilePathName)) };
    let path = String::from_utf16_lossy(path);

    let instance_context = instance_context(&cbdata);

    lore_debug!("Start enumeration: {path}");

    let enum_instance = EnumerationInstance {
        search: String::default(),
        search_wide: Vec::default(),
        base_path: String::default(),
        file: Vec::with_capacity(256),
        last_index: None,
        capture_search: true,
        done: false,
    };

    let context = context_from_guid(enumeration_id);
    instance_context.entry_map.insert(context, enum_instance);

    0
}

unsafe extern "system" fn end_directory_enumeration(
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
    enumeration_id: *const windows_sys::core::GUID,
) -> i32 {
    let instance_context = instance_context(&cbdata);
    let context = context_from_guid(enumeration_id);
    instance_context.entry_map.remove(&context);
    0
}

unsafe extern "system" fn get_directory_enumeration(
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
    enumeration_id: *const windows_sys::core::GUID,
    search_expression: *const u16,
    dir_entry_buffer_handle: *mut std::ffi::c_void,
) -> i32 {
    let instance_context = instance_context(&cbdata);
    let context = context_from_guid(enumeration_id);
    let Some(mut enum_instance) = instance_context.entry_map.get_mut(&context) else {
        return 0;
    };
    // A listing names what a directory holds and leaves nothing on disk: it is answered
    // during a move too, from the projection as it is.
    let _epoch = instance_context.shared.epoch.read_recursive();

    match runtime().block_on(
        LORE_CONTEXT.scope(instance_context.execution.clone(), unsafe {
            get_directory_enumeration_async(
                instance_context,
                enum_instance.value_mut(),
                &*cbdata,
                search_expression,
                dir_entry_buffer_handle,
            )
        }),
    ) {
        Ok(()) => 0,
        Err(code) => code,
    }
}

async unsafe fn get_directory_enumeration_async(
    instance_context: &InstanceContext,
    enum_instance: &mut EnumerationInstance,
    cbdata: &ProjectedFileSystem::PRJ_CALLBACK_DATA,
    search_expression: *const u16,
    dir_entry_buffer_handle: *mut std::ffi::c_void,
) -> Result<(), i32> {
    if cbdata.Flags & ProjectedFileSystem::PRJ_CB_DATA_FLAG_ENUM_RESTART_SCAN != 0 {
        enum_instance.done = false;
        enum_instance.capture_search = true;
        enum_instance.last_index = None;
        lore_debug!(
            "Get enumeration: RESTART {} ({:x})",
            String::from_utf16_lossy(unsafe {
                slice::from_raw_parts(cbdata.FilePathName, wcslen(cbdata.FilePathName))
            }),
            cbdata.Flags
        );
    } else {
        lore_debug!(
            "Get enumeration: CONTINUE {} ({:x})",
            String::from_utf16_lossy(unsafe {
                slice::from_raw_parts(cbdata.FilePathName, wcslen(cbdata.FilePathName))
            }),
            cbdata.Flags
        );
    }

    if enum_instance.capture_search {
        enum_instance.capture_search = false;
        if search_expression.is_null() || unsafe { search_expression.read() } == 0 {
            lore_debug!("Get enumeration: search <none>");
            enum_instance.search.clear();
        } else {
            enum_instance.search_wide =
                unsafe { slice::from_raw_parts(search_expression, wcslen(search_expression)) }
                    .to_vec();
            enum_instance.search = String::from_utf16_lossy(&enum_instance.search_wide);
            enum_instance.search_wide.push(0);
            lore_debug!("Get enumeration: search {}", enum_instance.search);
        }

        enum_instance.file.clear();

        let file_path = String::from_utf16_lossy(unsafe {
            slice::from_raw_parts(cbdata.FilePathName, wcslen(cbdata.FilePathName))
        });

        let layers = instance_context.current_layers();
        // ProjFS supplies mount-relative paths; never resolve them against the host process cwd.
        let mut relative_path =
            RelativePath::new_from_initial_path(&file_path).map_err(|_| ERROR_FILE_NOT_FOUND)?;

        enum_instance.base_path = String::default();

        if enum_instance.search == "*" || enum_instance.search == "/" {
            // Grab all files
            enum_instance.search_wide.clear();
            enum_instance.search.clear();
        }

        if let Some(sep) = enum_instance.search.rfind('/') {
            if sep > 0 {
                let (directory_path, search) = enum_instance.search.split_at(sep);

                relative_path = RelativePath::new_from_initial_path(directory_path)
                    .map_err(|_| ERROR_FILE_NOT_FOUND)?;

                let search = search.to_string();
                let directory_path = directory_path.to_string();

                lore_debug!("Search: {search}");

                enum_instance.search_wide = search.encode_utf16().collect();
                enum_instance.search_wide.push(0);

                enum_instance.search = search;
                enum_instance.base_path = directory_path;
            }
        }

        // While the owner lists what is on disk, its own enumerations project nothing.
        // Safety: Guaranteed by ProjectedFS API to be valid
        let disk_only = instance_context.shared.disk_only.load(Ordering::SeqCst) != 0
            && cbdata.TriggeringProcessId == std::process::id();
        let projected = if disk_only {
            Vec::new()
        } else {
            core::enumerate(&layers, relative_path.as_str()).await
        };
        // TODO(vri): UCS-19230 - Links: Handle link nodes in ProjFS directory enumeration and find
        enum_instance.file = projected
            .into_iter()
            .filter(|entry| {
                // Entries with a staged delete stay hidden from the projection.
                !instance_context.is_hidden(&join_path(relative_path.as_str(), &entry.name))
            })
            .map(|entry| {
                let mut file_name: Vec<u16> = entry.name.encode_utf16().collect();
                file_name.push(0);
                EnumerationEntry { entry, file_name }
            })
            .collect();

        enum_instance.file.sort_unstable_by(|lhs, rhs| unsafe {
            let order = ProjectedFileSystem::PrjFileNameCompare(
                lhs.file_name.as_ptr(),
                rhs.file_name.as_ptr(),
            );
            if order < 0 {
                std::cmp::Ordering::Less
            } else if order > 0 {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        });
    }

    let mut index = enum_instance.last_index.unwrap_or(0);
    if index >= enum_instance.file.len() {
        lore_debug!("Get enumeration: done");
        enum_instance.done = true;
        return Ok(());
    }

    let mut added = 0;
    while index < enum_instance.file.len() {
        let file = &enum_instance.file[index];

        if enum_instance.search.is_empty()
            || unsafe {
                ProjectedFileSystem::PrjFileNameMatch(
                    file.file_name.as_ptr(),
                    enum_instance.search_wide.as_ptr(),
                )
            }
        {
            let timestamp = ms_filetime(file.entry.timestamp_ms) as i64;
            let file_info = if file.entry.kind == EntryKind::Directory {
                ProjectedFileSystem::PRJ_FILE_BASIC_INFO {
                    IsDirectory: true,
                    FileSize: 0,
                    CreationTime: timestamp,
                    ChangeTime: timestamp,
                    LastAccessTime: timestamp,
                    LastWriteTime: timestamp,
                    FileAttributes: Win32::Storage::FileSystem::FILE_ATTRIBUTE_DIRECTORY,
                }
            } else {
                ProjectedFileSystem::PRJ_FILE_BASIC_INFO {
                    IsDirectory: false,
                    FileSize: file.entry.size as i64,
                    CreationTime: timestamp,
                    ChangeTime: timestamp,
                    LastAccessTime: timestamp,
                    LastWriteTime: timestamp,
                    FileAttributes: Win32::Storage::FileSystem::FILE_ATTRIBUTE_NORMAL,
                }
            };

            let mut file_path: Vec<u16> = enum_instance.base_path.encode_utf16().collect();
            if file_path.last().is_some_and(|&c| c != ('/' as u16)) {
                file_path.push('/' as u16);
            }
            file_path.extend(&file.file_name);

            let file_path_string = String::from_utf16_lossy(&file_path);

            lore_debug!(
                "Get enumeration: index {} / {} - {} ({} {})",
                index + 1,
                enum_instance.file.len(),
                file_path_string,
                if file_info.IsDirectory { "dir" } else { "file" },
                file_info.FileSize,
            );

            file_path.push(0);

            let res = unsafe {
                ProjectedFileSystem::PrjFillDirEntryBuffer(
                    file_path.as_ptr(),
                    &file_info,
                    dir_entry_buffer_handle,
                )
            };
            if res == ERROR_INSUFFICIENT_BUFFER as i32 {
                enum_instance.last_index = Some(index);

                // According to docs, if it returns HRESULT_FROM_WIN32(ERROR_INSUFFICIENT_BUFFER) for the first entry added
                // during any invocation of a PRJ_GET_DIRECTORY_ENUMERATION_CB callback, the provider must return
                // HRESULT_FROM_WIN32(ERROR_INSUFFICIENT_BUFFER) from the callback.
                if added == 0 {
                    lore_debug!(
                        "Get enumeration: insufficient buffer on first element, return error"
                    );
                    return Err(res);
                }

                // According to docs, if this routine returns HRESULT_FROM_WIN32(ERROR_INSUFFICIENT_BUFFER) when adding
                // an entry to the enumeration, the provider returns S_OK from the callback and waits for the next
                // PRJ_GET_DIRECTORY_ENUMERATION_CB callback.
                lore_debug!("Get enumeration: insufficient buffer");
                return Ok(());
            }
        }

        index += 1;
        added += 1;
    }

    enum_instance.last_index = Some(index);

    lore_debug!("Get enumeration: exit");

    Ok(())
}

const ERROR_FILE_NOT_FOUND: i32 = 0x80070002u32 as i32;
const ERROR_PATH_NOT_FOUND: i32 = 0x80070003u32 as i32;
const ERROR_OUTOFMEMORY: i32 = 0x8007000eu32 as i32;
const ERROR_READ_FAULT: i32 = 0x8007001eu32 as i32;
const ERROR_INSUFFICIENT_BUFFER: i32 = 0x8007007au32 as i32;
const ERROR_DIR_NOT_EMPTY: i32 = 0x80070091u32 as i32;
const ERROR_VIRTUALIZATION_UNAVAILABLE: i32 = 0x80070171u32 as i32;
const ERROR_VIRTUALIZATION_INVALID_OPERATION: i32 = 0x80070181u32 as i32;

unsafe extern "system" fn get_placeholder_info(
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
) -> i32 {
    let instance_context = instance_context(&cbdata);

    // Safety: Guaranteed by ProjectedFS API to be valid
    let path: &[u16] =
        unsafe { slice::from_raw_parts((*cbdata).FilePathName, wcslen((*cbdata).FilePathName)) };
    let path = String::from_utf16_lossy(path);
    let _epoch = match admit(instance_context, cbdata, &path) {
        Ok(epoch) => epoch,
        Err(code) => return code,
    };

    match runtime().block_on(
        LORE_CONTEXT.scope(instance_context.execution.clone(), unsafe {
            get_placeholder_info_async(instance_context, cbdata, path)
        }),
    ) {
        Ok(()) => 0,
        Err(code) => code,
    }
}

/// Build the ProjFS placeholder metadata for a resolved node: type, size, revision timestamps,
/// and the provider/content identity ProjFS uses to detect stale placeholders.
async fn placeholder_info_for(resolved: &ResolvedNode) -> ProjectedFileSystem::PRJ_PLACEHOLDER_INFO {
    let timestamp = ms_filetime(resolved.revision_timestamp_ms().await) as i64;

    // Safety: This type is safe to zero initialize but not marked with default in windows_sys
    let mut placeholder_info = ProjectedFileSystem::PRJ_PLACEHOLDER_INFO::default();

    if resolved.kind() == EntryKind::Directory {
        placeholder_info.FileBasicInfo.IsDirectory = true;
        placeholder_info.FileBasicInfo.FileAttributes =
            Win32::Storage::FileSystem::FILE_ATTRIBUTE_DIRECTORY;
    } else {
        placeholder_info.FileBasicInfo.FileSize = resolved.size() as i64;
        placeholder_info.FileBasicInfo.FileAttributes =
            Win32::Storage::FileSystem::FILE_ATTRIBUTE_NORMAL;
    }

    placeholder_info.FileBasicInfo.CreationTime = timestamp;
    placeholder_info.FileBasicInfo.ChangeTime = timestamp;
    placeholder_info.FileBasicInfo.LastAccessTime = timestamp;
    placeholder_info.FileBasicInfo.LastWriteTime = timestamp;

    placeholder_info.VersionInfo.ProviderID[..std::mem::size_of::<Context>()]
        .copy_from_slice(resolved.repository.id.data());
    placeholder_info.VersionInfo.ContentID[..std::mem::size_of::<Hash>()]
        .copy_from_slice(resolved.node.address.hash.data());

    placeholder_info
}

async unsafe fn get_placeholder_info_async(
    instance_context: &InstanceContext,
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
    path: String,
) -> Result<(), i32> {
    let layers = instance_context.current_layers();
    let relative_path =
        RelativePath::new_from_initial_path(&path).map_err(|_| ERROR_FILE_NOT_FOUND)?;

    if instance_context.is_hidden(relative_path.as_str()) {
        return Err(ERROR_FILE_NOT_FOUND);
    }

    let Some(resolved) = core::resolve(&layers, relative_path.as_str()).await else {
        return Err(ERROR_FILE_NOT_FOUND);
    };

    let placeholder_info = placeholder_info_for(&resolved).await;

    lore_debug!(
        "Get placeholder info: path {path} ({} {})",
        if placeholder_info.FileBasicInfo.IsDirectory {
            "dir"
        } else {
            "file"
        },
        placeholder_info.FileBasicInfo.FileSize
    );

    unsafe {
        ProjectedFileSystem::PrjWritePlaceholderInfo(
            instance_context.instance,
            (*cbdata).FilePathName,
            &placeholder_info,
            std::mem::size_of::<ProjectedFileSystem::PRJ_PLACEHOLDER_INFO>() as u32,
        );
    }

    Ok(())
}

unsafe extern "system" fn query_file_name(
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
) -> i32 {
    let instance_context = instance_context(&cbdata);

    // Safety: Guaranteed by ProjectedFS API to be valid
    let path: &[u16] =
        unsafe { slice::from_raw_parts((*cbdata).FilePathName, wcslen((*cbdata).FilePathName)) };
    let path = String::from_utf16_lossy(path);
    let _epoch = match admit(instance_context, cbdata, &path) {
        Ok(epoch) => epoch,
        Err(code) => return code,
    };
    let layers = instance_context.current_layers();
    let Ok(relative_path) = RelativePath::new_from_initial_path(&path) else {
        return ERROR_FILE_NOT_FOUND;
    };

    if instance_context.is_hidden(relative_path.as_str()) {
        return ERROR_FILE_NOT_FOUND;
    }

    let resolved = runtime().block_on(LORE_CONTEXT.scope(
        instance_context.execution.clone(),
        core::resolve(&layers, relative_path.as_str()),
    ));

    if resolved.is_some() {
        return 0;
    }

    ERROR_FILE_NOT_FOUND
}

unsafe extern "system" fn get_file_data(
    cbdata: *const ProjectedFileSystem::PRJ_CALLBACK_DATA,
    byte_offset: u64,
    length: u32,
) -> i32 {
    let instance_context = instance_context(&cbdata);

    // Safety: Guaranteed by ProjectedFS API to be valid
    let path: &[u16] =
        unsafe { slice::from_raw_parts((*cbdata).FilePathName, wcslen((*cbdata).FilePathName)) };
    let path = String::from_utf16_lossy(path);
    let _epoch = match admit(instance_context, cbdata, &path) {
        Ok(epoch) => epoch,
        Err(code) => return code,
    };
    let Ok(relative_path) = RelativePath::new_from_initial_path(&path) else {
        return ERROR_FILE_NOT_FOUND;
    };

    match runtime().block_on(LORE_CONTEXT.scope(
        instance_context.execution.clone(),
        get_file_data_async(
            instance_context,
            relative_path,
            // Safety: ProjFS passes the version info of the placeholder being hydrated, or
            // null; it is valid for the duration of the callback.
            unsafe { (*cbdata).VersionInfo.as_ref() }.map(|version| version.ContentID),
            unsafe { (*cbdata).DataStreamId },
            byte_offset as usize,
            length as usize,
        ),
    )) {
        Ok(_) => 0,
        Err(err) => err,
    }
}

async fn get_file_data_async(
    instance_context: &InstanceContext,
    path: RelativePath,
    content_id: Option<[u8; 128]>,
    data_stream_id: windows_sys::core::GUID,
    byte_offset: usize,
    length: usize,
) -> Result<(), i32> {
    lore_debug!("Get file data: {path}");

    // ProjFS asks for the data of a placeholder that exists on disk, and names it by the
    // path it was created under: after a rename that is the old name, which is hidden from
    // the projection as a deletion. Hidden paths get no new placeholder; the ones that
    // exist are still owed their content.
    let layers = instance_context.current_layers();
    let Some(resolved) = core::resolve(&layers, path.as_str()).await else {
        return Err(ERROR_FILE_NOT_FOUND);
    };
    // The placeholder records the content it stands for. If the path now resolves to
    // something else (the revision moved and this placeholder was not refreshed), its size
    // is that of the old content: fail the read rather than fill it with other bytes.
    if let Some(content_id) = content_id
        && content_id[..std::mem::size_of::<Hash>()] != *resolved.node.address.hash.data()
    {
        lore_error!(
            "The placeholder created for {path} stands for other content than the current \
             revision has there; refusing to hydrate it"
        );
        return Err(ERROR_FILE_NOT_FOUND);
    }

    if let Some(log) = instance_context.file_log.as_ref() {
        let mut log = log.lock();
        let _ = writeln!(log, "{}", path.as_str());
    }

    const SINGLE_READ_THRESHOLD: usize = 128 * 1024 * 1024;
    let capacity = std::cmp::min(length, SINGLE_READ_THRESHOLD);
    let mut write_offset = 0;
    let mut offset = byte_offset;
    let mut remain = length;

    // Safety: Call Win32 API - buffer is freed before returning
    let write_buffer = unsafe {
        ProjectedFileSystem::PrjAllocateAlignedBuffer(instance_context.instance, capacity)
    };
    if write_buffer.is_null() {
        lore_error!(
            "Failed to allocate aligned buffer: {}",
            Win32Error::get_last_error()
        );
        return Err(ERROR_OUTOFMEMORY);
    }

    while remain > 0 {
        let to_read = std::cmp::min(remain, capacity);

        // Safety: Ok as buffer is verified non-null and to_read is clamped to its capacity
        let buffer = unsafe { slice::from_raw_parts_mut(write_buffer.cast::<u8>(), to_read) };
        let read = match core::read_range(&resolved, offset as u64, buffer).await {
            Ok(read) => read,
            Err(err) => {
                lore_error!("Failed to read from immutable data: {err}");
                break;
            }
        };
        if read == 0 {
            // The requested window extends past the end of the file.
            break;
        }

        // Safety: Win32 API call above guarantees buffer validity and boundaries
        let res = unsafe {
            ProjectedFileSystem::PrjWriteFileData(
                instance_context.instance,
                &data_stream_id,
                write_buffer,
                write_offset as u64,
                read as u32,
            )
        };
        if res != 0 {
            lore_error!(
                "Failed to write file data to ProjFS: {}",
                Win32Error::from(res)
            );
            break;
        }

        remain -= read;
        offset += read;
        write_offset += read;
    }

    unsafe { ProjectedFileSystem::PrjFreeAlignedBuffer(write_buffer) };

    if remain > 0 {
        return Err(ERROR_READ_FAULT);
    }

    Ok(())
}

fn format_bytes_to_string(bytes: usize) -> String {
    let mut unit = "bytes";

    let converted = if bytes > 1024 * 1024 * 1024 {
        unit = "GiB";
        (bytes / (1024 * 1024)) as f64 / 1024.0
    } else if bytes > 1024 * 1024 {
        unit = "MiB";
        (bytes / 1024) as f64 / 1024.0
    } else if bytes > 1024 {
        unit = "KiB";
        bytes as f64 / 1024.0
    } else {
        bytes as f64
    };

    format!("{converted:.2} {unit}")
}

async fn prefetch_files(
    repository: Arc<RepositoryContext>,
    state: Arc<State>,
    prefetch: Vec<String>,
) {
    const MAX_CONCURRENT_PREFETCH: usize = 10000;
    let mut tasks = tokio::task::JoinSet::new();

    let mut last_file_count = 0;
    let mut last_print = Instant::now();
    let file_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let file_size = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    for path in prefetch {
        lore_spawn!(tasks, {
            let file_count = file_count.clone();
            let file_size = file_size.clone();
            let repository = repository.clone();
            let state = state.clone();
            async move {
                let Ok(root) = repository.require_path() else {
                    return;
                };
                let file_path = root.join(&path);
                if let Some(size) = core::prefetch_path(repository, state, path.as_str()).await {
                    file_size.fetch_add(size as usize, std::sync::atomic::Ordering::Relaxed);
                }

                if let Ok(mut file) = tokio::fs::OpenOptions::new()
                    .read(true)
                    .write(false)
                    .truncate(false)
                    .create(false)
                    .open(file_path)
                    .await
                {
                    let mut buffer = [0u8; 32];
                    let _ = file.read(&mut buffer).await;
                    file_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    /*
                    if let Ok(metadata) = file.metadata().await {
                        file_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        file_size.fetch_add(
                            metadata.len() as usize,
                            std::sync::atomic::Ordering::Relaxed,
                        );
                    }
                    */
                }
            }
        });

        if last_print.elapsed().as_secs_f32() > 1.0 {
            let current_file_count = file_count.load(std::sync::atomic::Ordering::Relaxed);
            if current_file_count != last_file_count {
                println!(
                    "Prefetched {} files, {}",
                    current_file_count,
                    format_bytes_to_string(file_size.load(std::sync::atomic::Ordering::Relaxed))
                );
                last_file_count = current_file_count;
                last_print = Instant::now();
            }
        }

        if tasks.len() >= MAX_CONCURRENT_PREFETCH {
            let _ = tasks.join_next().await;
        }

        while tasks.try_join_next().is_some() {}
    }

    while !tasks.is_empty() {
        let _ = tasks.join_next().await;

        if last_print.elapsed().as_secs_f32() > 1.0 {
            let current_file_count = file_count.load(std::sync::atomic::Ordering::Relaxed);
            if current_file_count != last_file_count {
                println!(
                    "Prefetched {} files, {}",
                    current_file_count,
                    format_bytes_to_string(file_size.load(std::sync::atomic::Ordering::Relaxed))
                );
                last_file_count = current_file_count;
                last_print = Instant::now();
            }
        }
    }

    println!(
        "Prefetched done: {} files, {}",
        file_count.load(std::sync::atomic::Ordering::Relaxed),
        format_bytes_to_string(file_size.load(std::sync::atomic::Ordering::Relaxed))
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shared() -> MountState {
        MountState {
            epoch: RwLock::new(()),
            transition: Mutex::new(Transition::Idle),
            moved: Condvar::new(),
            opens: Mutex::default(),
            disk_only: AtomicUsize::new(0),
        }
    }

    fn open(shared: &MountState) -> Vec<(String, usize)> {
        let mut open: Vec<(String, usize)> = shared
            .opens
            .lock()
            .values()
            .map(|open| (open.path.clone(), open.handles))
            .collect();
        open.sort();
        open
    }

    // Every handle counts, whatever case its opener spelled the path in, and a file is open
    // until the last one is closed.
    #[test]
    fn handles_are_counted_until_the_last_one_is_closed() {
        let shared = shared();
        shared.opened("assets/a.bin", false);
        shared.opened("Assets/A.BIN", false);
        shared.opened("assets", true);
        assert_eq!(
            open(&shared),
            [("assets".to_owned(), 1), ("assets/a.bin".to_owned(), 2)]
        );
        assert!(shared.is_open("ASSETS/a.bin"));
        shared.closed("assets/A.bin");
        assert!(shared.is_open("assets/a.bin"));
        shared.closed("assets/a.bin");
        assert!(!shared.is_open("assets/a.bin"));
        // A handle older than the mount: its close is the first the provider hears of it.
        shared.closed("assets/a.bin");
        shared.closed("never/opened.bin");
        assert_eq!(open(&shared), [("assets".to_owned(), 1)]);
    }

    // A handle follows its file through a rename, and so does every handle beneath a
    // renamed directory: their closes are reported under the new names.
    #[test]
    fn a_rename_takes_the_open_handles_along() {
        let shared = shared();
        shared.opened("old.bin", false);
        shared.opened("dir/inner.bin", false);
        shared.opened("dir/sub/deep.bin", false);
        shared.opened("directory.bin", false);
        shared.opened("new.bin", false);
        shared.renamed("old.bin", "new.bin");
        shared.renamed("dir", "moved/dir");
        assert_eq!(
            open(&shared),
            [
                ("directory.bin".to_owned(), 1),
                ("moved/dir/inner.bin".to_owned(), 1),
                ("moved/dir/sub/deep.bin".to_owned(), 1),
                ("new.bin".to_owned(), 2),
            ]
        );
        shared.closed("new.bin");
        shared.closed("new.bin");
        shared.closed("moved/dir/inner.bin");
        // Renamed out of the mount: nothing more is heard of it.
        shared.renamed("moved/dir", "");
        assert_eq!(open(&shared), [("directory.bin".to_owned(), 1)]);
    }

    // A failed move is kept: the mount vouches for nothing until it is mounted again.
    #[test]
    fn a_failure_is_kept() {
        let shared = shared();
        assert!(shared.failure().is_none());
        *shared.transition.lock() = Transition::Failed("stale".into());
        assert_eq!(shared.failure().as_deref(), Some("stale"));
    }
}
