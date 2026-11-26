// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! Revision transitions for a lazy workspace: one whose mount is not being served, or the
//! overlay of a FUSE mount as seen by the process serving it. The process serving a `ProjFS`
//! mount makes the same decisions over what its mountpoint holds on disk (see
//! `sync_projected`).
//!
//! A lazy workspace (`lore clone --virtual`, or `lore clone --bare` followed by `lore mount`)
//! keeps on disk only what was written through the mount: those files live in the mount's
//! backing overlay, and everything else is projected from the current revision while the mount
//! is served. Unmounted, the overlay is the working tree — a partial one, in which a missing
//! entry means "projected", never "deleted".
//!
//! Moving such a workspace to another revision therefore writes no incoming content at all:
//! the next mount projects it. What has to happen instead is that the overlay stops
//! contradicting the revision it will be laid over, because an overlay entry always wins over
//! the projection:
//!
//! - an overlay file that is an unmodified copy of the old revision, at a path the new
//!   revision changes or deletes, is removed (it would mask the incoming file);
//! - an overlay file at a path the new revision leaves alone stays, edited or not, and keeps
//!   its dirty tracking;
//! - a local edit, addition or deletion at a path the new revision also touches is a conflict
//!   and fails the transition before anything is changed — unless the overlay already holds
//!   the incoming content, `--force` gives the incoming revision precedence, or
//!   `--forward-changes` gives the local change precedence;
//! - `--reset` discards the overlay's workspace entries and all dirty tracking, so the next
//!   mount shows exactly the target revision.
//!
//! While the mount is served, the process serving it runs the same transition on its overlay
//! (see [`crate::repository::served`]). Two things are added. A file that is open through the
//! mount and that the transition would change, delete or discard fails it before anything is
//! changed, since its reader would otherwise see two revisions through one handle; any other
//! open file stays as it is. And the provider replaces its projection and has the kernel drop
//! what it cached of the old revision before the command reports success.
//!
//! [`transition`] validates and reconciles the overlay; the caller advances the anchors only
//! after it has returned, and then calls [`LazyTracking::apply`] to re-base the surviving dirty
//! tracking onto the new revision.
//!
//! A merge is such a transition too, to a tree that is in no revision yet: the staged state
//! the merge builds, which holds the incoming side's nodes wherever only that side changed a
//! path. No content is fetched for those. [`merge`] reconciles the overlay with that tree
//! before the merge is recorded, and [`unmerge`] with the current revision when a merge is
//! aborted. While a merge is staged the mount projects the staged tree instead of the current
//! revision. A path both sides changed keeps this side's node, and what the overlay holds
//! there must be this side's content: a local change there fails the merge, as does one at a
//! path the incoming side changed. Where the two sides of such a path were merged line by
//! line (see [`crate::fs::realize::stage_conflicts`]), the result is the one thing a merge
//! writes: [`write_merged`] puts it in the overlay, with its regions in conflict marked if it
//! has any, and an abort takes it out again.

use std::collections::HashMap;
use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use lore_error_set::prelude::*;

use crate::errors::*;
use crate::file::dirty;
use crate::file::dirty::ExplicitDirty;
use crate::filter::FilterMode;
use crate::fs::realize::MergedText;
use crate::immutable;
use crate::layer;
use crate::lore::Hash;
use crate::lore::execution_context;
use crate::lore_error;
use crate::lore_info;
use crate::node::Node;
use crate::node::ROOT_NODE;
use crate::repository;
use crate::repository::DOT_LORE;
use crate::repository::DOT_URC;
use crate::repository::RepositoryContext;
use crate::repository::RepositoryWriteToken;
use crate::repository::served;
use crate::revision::sync::SyncError;
use crate::revision::sync::SyncOptions;
use crate::state;
use crate::state::State;
use crate::util;
use crate::util::path::RelativePath;

/// Conflicting paths named in the error; the rest are only counted.
const MAX_REPORTED_CONFLICTS: usize = 8;

/// Whether the working tree of `repository` is one a revision transition reconciles instead
/// of realizing: the overlay of the mount this process serves, that of a mount nothing
/// serves, or the mountpoint of the projection this process serves.
pub(crate) fn is_overlay(repository: &RepositoryContext) -> bool {
    repository.serves_sparse_overlay()
        || repository.serves_projection()
        || is_unmounted_overlay(repository)
}

/// Whether the working tree of `repository` is the recorded backing overlay of a virtual mount
/// that is not being served — the one unserved binding a revision transition can handle.
///
/// The other unserved bindings stay refused: a mountpoint with no recorded overlay (`ProjFS`
/// keeps hydrated files in the mountpoint itself, and an unserved FUSE mountpoint is an empty
/// directory), an overlay that no longer exists, and an overlay that is the repository
/// directory itself (an ordinary checkout may have put its files there).
fn is_unmounted_overlay(repository: &RepositoryContext) -> bool {
    if repository.working_root_binding() != Some(false) {
        return false;
    }
    let (Ok(root), Ok(metadata_root)) = (
        repository.require_path(),
        repository.require_metadata_path(),
    ) else {
        return false;
    };
    if root == metadata_root {
        return false;
    }
    repository::read_mount_binding(&metadata_root.join(repository.format.dot_dir())).is_some_and(
        |binding| {
            binding.backing.as_deref() == Some(root)
                && root.is_dir()
                && !repository::mount_is_live(&binding.mountpoint)
        },
    )
}

/// Whether the working tree is one a lazy transition reconciles: `Ok(false)` for a
/// materialized tree (an ordinary workspace, or a mount another process serves), `Ok(true)`
/// for an unmounted overlay or the mount this process serves. A partial tree that is neither
/// is refused.
fn binding(repository: &RepositoryContext) -> Result<bool, SyncError> {
    let served = repository.serves_sparse_overlay() || repository.serves_projection();
    if !served && repository.working_root_binding() != Some(false) {
        return Ok(false);
    }
    if served {
        if !served::serving().is_some_and(|provider| provider.transitions()) {
            return Err(NotSupported {
                operation: "moving a served workspace to another revision without the \
                            provider that serves it"
                    .into(),
            }
            .into());
        }
    } else if !is_unmounted_overlay(repository) {
        // A partial tree with no overlay to reconcile: refuse rather than misread it or write
        // beneath a dead virtualization root.
        return Err(InvalidArguments {
            reason: format!(
                "This workspace's working tree is the virtual mountpoint {}, which is not \
                 currently mounted. Mount it first (`lore mount`)",
                repository.path_for_display()
            ),
        }
        .into());
    }
    Ok(true)
}

/// A layer is realized into a materialized working tree, which a lazy workspace has not.
async fn refuse_layers(
    repository: &Arc<RepositoryContext>,
    operation: &str,
) -> Result<(), SyncError> {
    let layers = layer::list(repository.clone())
        .await
        .forward::<SyncError>("Failed to list the layers of a lazy workspace")?;
    if layers.is_empty() {
        return Ok(());
    }
    Err(NotSupported {
        operation: format!(
            "{operation} the lazy workspace at {}: the repository has layers, \
             and a layer can only be synchronized into a materialized working tree",
            repository.path_for_display()
        ),
    }
    .into())
}

/// Decide how a sync treats the working tree: `Ok(false)` for a materialized tree (an ordinary
/// workspace, or a mount another process serves), `Ok(true)` for a workspace that takes the
/// lazy transition: an unmounted overlay, or the mount this process serves. Everything a lazy
/// transition cannot do without materializing content is refused here, before the sync
/// resolves or changes anything.
pub(crate) async fn prepare(
    repository: &Arc<RepositoryContext>,
    options: &SyncOptions,
) -> Result<bool, SyncError> {
    if !binding(repository)? {
        return Ok(false);
    }
    if !options.root_files.is_empty() {
        return Err(NotSupported {
            operation: "a dependency-selective sync (--root-file) of a lazy workspace: a sync \
                        materializes nothing there, every file is fetched when it is first read \
                        through the mount"
                .into(),
        }
        .into());
    }
    refuse_layers(repository, "synchronizing").await?;
    Ok(true)
}

/// Decide how a merge treats the working tree, as [`prepare`] does for a sync: `Ok(true)`
/// for a workspace whose merge is made on the tree alone and reconciled with the overlay.
/// The projected provider stages the same merge but does not change revisions until commit.
pub(crate) async fn prepare_merge(repository: &Arc<RepositoryContext>) -> Result<bool, SyncError> {
    if !binding(repository)? {
        return Ok(false);
    }
    refuse_layers(repository, "merging in").await?;
    Ok(true)
}

/// Dirty tracking that outlives a lazy transition. The staged anchor records it relative to
/// the current revision, so it has to be written again once the anchors have moved.
pub(crate) struct LazyTracking {
    /// Whether there is a staged anchor to replace.
    tracked: bool,
    /// Tracked changes backed by an overlay entry.
    edits: Vec<RelativePath>,
    /// Tracked deletions.
    deletes: Vec<RelativePath>,
}

impl LazyTracking {
    /// A deletion nothing tracked yet, to be tracked from here on.
    #[cfg(all(target_family = "windows", feature = "vfs"))]
    pub(super) fn track_delete(&mut self, path: RelativePath) {
        self.tracked = true;
        self.deletes.push(path);
    }

    /// The tracked deletions that survive.
    #[cfg(all(target_family = "windows", feature = "vfs"))]
    pub(super) fn deletes(&self) -> &[RelativePath] {
        &self.deletes
    }

    /// The changes that survive, counted.
    pub(super) fn kept(&self) -> usize {
        self.edits.len() + self.deletes.len()
    }

    /// Every path whose tracking survives.
    pub(crate) fn paths(&self) -> Vec<RelativePath> {
        self.edits.iter().chain(&self.deletes).cloned().collect()
    }

    /// Write the surviving tracking against the revision the workspace still stands at.
    pub(super) async fn rewrite(
        &self,
        repository: Arc<RepositoryContext>,
    ) -> Result<(), SyncError> {
        Self {
            tracked: true,
            edits: self.edits.clone(),
            deletes: self.deletes.clone(),
        }
        .apply(repository)
        .await
    }

    pub(super) fn untouched() -> Self {
        Self {
            tracked: false,
            edits: Vec::new(),
            deletes: Vec::new(),
        }
    }

    /// Replace the staged anchor with one that carries only the surviving tracking, relative
    /// to the revision the current anchor points at.
    ///
    /// This deliberately does not go through [`state::rebase_staged_anchor`], which re-derives
    /// every action from the working tree and takes a path missing from disk for a deletion.
    /// In an overlay a missing path is a projected file, so each surviving entry is re-applied
    /// the way it was recorded: an edit by inspecting the overlay entry that backs it, a
    /// deletion as reported.
    pub(crate) async fn apply(self, repository: Arc<RepositoryContext>) -> Result<(), SyncError> {
        if !self.tracked {
            return Ok(());
        }
        crate::instance::delete_staged_anchor(&repository)
            .await
            .forward::<SyncError>("Failed to reset the staged anchor of a lazy workspace")?;
        if !self.edits.is_empty() {
            dirty::dirty_relative_paths(repository.clone(), self.edits)
                .await
                .forward::<SyncError>("Failed to carry local edits of a lazy workspace over")?;
        }
        if !self.deletes.is_empty() {
            dirty::dirty_explicit(repository, self.deletes, ExplicitDirty::Delete)
                .await
                .forward::<SyncError>("Failed to carry local deletions of a lazy workspace over")?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    File,
    Directory,
    Link,
}

/// What a revision holds at a workspace path.
pub(super) struct Tracked {
    /// Repository holding the node: the workspace's own, or the linked one the path leads into.
    repository: Arc<RepositoryContext>,
    node: Node,
}

impl Tracked {
    pub(super) fn kind(&self) -> Kind {
        if self.node.is_file() {
            Kind::File
        } else if self.node.is_link() {
            Kind::Link
        } else {
            Kind::Directory
        }
    }

    /// Whether the overlay entry at `absolute` holds exactly this file's content.
    ///
    /// The content is always hashed, never assumed from size and timestamp, and a failure to
    /// hash is an error: "could not compare" must not be taken for "unmodified", because an
    /// unmodified copy may be deleted. The overlay's mode bits are not compared — the mount
    /// neither projects nor records them.
    pub(super) async fn held_by(
        &self,
        absolute: &Path,
        metadata: &std::fs::Metadata,
    ) -> Result<bool, SyncError> {
        if self.kind() != Kind::File || !metadata.is_file() {
            return Ok(false);
        }
        let size = util::fs::file_size(metadata);
        if size != self.node.size {
            return Ok(false);
        }
        if size == 0 {
            return Ok(true);
        }
        let hash = immutable::hash_file(
            self.repository.clone(),
            absolute,
            Some(self.node.address),
            Some(size as usize),
        )
        .await
        .internal_with(|| {
            format!(
                "Failed to compare the overlay file {} with its committed content",
                absolute.display()
            )
        })?;
        if hash == self.node.address.hash {
            return Ok(true);
        }
        // The same bytes hash differently when the stored object was chunked under another
        // strategy; only a byte comparison settles that. It answers `false` when it cannot
        // read either side, which keeps the file.
        Ok(size <= state::CONTENT_COMPARE_MAX_SIZE
            && state::is_file_content_equal(
                self.repository.clone(),
                self.node.address,
                absolute,
                size,
            )
            .await)
    }
}

/// Resolve a workspace path in a revision, following links into the repository that holds the
/// node. Only "no such node" means absent; any other failure is an error. In a staged state a
/// node marked for deletion is absent as well: it stays in the tree until the commit.
pub(super) async fn lookup(
    repository: &Arc<RepositoryContext>,
    state: &Arc<State>,
    path: &str,
) -> Result<Option<Tracked>, SyncError> {
    if state.revision().is_zero() {
        return Ok(None);
    }
    let link = match state.find_node_link(repository.clone(), path).await {
        Err(err) if err.is_node_not_found() => return Ok(None),
        link => link.forward::<SyncError>("Failed to resolve a path in a revision")?,
    };
    if !link.is_valid() {
        return Ok(None);
    }
    let (repository, state) = link
        .resolve(repository.clone(), state.clone())
        .await
        .forward::<SyncError>("Failed to resolve a linked repository")?;
    let node = state
        .node(repository.clone(), link.node)
        .await
        .forward::<SyncError>("Failed to load a node")?;
    if node.is_staged_delete() {
        return Ok(None);
    }
    Ok(Some(Tracked { repository, node }))
}

/// Whether two revisions hold the same thing at a path. Directories compare by kind only:
/// what is inside them is compared entry by entry, or with [`subtree_changed`].
pub(super) fn unchanged(old: Option<&Tracked>, new: Option<&Tracked>) -> bool {
    match (old, new) {
        (None, None) => true,
        (Some(old), Some(new)) => match (old.kind(), new.kind()) {
            (Kind::File, Kind::File) => {
                old.node.address.hash == new.node.address.hash
                    && old.node.size == new.node.size
                    && !util::fs::mode_changed(old.node.mode, new.node.mode)
            }
            (Kind::Directory, Kind::Directory) => true,
            (Kind::Link, Kind::Link) => old.node.address == new.node.address,
            _ => false,
        },
        _ => false,
    }
}

/// Whether anything at or beneath a directory differs between the two revisions.
pub(super) async fn subtree_changed(
    repository: &Arc<RepositoryContext>,
    state_current: &Arc<State>,
    state_target: &Arc<State>,
    directory: &RelativePath,
    filter_mode: FilterMode,
) -> Result<bool, SyncError> {
    let changes = state::diff_collect(
        repository.clone(),
        state_current.clone(),
        repository.clone(),
        state_target.clone(),
        Some(directory.clone()),
        filter_mode,
    )
    .await
    .forward::<SyncError>("Failed to compare a directory between revisions")?;
    Ok(!changes.is_empty())
}

/// A non-directory entry of the overlay, with the metadata of the entry itself (a symbolic
/// link is not followed).
pub(super) struct OverlayFile {
    pub(super) path: RelativePath,
    pub(super) metadata: std::fs::Metadata,
}

/// The overlay entries that belong to the workspace. Left out, as in an eager sync: the
/// repository's dot directory, what the ignore and view filters exclude, and files tracked by a
/// git working tree that shares the directory.
#[derive(Default)]
pub(super) struct Overlay {
    pub(super) files: Vec<OverlayFile>,
    /// Every directory comes after its parent.
    pub(super) directories: Vec<RelativePath>,
    /// Set where the tree also holds entries that are not local ones (the placeholders of a
    /// projection): the local entries by lowercase path, each with whether it is a
    /// directory. Elsewhere whatever is on disk is a local entry.
    pub(super) local: Option<HashMap<String, bool>>,
}

impl Overlay {
    /// Whether a local entry backs the workspace path, and if so whether it is a directory.
    async fn holds(&self, root: &Path, path: &RelativePath) -> Result<Option<bool>, SyncError> {
        if let Some(local) = &self.local {
            return Ok(local.get(path.as_lowercase_str()).copied());
        }
        match tokio::fs::symlink_metadata(path.to_absolute_path(root)).await {
            Ok(metadata) => Ok(Some(metadata.is_dir())),
            Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
                Ok(None)
            }
            Err(err) => Err(SyncError::internal_with_context(
                err,
                &format!("Failed to inspect the overlay entry {path}"),
            )),
        }
    }

    async fn scan(
        repository: &RepositoryContext,
        root: &Path,
        filter_mode: FilterMode,
    ) -> Result<Self, SyncError> {
        let filter_mode = filter_mode | FilterMode::Ignore;
        let git = repository.git_presence();
        if git.is_unavailable() {
            return Err(git_unavailable());
        }
        let mut overlay = Self::default();
        let mut pending = vec![RelativePath::new()];
        while let Some(directory) = pending.pop() {
            let absolute = directory.to_absolute_path(root);
            let mut entries = tokio::fs::read_dir(&absolute).await.internal_with(|| {
                format!(
                    "Failed to list the overlay directory {}",
                    absolute.display()
                )
            })?;
            while let Some(entry) = entries.next_entry().await.internal_with(|| {
                format!(
                    "Failed to list the overlay directory {}",
                    absolute.display()
                )
            })? {
                let name = entry.file_name();
                // A name that is not valid Unicode cannot be a workspace path.
                let Some(name) = name.to_str() else {
                    continue;
                };
                if name == DOT_URC || name == DOT_LORE {
                    continue;
                }
                let path = directory.push_into_buf(name).freeze();
                let is_directory = entry
                    .file_type()
                    .await
                    .internal_with(|| format!("Failed to inspect the overlay entry {path}"))?
                    .is_dir();
                if repository.filter.excludes(&path, is_directory, filter_mode) {
                    continue;
                }
                if is_directory {
                    overlay.directories.push(path.clone());
                    pending.push(path);
                } else if !git.tracks(path.as_str()) {
                    let metadata = entry
                        .metadata()
                        .await
                        .internal_with(|| format!("Failed to inspect the overlay entry {path}"))?;
                    overlay.files.push(OverlayFile { path, metadata });
                }
            }
        }
        Ok(overlay)
    }

    /// Remove every workspace entry: all files, then every directory left empty.
    async fn discard(&self, root: &Path) -> Result<(), SyncError> {
        for file in &self.files {
            remove_file(&file.path.to_absolute_path(root)).await?;
        }
        for directory in self.directories.iter().rev() {
            remove_directory_if_empty(&directory.to_absolute_path(root)).await?;
        }
        Ok(())
    }
}

async fn remove_file(absolute: &Path) -> Result<(), SyncError> {
    match tokio::fs::remove_file(absolute).await {
        Err(err) if err.kind() != ErrorKind::NotFound => Err(SyncError::internal_with_context(
            err,
            &format!("Failed to remove the overlay file {}", absolute.display()),
        )),
        _ => Ok(()),
    }
}

async fn remove_directory_if_empty(absolute: &Path) -> Result<(), SyncError> {
    let inspected = match tokio::fs::read_dir(absolute).await {
        Ok(mut entries) => entries.next_entry().await.map(|entry| entry.is_none()),
        Err(err) => Err(err),
    };
    let removed = match inspected {
        Ok(true) => tokio::fs::remove_dir(absolute).await,
        Ok(false) => return Ok(()),
        Err(err) => Err(err),
    };
    match removed {
        Err(err) if err.kind() != ErrorKind::NotFound => Err(SyncError::internal_with_context(
            err,
            &format!(
                "Failed to remove the overlay directory {}",
                absolute.display()
            ),
        )),
        _ => Ok(()),
    }
}

/// Which side wins where a local change and the incoming revision touch the same path.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Precedence {
    /// Neither: the transition fails.
    Neither,
    /// The incoming revision (`--force`): the local change is dropped.
    Incoming,
    /// The local change (`--forward-changes`): it stays, over the incoming revision.
    Local,
}

/// What a lazy workspace is reconciled for, which decides how a refusal is worded.
#[derive(Clone, Copy)]
enum Purpose<'a> {
    /// A move to another revision (`sync`, `branch switch`).
    Move,
    /// A merge is being staged.
    Merge {
        /// The paths both sides changed. The merged tree holds this side's node there.
        contested: &'a [RelativePath],
        /// Those of them the merge writes a file for: the two sides merged line by line.
        rewritten: &'a [RelativePath],
    },
    /// A staged merge is being aborted.
    Unmerge,
}

/// For a workspace that is being served: fail when a file open through the mount is one the
/// transition changes, deletes or (`discarded`) removes from the overlay. Called before
/// anything is changed; from here until the command ends the provider opens no file.
async fn refuse_open_files(
    repository: &Arc<RepositoryContext>,
    state_current: &Arc<State>,
    state_target: &Arc<State>,
    discarded: &HashSet<&str>,
    purpose: Purpose<'_>,
) -> Result<(), SyncError> {
    if !repository.serves_sparse_overlay() {
        return Ok(());
    }
    let open = open_through_mount()?;
    let mut blocking = Vec::new();
    for path in open {
        let changed = discarded.contains(path.as_str())
            || !unchanged(
                lookup(repository, state_current, &path).await?.as_ref(),
                lookup(repository, state_target, &path).await?.as_ref(),
            );
        if changed {
            blocking.push(path);
        }
    }
    if blocking.is_empty() {
        return Ok(());
    }
    Err(match purpose {
        Purpose::Move => open_files_error(blocking),
        Purpose::Merge { .. } => open_files_refusal(blocking, "with the merge"),
        Purpose::Unmerge => open_files_refusal(blocking, "when the merge is aborted"),
    })
}

/// Tell the provider serving this workspace that what it serves is about to change, and
/// return the workspace paths of the files open through the mount. From here until the
/// command ends the provider opens no file, and once it has ended the kernel holds nothing
/// it cached of a file that is not in the list.
pub(crate) fn open_through_mount() -> Result<Vec<String>, SyncError> {
    served::serving()
        .ok_or_else(|| "this command is not running for a served mount".to_string())
        .and_then(|provider| provider.begin_transition())
        .map_err(|reason| SyncError::from(NotSupported { operation: reason }))
}

/// Every local file would count as the workspace's own, to be compared with the incoming
/// revision and removed or discarded when it loses.
pub(super) fn git_unavailable() -> SyncError {
    NotSupported {
        operation: "moving a lazy workspace to another revision while the files tracked by \
                    the git working tree that covers it cannot be listed (`git ls-files` \
                    failed): they could not be told apart from the workspace's own"
            .into(),
    }
    .into()
}

pub(super) fn open_files_error(blocking: Vec<String>) -> SyncError {
    open_files_refusal(blocking, "with the incoming revision")
}

/// The refusal naming the open files that stand in the way of a change to what the mount
/// serves; `when` completes "would change ...".
pub(crate) fn open_files_refusal(mut blocking: Vec<String>, when: &str) -> SyncError {
    blocking.sort_unstable();
    blocking.dedup();
    let named = blocking.len().min(MAX_REPORTED_CONFLICTS);
    let mut reason = format!(
        "Files open through the mount would change {when}: {}",
        blocking[..named].join(", ")
    );
    if blocking.len() > named {
        reason.push_str(&format!(" and {} more", blocking.len() - named));
    }
    reason.push_str(". Nothing was changed. Close them and retry");
    InvalidArguments { reason }.into()
}

pub(super) fn conflict_error(conflicts: &[String]) -> SyncError {
    conflict_refusal(
        conflicts,
        "the incoming revision",
        "Commit the local changes first, discard them with `lore sync --reset`, or keep them \
         over the incoming revision with `lore sync --forward-changes`",
    )
}

fn conflict_refusal(conflicts: &[String], with: &str, advice: &str) -> SyncError {
    let named = conflicts.len().min(MAX_REPORTED_CONFLICTS);
    let mut reason = format!(
        "Local changes in this lazy workspace conflict with {with}: {}",
        conflicts[..named].join(", ")
    );
    if conflicts.len() > named {
        reason.push_str(&format!(" and {} more", conflicts.len() - named));
    }
    reason.push_str(". Nothing was changed. ");
    reason.push_str(advice);
    InvalidArguments { reason }.into()
}

/// The refusal for a path named to `branch merge resolve` or `unresolve` in a lazy
/// workspace that the command cannot act on; `why` completes "<path>: ...".
pub(crate) fn not_of_the_merge(path: &str, why: &str) -> InvalidArguments {
    InvalidArguments {
        reason: format!(
            "{path}: {why}. Nothing was changed. Name the file as `lore status` lists it, \
             from the repository directory or from the mountpoint"
        ),
    }
}

/// Take a lazy workspace from `state_current` to `state_target`: check every overlay
/// entry and every tracked deletion against both revisions, fail on a conflict before changing
/// anything, then remove the overlay entries that would mask the target revision. No incoming
/// content is written. Returns the dirty tracking to re-apply once the anchors have advanced.
///
/// Under `--dry-run` only the checks run. The write token is not used for the overlay itself,
/// which is the mount's scratch layer rather than repository storage; it is required because
/// the caller must hold the repository for writing while overlay entries are removed.
pub(crate) async fn transition(
    repository: Arc<RepositoryContext>,
    _token: &RepositoryWriteToken,
    state_current: Arc<State>,
    state_target: Arc<State>,
    options: &SyncOptions,
) -> Result<LazyTracking, SyncError> {
    let force = execution_context().globals().force();
    reconcile(
        &repository,
        &state_current,
        &state_target,
        options,
        Precedence::of(force, options),
        Purpose::Move,
    )
    .await
}

/// Reconcile the overlay of a lazy workspace with the tree a merge is about to stage.
///
/// `state_merged` is that tree: the current revision's, with the incoming side's node at every
/// path only that side changed. `contested` are the paths both sides changed. They hold this
/// side's node until they are resolved, so the transition leaves them alone; what the overlay
/// holds there has to be this side's content, since the merge was made from it, the mount
/// serves it as such and a commit of the merge records it. `rewritten` are the contested
/// paths whose two sides were merged line by line: the caller writes the result there once
/// this has returned (see [`write_merged`]), so what the mount serves at them changes.
///
/// Fails, before anything is changed, on a local change the merge collides with, and under a
/// live mount on an open file the merge would change. Returns the dirty tracking that
/// survives, to be carried to the commit of the merge. The caller records the merge only
/// after this has returned.
pub(crate) async fn merge(
    repository: &Arc<RepositoryContext>,
    _token: &RepositoryWriteToken,
    state_current: &Arc<State>,
    state_merged: &Arc<State>,
    contested: &[RelativePath],
    rewritten: &[RelativePath],
) -> Result<LazyTracking, SyncError> {
    #[cfg(all(windows, feature = "vfs"))]
    if repository.serves_projection() {
        return super::sync_projected::reconcile(
            repository.clone(),
            state_current.clone(),
            state_merged.clone(),
            &SyncOptions::default(),
            super::sync_projected::Operation::Stage {
                contested,
                rewritten,
            },
        )
        .await;
    }
    reconcile(
        repository,
        state_current,
        state_merged,
        &SyncOptions::default(),
        Precedence::Neither,
        Purpose::Merge {
            contested,
            rewritten,
        },
    )
    .await
}

/// The files a merge wrote into the overlay of a lazy workspace, for as long as the merge
/// that wrote them may still fail to be recorded.
#[must_use = "the files stay in the overlay as local changes unless the merge is recorded"]
pub(crate) struct MergedFiles<'a> {
    root: &'a Path,
    files: &'a [MergedText],
    #[cfg(all(windows, feature = "vfs"))]
    projected: bool,
}

impl MergedFiles<'_> {
    /// Take the files out of the overlay again: the merge was not recorded. Each of them
    /// replaced this side's own copy of the file or nothing at all, so the path reads as
    /// the current revision has it once the file is gone.
    pub(crate) async fn withdraw(self) {
        for text in self.files {
            #[cfg(all(windows, feature = "vfs"))]
            if self.projected {
                if let Err(err) = super::sync_projected::remove_merge_file(&text.path) {
                    lore_error!("Cannot withdraw the failed merge of {}: {err}", text.path);
                }
                continue;
            }
            let absolute = text.path.to_absolute_path(self.root);
            if let Err(err) = remove_file(&absolute).await {
                lore_error!(
                    "A merge that failed left {} in the overlay, where it reads as a local \
                     change: {err}",
                    absolute.display()
                );
            }
        }
    }
}

/// Write the files a merge made line by line into the overlay of a lazy workspace, where
/// the mount serves them and a commit of the merge records them by their content. Called
/// once [`merge`] has found nothing that refuses the merge, and before the merge is recorded:
/// a staged merge whose file is missing would be committed as this side's version of it.
///
/// Each file is complete and on disk before it takes its name. When one cannot be written,
/// the ones written before it are taken out again.
pub(crate) async fn write_merged<'a>(
    repository: &'a RepositoryContext,
    _token: &RepositoryWriteToken,
    merged: &'a [MergedText],
) -> Result<MergedFiles<'a>, SyncError> {
    let root = repository.require_path()?;
    let written = |count| MergedFiles {
        root,
        files: &merged[..count],
        #[cfg(all(windows, feature = "vfs"))]
        projected: repository.serves_projection(),
    };
    for (index, text) in merged.iter().enumerate() {
        let absolute = text.path.to_absolute_path(root);
        if let Err(err) = write_file(&absolute, &text.content, text.executable).await {
            written(index).withdraw().await;
            return Err(SyncError::internal_with_context(
                err,
                &format!("Failed to write the merged {} to the overlay", text.path),
            ));
        }
    }
    if !merged.is_empty() {
        lore_info!(
            "Lazy workspace: files both sides changed, merged line by line and written to the \
             overlay: {}, of which with regions left in conflict: {}",
            merged.len(),
            merged.iter().filter(|text| text.conflict).count()
        );
    }
    Ok(written(merged.len()))
}

/// Write `content` to a file beside `absolute`, flush it, and give it that name.
#[allow(clippy::disallowed_methods)] // The overlay is the mount's scratch layer; see `write_merged`.
async fn write_file(absolute: &Path, content: &[u8], executable: bool) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;

    let parent = absolute.parent().ok_or(ErrorKind::InvalidInput)?;
    tokio::fs::create_dir_all(parent).await?;
    let mut temporary = absolute.as_os_str().to_owned();
    temporary.push(repository::TEMP_FILE_EXTENSION);
    let temporary = PathBuf::from(temporary);
    let result = async {
        let mut file = tokio::fs::File::create(&temporary).await?;
        file.write_all(content).await?;
        if executable {
            util::fs::metadata_set_executable(&temporary, &file.metadata().await?, true).await;
        }
        file.sync_all().await?;
        drop(file);
        tokio::fs::rename(&temporary, absolute).await?;
        util::fs::sync_dir(parent)
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&temporary).await;
    }
    result
}

/// Take a lazy workspace from the tree of a staged merge, `state_merged`, back to the
/// current revision, and drop the staged state.
///
/// The overlay entries that came of the merge go: a file the merge wrote, or one written
/// over a merged path, would otherwise stand as a local change of the revision the workspace
/// returns to. Changes made through the mount at paths the merge left alone stay, and are
/// tracked again against the current revision. Under a live mount an open file the abort
/// would change fails it before anything is changed.
pub(crate) async fn unmerge(
    repository: &Arc<RepositoryContext>,
    state_merged: &Arc<State>,
    state_current: &Arc<State>,
) -> Result<(), SyncError> {
    #[cfg(all(windows, feature = "vfs"))]
    if repository.serves_projection() {
        return super::sync_projected::abort(repository, state_merged, state_current).await;
    }
    reconcile(
        repository,
        state_merged,
        state_current,
        &SyncOptions::default(),
        Precedence::Incoming,
        Purpose::Unmerge,
    )
    .await
    .map(|_tracking| ())
}

/// The overlay files a staged merge leaves behind at the paths it settled between the two
/// sides without changing the node there: the result of a line-by-line merge, with or
/// without regions in conflict, and a file written to resolve a conflict by hand. The staged
/// tree and the current revision hold the same file at such a path, so the plan of the abort
/// sees nothing to undo; the overlay holds another one, which the abort takes away. This
/// side's own copy of the file is none of them, and stays.
async fn left_by_merge<'a>(
    repository: &Arc<RepositoryContext>,
    root: &Path,
    overlay: &'a Overlay,
    state_merged: &Arc<State>,
    state_current: &Arc<State>,
) -> Result<Vec<&'a RelativePath>, SyncError> {
    let mut left = Vec::new();
    for file in &overlay.files {
        let path = file.path.as_str();
        let Some(merged) = lookup(repository, state_merged, path).await? else {
            continue;
        };
        if !merged.node.is_staged_merge() {
            continue;
        }
        let Some(mine) = lookup(repository, state_current, path).await? else {
            continue;
        };
        if unchanged(Some(&merged), Some(&mine))
            && !mine
                .held_by(&file.path.to_absolute_path(root), &file.metadata)
                .await?
        {
            left.push(&file.path);
        }
    }
    Ok(left)
}

async fn reconcile(
    repository: &Arc<RepositoryContext>,
    state_current: &Arc<State>,
    state_target: &Arc<State>,
    options: &SyncOptions,
    precedence: Precedence,
    purpose: Purpose<'_>,
) -> Result<LazyTracking, SyncError> {
    let dry_run = execution_context().globals().dry_run();

    let root = repository.require_path()?.to_path_buf();
    let overlay = Overlay::scan(repository, &root, options.filter_mode).await?;
    let staged = crate::instance::load_staged_revision(repository)
        .await
        .forward::<SyncError>("Failed to load the staged anchor")?;

    let (contested, rewritten): (&[RelativePath], &[RelativePath]) = match purpose {
        Purpose::Merge {
            contested,
            rewritten,
        } => (contested, rewritten),
        Purpose::Move | Purpose::Unmerge => (&[], &[]),
    };
    let left = match purpose {
        Purpose::Unmerge => {
            left_by_merge(repository, &root, &overlay, state_current, state_target).await?
        }
        Purpose::Move | Purpose::Merge { .. } => Vec::new(),
    };

    // The overlay files whose content goes or is replaced where the two trees do not differ.
    let mut discarded: HashSet<&str> = if options.reset {
        overlay
            .files
            .iter()
            .map(|file| file.path.as_str())
            .collect()
    } else {
        HashSet::new()
    };
    discarded.extend(
        rewritten
            .iter()
            .chain(left.iter().copied())
            .map(RelativePath::as_str),
    );
    refuse_open_files(repository, state_current, state_target, &discarded, purpose).await?;

    if options.reset {
        lore_info!(
            "Lazy workspace: reset discards {} overlay file(s) and all tracked changes; \
             revision {} is projected as committed",
            overlay.files.len(),
            state_target.revision_number()
        );
        if !dry_run {
            // Tracking goes first: a recorded change whose overlay file is gone would read as
            // a deletion, should the reset be cut short between the two.
            if staged.is_some() {
                crate::instance::delete_staged_anchor(repository)
                    .await
                    .forward::<SyncError>("Failed to discard the staged anchor")?;
            }
            overlay.discard(&root).await?;
        }
        return Ok(LazyTracking::untouched());
    }

    let mut plan = plan(
        repository,
        &root,
        &overlay,
        staged,
        state_current,
        state_target,
        options,
        precedence,
    )
    .await?;
    contest(
        repository,
        &root,
        &overlay,
        state_current,
        contested,
        &mut plan,
    )
    .await?;
    if !plan.conflicts.is_empty() {
        return Err(match purpose {
            Purpose::Move | Purpose::Unmerge => conflict_error(&plan.conflicts),
            Purpose::Merge { .. } => conflict_refusal(
                &plan.conflicts,
                "the merge",
                "Commit the local changes or discard them, then merge again",
            ),
        });
    }
    if !left.is_empty() {
        // What the plan kept because the trees agree at the path goes with the merge, and
        // is no local change of the revision the workspace returns to.
        let gone: HashSet<&str> = left.iter().map(|path| path.as_lowercase_str()).collect();
        plan.tracking
            .edits
            .retain(|path| !gone.contains(path.as_lowercase_str()));
        plan.remove.extend(left);
    }

    match purpose {
        Purpose::Move => lore_info!(
            "Lazy workspace: nothing is materialized. Overlay files superseded by revision \
             {2}: {0} of {1}; tracked local changes kept: {3}",
            plan.remove.len(),
            overlay.files.len(),
            state_target.revision_number(),
            plan.tracking.kept()
        ),
        Purpose::Merge { .. } => lore_info!(
            "Lazy workspace: nothing is materialized. Overlay files superseded by the merge: \
             {} of {}; tracked local changes kept: {}",
            plan.remove.len(),
            overlay.files.len(),
            plan.tracking.kept()
        ),
        Purpose::Unmerge => lore_info!(
            "Lazy workspace: overlay files of the aborted merge removed: {} of {}; tracked \
             local changes kept: {}",
            plan.remove.len(),
            overlay.files.len(),
            plan.tracking.kept()
        ),
    }
    if dry_run {
        return Ok(LazyTracking::untouched());
    }

    // Tracking of a path that is about to lose its overlay file goes first: a recorded change
    // with no file behind it would read as a deletion to the next stage, should the transition
    // be cut short before the anchors move. The survivors are written against the revision the
    // workspace still stands at, and once more by the caller against the one it moves to. An
    // aborted merge has no later step: the staged state goes here, with the merge in it.
    if plan.lapsed || matches!(purpose, Purpose::Unmerge) {
        plan.tracking.rewrite(repository.clone()).await?;
    }
    for path in plan.remove {
        remove_file(&path.to_absolute_path(&root)).await?;
    }
    for (directory, prune) in overlay.directories.iter().zip(plan.prunable).rev() {
        if prune {
            remove_directory_if_empty(&directory.to_absolute_path(&root)).await?;
        }
    }

    Ok(plan.tracking)
}

/// Add to the conflicts of `plan` every local change at a path a merge leaves in conflict.
/// The merged tree holds this side's node there, so the plan saw nothing incoming and kept
/// whatever the overlay holds; anything but this side's own content is a local change the
/// merge would silently take for it.
pub(super) async fn contest(
    repository: &Arc<RepositoryContext>,
    root: &Path,
    overlay: &Overlay,
    state_current: &Arc<State>,
    contested: &[RelativePath],
    plan: &mut Plan<'_>,
) -> Result<(), SyncError> {
    if contested.is_empty() {
        return Ok(());
    }
    let tracked: HashSet<&str> = plan
        .tracking
        .edits
        .iter()
        .chain(&plan.tracking.deletes)
        .map(RelativePath::as_lowercase_str)
        .collect();
    let mut found = Vec::new();
    for path in contested {
        // Already named: a local file where only the incoming side has one.
        let prefix = format!("{path} (");
        if plan
            .conflicts
            .iter()
            .any(|conflict| conflict.starts_with(&prefix))
        {
            continue;
        }
        let local = match overlay.holds(root, path).await? {
            Some(true) => true,
            Some(false) => {
                let absolute = path.to_absolute_path(root);
                let metadata = tokio::fs::symlink_metadata(&absolute)
                    .await
                    .internal_with(|| format!("Failed to inspect the overlay entry {path}"))?;
                match lookup(repository, state_current, path.as_str()).await? {
                    Some(mine) => !mine.held_by(&absolute, &metadata).await?,
                    None => true,
                }
            }
            None => tracked.contains(path.as_lowercase_str()),
        };
        if local {
            found.push(format!(
                "{path} (changed locally, and in conflict between the merged revisions)"
            ));
        }
    }
    plan.conflicts.append(&mut found);
    Ok(())
}

impl Precedence {
    pub(super) fn of(force: bool, options: &SyncOptions) -> Self {
        if force {
            Precedence::Incoming
        } else if options.forward_changes {
            Precedence::Local
        } else {
            Precedence::Neither
        }
    }
}

/// What a transition does with the workspace's local entries, decided before anything is
/// changed.
pub(super) struct Plan<'a> {
    /// Local files to remove: unmodified copies of what the incoming revision replaces or
    /// deletes, and local changes it takes precedence over.
    pub(super) remove: Vec<&'a RelativePath>,
    /// For every overlay directory, whether it has to go once it is empty.
    pub(super) prunable: Vec<bool>,
    /// The tracked changes that survive.
    pub(super) tracking: LazyTracking,
    /// Whether some tracking recorded against the old revision does not survive.
    pub(super) lapsed: bool,
    /// Tracked deletions that no longer stand. An overlay has nothing to undo for them; a
    /// `ProjFS` mountpoint holds a mark for each that would go on hiding the path.
    #[cfg_attr(not(all(target_family = "windows", feature = "vfs")), allow(dead_code))]
    pub(super) dropped_deletes: Vec<RelativePath>,
    /// Paths where a local change and the incoming revision collide, with the reason.
    pub(super) conflicts: Vec<String>,
}

/// Check every local entry and every tracked change against both revisions.
#[allow(clippy::too_many_arguments)]
pub(super) async fn plan<'a>(
    repository: &Arc<RepositoryContext>,
    root: &Path,
    overlay: &'a Overlay,
    staged: Option<Hash>,
    state_current: &Arc<State>,
    state_target: &Arc<State>,
    options: &SyncOptions,
    precedence: Precedence,
) -> Result<Plan<'a>, SyncError> {
    let mut conflicts: Vec<String> = Vec::new();

    // Overlay directories at or under a path the incoming revision turns into a file, and for
    // every overlay directory whether it has to go once it is empty: an overlay directory
    // masks an incoming file, and one the incoming revision deleted would linger as an empty
    // directory.
    let mut under_incoming_file: HashSet<&str> = HashSet::new();
    let mut prunable: Vec<bool> = Vec::with_capacity(overlay.directories.len());
    for directory in &overlay.directories {
        let path = directory.as_str();
        let (masks, prune) = if directory
            .parent()
            .is_some_and(|parent| under_incoming_file.contains(parent))
        {
            (true, true)
        } else {
            let old = lookup(&repository, &state_current, path).await?;
            let new = lookup(&repository, &state_target, path).await?;
            let masks = new.as_ref().is_some_and(|new| new.kind() == Kind::File)
                && !unchanged(old.as_ref(), new.as_ref());
            let deleted = new.is_none() && old.is_some_and(|old| old.kind() == Kind::Directory);
            (masks, masks || deleted)
        };
        if masks {
            under_incoming_file.insert(path);
        }
        prunable.push(prune);
    }

    // Overlay files to remove, and (by lowercase path) the ones that stop being a local
    // change: the removed ones, and those that already hold the incoming content.
    let mut remove: Vec<&RelativePath> = Vec::new();
    let mut settled: HashSet<&str> = HashSet::new();
    for file in &overlay.files {
        let path = file.path.as_str();
        let old = lookup(&repository, &state_current, path).await?;
        let new = lookup(&repository, &state_target, path).await?;
        let masks = file
            .path
            .parent()
            .is_some_and(|parent| under_incoming_file.contains(parent));
        // What the incoming revision does at this path; nothing means the entry stays as it
        // is, edited or not, and so does its tracking.
        let incoming_change = if masks {
            "local file under a path that is a file in the incoming revision"
        } else if !unchanged(old.as_ref(), new.as_ref()) {
            match (old.is_some(), new.is_some()) {
                (true, true) => "modified locally and in the incoming revision",
                (true, false) => "modified locally, deleted in the incoming revision",
                _ => "added locally and in the incoming revision",
            }
        } else if old
            .as_ref()
            .is_some_and(|old| old.kind() == Kind::Directory)
            && subtree_changed(
                &repository,
                &state_current,
                &state_target,
                &file.path,
                options.filter_mode,
            )
            .await?
        {
            // A local file where both revisions have a directory hides that directory: a
            // collision once the incoming revision changes anything inside it.
            "local file replaces a directory the incoming revision changes"
        } else {
            continue;
        };

        let absolute = file.path.to_absolute_path(&root);
        let clean = match old.as_ref() {
            Some(old) => old.held_by(&absolute, &file.metadata).await?,
            None => false,
        };
        if clean {
            // An unmodified copy of what the incoming revision replaces or deletes.
            remove.push(&file.path);
            settled.insert(file.path.as_lowercase_str());
            continue;
        }
        let incoming = match new.as_ref() {
            Some(new) => new.held_by(&absolute, &file.metadata).await?,
            None => false,
        };
        if incoming {
            // Already the incoming content: it stays, and is no longer a local change.
            settled.insert(file.path.as_lowercase_str());
            continue;
        }
        match precedence {
            Precedence::Incoming => {
                remove.push(&file.path);
                settled.insert(file.path.as_lowercase_str());
            }
            // A local file cannot be kept beneath a path that is itself an incoming file.
            Precedence::Local if !masks => {}
            _ => conflicts.push(format!("{path} ({incoming_change})")),
        }
    }

    // Dirty tracking recorded against the old revision: what survives, and whether any lapses.
    let mut tracking = LazyTracking {
        tracked: staged.is_some(),
        edits: Vec::new(),
        deletes: Vec::new(),
    };
    let mut lapsed = false;
    let mut dropped_deletes = Vec::new();
    if let Some(staged) = staged {
        let staged = State::deserialize(repository.clone(), staged)
            .await
            .forward::<SyncError>("Failed to deserialize staged state")?;
        let mut dirty_paths = Vec::new();
        state::collect_dirty_paths(
            staged.clone(),
            repository.clone(),
            ROOT_NODE,
            RelativePath::new(),
            &mut dirty_paths,
        )
        .await
        .forward::<SyncError>("Failed to collect the tracked changes of a lazy workspace")?;

        for path in dirty_paths {
            let node = staged
                .find_node(repository.clone(), path.as_str())
                .await
                .forward::<SyncError>("Failed to load a tracked node")?;
            let on_disk = overlay.holds(root, &path).await?;
            let old = lookup(&repository, &state_current, path.as_str()).await?;

            // A deletion stands unless a file was created again where a file (or nothing) was
            // deleted; that one is an edit of the path.
            let recreated = on_disk == Some(false)
                && old.as_ref().is_none_or(|old| old.kind() != Kind::Directory);
            if node.is_dirty_delete() && !recreated {
                let new = lookup(&repository, &state_target, path.as_str()).await?;
                let (Some(old), Some(new)) = (old, new) else {
                    // Nothing left to delete: the incoming revision deleted it as well.
                    lapsed = true;
                    dropped_deletes.push(path);
                    continue;
                };
                // Re-applying the deletion of a directory deletes whatever the new revision
                // holds beneath it, so the whole subtree has to be unchanged.
                let untouched = if old.kind() == Kind::Directory && new.kind() == Kind::Directory {
                    !subtree_changed(
                        &repository,
                        &state_current,
                        &state_target,
                        &path,
                        options.filter_mode,
                    )
                    .await?
                } else {
                    unchanged(Some(&old), Some(&new))
                };
                if untouched || precedence == Precedence::Local {
                    tracking.deletes.push(path);
                } else if precedence == Precedence::Incoming {
                    lapsed = true;
                    dropped_deletes.push(path);
                } else {
                    conflicts.push(format!(
                        "{path} (deleted locally, changed in the incoming revision)"
                    ));
                }
                continue;
            }

            let survives = match on_disk {
                // Nothing in the overlay backs the change. Absence is not a deletion here.
                None => false,
                // Re-inspecting a tracked directory marks every child the revision has there,
                // and the overlay lacks, as deleted: only safe where no revision has anything.
                Some(true) => {
                    old.is_none()
                        && !path
                            .parent()
                            .is_some_and(|parent| under_incoming_file.contains(parent))
                        && lookup(&repository, &state_target, path.as_str())
                            .await?
                            .is_none()
                }
                Some(false) => !settled.contains(path.as_lowercase_str()),
            };
            if survives {
                tracking.edits.push(path);
            } else {
                lapsed = true;
            }
        }
    }

    Ok(Plan {
        remove,
        prunable,
        tracking,
        lapsed,
        dropped_deletes,
        conflicts,
    })
}

#[cfg(test)]
mod tests {
    // A refused merge has to say which files stand in its way, that nothing was changed, and
    // what to do: the files are in an overlay the user never looks at.
    #[test]
    fn a_refused_merge_names_the_files_and_the_way_out() {
        let conflicts = ["a.bin (modified locally and in the incoming revision)".to_string()];
        let message = super::conflict_refusal(
            &conflicts,
            "the merge",
            "Commit the local changes or discard them, then merge again",
        )
        .to_string();
        assert!(message.contains("conflict with the merge: a.bin"), "{message}");
        assert!(message.contains("Nothing was changed"), "{message}");
        assert!(message.contains("merge again"), "{message}");

        let open = super::open_files_refusal(vec!["b.bin".into(), "a.bin".into()], "with the merge")
            .to_string();
        assert!(
            open.contains("would change with the merge: a.bin, b.bin"),
            "{open}"
        );
        assert!(open.contains("Nothing was changed"), "{open}");
    }
}
