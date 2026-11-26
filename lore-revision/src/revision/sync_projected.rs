// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! Revision transitions for the workspace a `ProjFS` mount serves, run by the process
//! serving it.
//!
//! The decisions are those of a lazy workspace (see [`super::sync_lazy`]): nothing incoming
//! is written, a local change the incoming revision does not touch is kept with its
//! tracking, an unmodified copy of what it replaces is dropped, and a path changed on both
//! sides fails the move before anything is changed. What differs is the tree they are made
//! over. A FUSE overlay holds only what was written; a `ProjFS` mountpoint also holds, as
//! ordinary-looking files, the placeholders the provider handed out, with or without their
//! content. So every entry on disk is classified first:
//!
//! - an untouched placeholder at the path it was created for is a cache of the revision the
//!   workspace is at. Where the incoming revision differs it is removed, hydrated or not, and
//!   the path is projected again;
//! - a file that was written, created or copied here is a local file, as in an overlay. So
//!   is a placeholder that was renamed: it sits at a path the revision does not have, or one
//!   a tracked change covers. Its content may still be the provider's to fetch, under a name
//!   the incoming revision may no longer have, so it is brought to disk before the move;
//! - a deletion leaves a mark on disk that hides the projected entry. One the staged state
//!   tracks is a local deletion like any other; one nothing tracks is taken for a local
//!   deletion too when the revision had the path, and is otherwise removed, or it would hide
//!   what the incoming revision adds there.
//!
//! `ProjFS` tells its provider of an open only after the fact and cannot refuse one, and it
//! replaces a file beneath a handle that allows deletion, which then goes on reading the old
//! content. Two things keep a handle from spanning two revisions. A file or directory that
//! is open, and that the move would change, delete or discard, fails the move, named,
//! before anything is changed. And everything on disk the move replaces is held by the
//! provider, in a way that lets nobody else open it, from that check until it is gone; a
//! path with nothing on disk is not answered until the mount serves the incoming revision.
//!
//! Everything is replaced before the anchors move, so a file that cannot be replaced (a
//! mapping without a handle, a handle older than the mount) fails the command with the
//! workspace still at the revision it was at. [`crate::projfs::serve`] replaces once more
//! what was put on disk in the meantime, after it has switched its projection.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use lore_error_set::prelude::*;

use crate::change::FileAction;
use crate::errors::*;
use crate::filter::FilterMode;
use crate::lore::execution_context;
use crate::lore_info;
use crate::projfs::serve::ALLOW_DIRTY_DATA;
use crate::projfs::serve::ALLOW_DIRTY_METADATA;
use crate::projfs::serve::ALLOW_NONE;
use crate::projfs::serve::ALLOW_READ_ONLY;
use crate::projfs::serve::ALLOW_TOMBSTONE;
use crate::projfs::serve::CAUSE_TOMBSTONE;
use crate::projfs::serve::Changes;
use crate::projfs::serve::FileState;
use crate::projfs::serve::Provider;
use crate::projfs::serve::Removed;
use crate::repository::RepositoryContext;
use crate::repository::RepositoryWriteToken;
use crate::repository::clone::VirtualLayer;
use crate::repository::served;
use crate::revision::sync::SyncError;
use crate::revision::sync::SyncOptions;
use crate::revision::sync_lazy::Kind;
use crate::revision::sync_lazy::LazyTracking;
use crate::revision::sync_lazy::Overlay;
use crate::revision::sync_lazy::OverlayFile;
use crate::revision::sync_lazy::Precedence;
use crate::revision::sync_lazy::conflict_error;
use crate::revision::sync_lazy::git_unavailable;
use crate::revision::sync_lazy::lookup;
use crate::revision::sync_lazy::open_files_error;
use crate::revision::sync_lazy::plan;
use crate::revision::sync_lazy::subtree_changed;
use crate::revision::sync_lazy::unchanged;
use crate::state;
use crate::state::State;
use crate::util::path::RelativePath;
use crate::vfs::core;

/// Staging only validates the future move and writes the files merged as text. Publishing
/// is the actual revision move; its staged anchor must remain intact if that move fails.
#[derive(Clone, Copy)]
pub(crate) enum Operation<'a> {
    Move,
    Stage {
        contested: &'a [RelativePath],
        rewritten: &'a [RelativePath],
    },
    Publish,
}

/// How long a move waits for the files it would replace to be closed. A scanner or an
/// indexer holds a file for a moment; a program that works on it holds it for longer.
const OPEN_FILES_SETTLE: Duration = Duration::from_secs(1);

/// A local file: every change to it, to its timestamps, and a read-only attribute.
const LOCAL_FILE: i32 = ALLOW_DIRTY_METADATA | ALLOW_DIRTY_DATA | ALLOW_READ_ONLY;
/// A placeholder that caches the revision, whatever was done to its timestamps.
const CACHED_FILE: i32 = ALLOW_DIRTY_METADATA | ALLOW_READ_ONLY;
/// A directory, created here or projected, and the deletion marks left in it.
const DIRECTORY: i32 = ALLOW_DIRTY_METADATA | ALLOW_DIRTY_DATA | ALLOW_TOMBSTONE | ALLOW_READ_ONLY;

fn internal(reason: String) -> SyncError {
    SyncError::internal(reason)
}

/// Whether `path`, or a directory above it, is in `set` (lowercase paths).
fn at_or_beneath(set: &HashSet<String>, path: &str) -> bool {
    let mut path = path;
    loop {
        if set.contains(path) {
            return true;
        }
        match path.rsplit_once('/') {
            Some((parent, _)) => path = parent,
            None => return false,
        }
    }
}

/// Whether the two revisions hold something different at a path.
async fn changes(
    repository: &Arc<RepositoryContext>,
    state_current: &Arc<State>,
    state_target: &Arc<State>,
    path: &str,
) -> Result<bool, SyncError> {
    Ok(!unchanged(
        lookup(repository, state_current, path).await?.as_ref(),
        lookup(repository, state_target, path).await?.as_ref(),
    ))
}

/// The paths the staged state tracks a change at, lowercase: for a placeholder there, or
/// beneath a directory there, the name says nothing about what it stands for.
async fn tracked_changes(
    repository: &Arc<RepositoryContext>,
    provider: &Provider,
    staged: Option<crate::lore::Hash>,
) -> Result<HashSet<String>, SyncError> {
    let mut tracked: HashSet<String> = provider
        .unrecorded()
        .into_iter()
        .map(|path| path.to_lowercase())
        .collect();
    if let Some(staged) = staged {
        let staged = State::deserialize(repository.clone(), staged)
            .await
            .forward::<SyncError>("Failed to deserialize staged state")?;
        let mut paths = Vec::new();
        state::collect_dirty_paths(
            staged,
            repository.clone(),
            crate::node::ROOT_NODE,
            RelativePath::new(),
            &mut paths,
        )
        .await
        .forward::<SyncError>("Failed to collect the tracked changes of a mounted workspace")?;
        tracked.extend(paths.iter().map(|path| path.as_lowercase_str().to_owned()));
    }
    Ok(tracked)
}

/// The names a revision has in a directory.
async fn children(
    repository: &Arc<RepositoryContext>,
    state: &Arc<State>,
    directory: &str,
) -> Result<Vec<String>, SyncError> {
    if state.revision().is_zero() {
        return Ok(Vec::new());
    }
    let layer = [VirtualLayer {
        module: repository.clone(),
        module_path: RelativePath::default(),
        layer_path: RelativePath::default(),
        state: state.clone(),
    }];
    Ok(core::try_enumerate(&layer, directory)
        .await
        .forward::<SyncError>("Failed to list a directory of a revision")?
        .into_iter()
        .map(|entry| entry.name)
        .collect())
}

/// What has to be gone from disk is gone, or the move fails where it stands.
fn gone(path: &str, removed: Removed) -> Result<(), SyncError> {
    let reason = match removed {
        Removed::Absent | Removed::Deleted => return Ok(()),
        Removed::Local(cause) => format!("ProjFS will not discard it (cause {cause:#x})"),
        Removed::NotEmpty => "the directory is not empty".to_owned(),
        Removed::Failed(reason) => reason,
    };
    Err(internal(format!(
        "{path} could not be replaced with what the incoming revision has there: {reason}. \
         The workspace stays at the revision it was at; close the programs that use the file \
         and retry"
    )))
}

/// Take the workspace a `ProjFS` mount serves from `state_current` to `state_target`: fail
/// on an open file or a conflict before anything is changed, then remove from disk every
/// entry that would stand for the old revision once the anchors have moved. No incoming
/// content is written. Returns the dirty tracking to re-apply once the anchors have advanced.
pub(crate) async fn transition(
    repository: Arc<RepositoryContext>,
    _token: &RepositoryWriteToken,
    state_current: Arc<State>,
    state_target: Arc<State>,
    options: &SyncOptions,
) -> Result<LazyTracking, SyncError> {
    reconcile(
        repository,
        state_current,
        state_target,
        options,
        Operation::Move,
    )
    .await
}

pub(crate) async fn reconcile(
    repository: Arc<RepositoryContext>,
    state_current: Arc<State>,
    state_target: Arc<State>,
    options: &SyncOptions,
    operation: Operation<'_>,
) -> Result<LazyTracking, SyncError> {
    let (force, dry_run) = {
        let context = execution_context();
        let globals = context.globals();
        (globals.force(), globals.dry_run())
    };
    let serving = served::serving();
    let Some(provider) = serving
        .as_deref()
        .and_then(|provider| provider.projection())
    else {
        return Err(NotSupported {
            operation: "moving a served workspace to another revision without the provider \
                        that serves it"
                .into(),
        }
        .into());
    };
    let root = repository.require_path()?.to_path_buf();
    let filter_mode = options.filter_mode | FilterMode::Ignore;
    // Asked before the move begins: git reads its own files beneath the mountpoint.
    let git = repository.git_presence();
    if git.is_unavailable() {
        return Err(git_unavailable());
    }
    // An automatic merge both stages and commits in one owner command. The second fence
    // is based on the finished commit, including any line merges, not its staged nodes.
    if matches!(operation, Operation::Publish) {
        provider.end_move(Ok(())).map_err(internal)?;
    }
    let (contested, rewritten) = match operation {
        Operation::Stage {
            contested,
            rewritten,
        } => (contested, rewritten),
        _ => (&[][..], &[][..]),
    };

    // From here until the command ends no other process is told what a path the move
    // changes holds: it would be told what the revision being left holds.
    let moving: Changes = {
        let repository = repository.clone();
        let state_current = state_current.clone();
        let state_target = state_target.clone();
        let rewritten: HashSet<String> = rewritten
            .iter()
            .map(|p| p.as_lowercase_str().to_owned())
            .collect();
        Arc::new(move |path: String| {
            if !rewritten.is_empty() && rewritten.contains(&path.to_lowercase()) {
                return Box::pin(async { true });
            }
            let repository = repository.clone();
            let state_current = state_current.clone();
            let state_target = state_target.clone();
            Box::pin(async move {
                changes(&repository, &state_current, &state_target, &path)
                    .await
                    .unwrap_or(true)
            })
        })
    };
    provider
        .begin_move(moving)
        .map_err(|reason| SyncError::from(NotSupported { operation: reason }))?;

    let mut disk = provider.on_disk(filter_mode).await.map_err(internal)?;
    // Every directory comes after its parent.
    disk.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    let on_disk: HashSet<String> = disk.iter().map(|entry| entry.path.to_lowercase()).collect();
    let staged = crate::instance::load_staged_revision(&repository)
        .await
        .forward::<SyncError>("Failed to load the staged anchor")?;
    let tracked = tracked_changes(&repository, provider, staged).await?;

    let mut overlay = Overlay {
        local: Some(HashMap::new()),
        ..Overlay::default()
    };
    // Placeholders that cache the old revision where the incoming one differs.
    let mut cached: Vec<&str> = Vec::new();
    // Placeholders that were renamed, lowercase: their content is fetched under another name.
    let mut displaced: HashSet<String> = HashSet::new();
    // Directories the workspace's filters exclude, lowercase.
    let mut excluded: HashSet<String> = HashSet::new();
    // Directories created here: the projection does not show through them.
    let mut created: Vec<RelativePath> = Vec::new();
    for entry in &disk {
        let path = RelativePath::new_from_initial_path(&entry.path)
            .map_err(|err| internal(format!("{}: {err}", entry.path)))?;
        let outside = path
            .parent()
            .is_some_and(|parent| at_or_beneath(&excluded, &parent.to_lowercase()));
        if entry.directory {
            if outside || repository.filter.excludes(&path, true, filter_mode) {
                excluded.insert(path.as_lowercase_str().to_owned());
                continue;
            }
            if entry.state == FileState::Full {
                if let Some(local) = overlay.local.as_mut() {
                    local.insert(path.as_lowercase_str().to_owned(), true);
                }
                created.push(path.clone());
            }
            overlay.directories.push(path);
            continue;
        }

        let owned = !(outside
            || repository.filter.excludes(&path, false, filter_mode)
            || git.tracks(path.as_str()));
        if entry.state != FileState::Full {
            let old = lookup(&repository, &state_current, path.as_str()).await?;
            let renamed = !old.as_ref().is_some_and(|old| old.kind() == Kind::File)
                || at_or_beneath(&tracked, path.as_lowercase_str());
            if renamed {
                displaced.insert(path.as_lowercase_str().to_owned());
                if !owned {
                    // It stays where it is, and has to stay readable.
                    provider.materialize(&entry.path).map_err(internal)?;
                }
            } else if entry.state == FileState::Placeholder || !owned {
                let new = lookup(&repository, &state_target, path.as_str()).await?;
                if !unchanged(old.as_ref(), new.as_ref()) {
                    cached.push(&entry.path);
                }
                continue;
            }
        }
        if !owned {
            continue;
        }
        let metadata = std::fs::symlink_metadata(path.to_absolute_path(&root))
            .internal_with(|| format!("Failed to inspect the local file {path}"))?;
        if let Some(local) = overlay.local.as_mut() {
            local.insert(path.as_lowercase_str().to_owned(), false);
        }
        overlay.files.push(OverlayFile { path, metadata });
    }

    // A file or directory that is open and that the move would change, delete or discard.
    let discarded: HashSet<&str> = if options.reset {
        overlay
            .files
            .iter()
            .map(|file| file.path.as_lowercase_str())
            .collect()
    } else {
        HashSet::new()
    };
    let deadline = Instant::now() + OPEN_FILES_SETTLE;
    loop {
        let mut blocking = Vec::new();
        for path in provider.open_paths() {
            if discarded.contains(path.to_lowercase().as_str())
                || rewritten
                    .iter()
                    .any(|p| p.as_str().eq_ignore_ascii_case(&path))
                || changes(&repository, &state_current, &state_target, &path).await?
            {
                blocking.push(path);
            }
        }
        if blocking.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            return Err(open_files_error(blocking));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    if options.reset {
        return reset(
            &repository,
            provider,
            &state_current,
            &state_target,
            &overlay,
            &cached,
            &created,
            &on_disk,
            staged.is_some(),
            dry_run,
        )
        .await;
    }

    let precedence = Precedence::of(force, options);
    let mut plan = plan(
        &repository,
        &root,
        &overlay,
        if matches!(operation, Operation::Publish) {
            None
        } else {
            staged
        },
        &state_current,
        &state_target,
        options,
        precedence,
    )
    .await?;
    super::sync_lazy::contest(
        &repository,
        &root,
        &overlay,
        &state_current,
        contested,
        &mut plan,
    )
    .await?;

    // A directory created here hides what the revision has at its path.
    let mut project: Vec<&RelativePath> = Vec::new();
    for directory in &created {
        let old = lookup(&repository, &state_current, directory.as_str()).await?;
        let new = lookup(&repository, &state_target, directory.as_str()).await?;
        if !new.is_some_and(|new| new.kind() == Kind::Directory) {
            continue;
        }
        if !old.is_some_and(|old| old.kind() == Kind::Directory) {
            // The incoming revision adds a directory there: its entries join the local ones.
            project.push(directory);
        } else if subtree_changed(
            &repository,
            &state_current,
            &state_target,
            directory,
            options.filter_mode,
        )
        .await?
        {
            // The revision's directory was deleted and created again. What the incoming
            // revision changes inside it can be neither shown nor called deleted.
            match precedence {
                Precedence::Incoming => project.push(directory),
                Precedence::Local => {}
                Precedence::Neither => plan.conflicts.push(format!(
                    "{directory} (directory replaced locally, changed in the incoming revision)"
                )),
            }
        }
    }

    // Deletion marks at the paths the move changes. One that belongs to a tracked deletion
    // that stands stays; one whose deletion lapses, or that nothing tracks at a path the
    // revision never had, goes; one nothing tracks at a path it had is a local deletion.
    let kept: HashSet<String> = plan
        .tracking
        .deletes()
        .iter()
        .map(|path| path.as_lowercase_str().to_owned())
        .collect();
    let mut marks: Vec<String> = plan
        .dropped_deletes
        .iter()
        .map(|path| path.as_str().to_owned())
        .collect();
    let differences = state::diff_collect(
        repository.clone(),
        state_current.clone(),
        repository.clone(),
        state_target.clone(),
        None,
        FilterMode::empty(),
    )
    .await
    .forward::<SyncError>("Failed to compare the two revisions")?;
    let mut changed: Vec<&RelativePath> = Vec::with_capacity(differences.len());
    for difference in &differences {
        changed.push(&difference.path);
        if difference.action == FileAction::Move
            && let Some(from) = difference.from_path.as_ref()
        {
            changed.push(from);
        }
    }
    for path in changed {
        let lower = path.as_lowercase_str();
        // Nothing is on disk beneath a directory that is not there itself.
        let reachable = path
            .parent()
            .is_none_or(|parent| on_disk.contains(&parent.to_lowercase()));
        if !reachable || on_disk.contains(lower) || at_or_beneath(&kept, lower) {
            continue;
        }
        match provider.remove(path.as_str(), ALLOW_NONE) {
            Removed::Local(cause) if cause & CAUSE_TOMBSTONE != 0 => {}
            // Nothing there, a placeholder made since the listing (gone now), or a file
            // written since: that one is a local change like any other.
            Removed::Absent | Removed::Deleted | Removed::Local(_) | Removed::NotEmpty => continue,
            Removed::Failed(reason) => {
                return Err(internal(format!(
                    "Cannot tell whether {path} was deleted locally: {reason}"
                )));
            }
        }
        let old = lookup(&repository, &state_current, path.as_str()).await?;
        let new = lookup(&repository, &state_target, path.as_str()).await?;
        if old.is_none() || new.is_none() || precedence == Precedence::Incoming {
            marks.push(path.as_str().to_owned());
        } else if precedence == Precedence::Local {
            plan.tracking.track_delete(path.clone());
        } else {
            plan.conflicts.push(format!(
                "{path} (deleted locally, changed in the incoming revision)"
            ));
        }
    }

    if !plan.conflicts.is_empty() {
        return Err(conflict_error(&plan.conflicts));
    }

    if matches!(operation, Operation::Stage { .. }) {
        // No incoming-only file is installed or removed now. A rewritten path is replaced
        // by the text merge. Remove through the provider (never create a tombstone).
        if !dry_run {
            replace_merge_files(provider, rewritten)?;
        }
        return Ok(plan.tracking);
    }
    lore_info!(
        "Mounted workspace: nothing is materialized. Placeholders replaced for revision {2}: \
         {0}; local files it supersedes: {1}; tracked local changes kept: {3}",
        cached.len(),
        plan.remove.len(),
        state_target.revision_number(),
        plan.tracking.kept()
    );
    if dry_run {
        return Ok(LazyTracking::untouched());
    }

    // A renamed placeholder that stays: its content comes to disk while the provider can
    // still fetch it under the name it was created with.
    let removed: HashSet<&str> = plan
        .remove
        .iter()
        .map(|path| path.as_lowercase_str())
        .collect();
    for file in &overlay.files {
        let lower = file.path.as_lowercase_str();
        if displaced.contains(lower) && !removed.contains(lower) {
            provider.materialize(file.path.as_str()).map_err(internal)?;
        }
    }

    // Nobody else opens what is replaced from here on. A file that some process still
    // holds, though the provider was never told (a handle older than the mount), fails the
    // move here, before anything is changed.
    let pruned: Vec<&RelativePath> = overlay
        .directories
        .iter()
        .zip(&plan.prunable)
        .filter_map(|(directory, prune)| prune.then_some(directory))
        .collect();
    let _fence = provider
        .fence(
            cached
                .iter()
                .copied()
                .chain(plan.remove.iter().map(|path| path.as_str()))
                .chain(pruned.iter().map(|path| path.as_str())),
        )
        .map_err(in_use)?;
    provider
        .mark_move(state_current.revision())
        .map_err(internal)?;

    // Tracking of a path that is about to lose its file goes first: a recorded change with
    // no file behind it would read as a deletion, should the move be cut short before the
    // anchors move.
    if plan.lapsed {
        plan.tracking.rewrite(repository.clone()).await?;
    }
    for path in &plan.remove {
        gone(path.as_str(), provider.remove(path.as_str(), LOCAL_FILE))?;
    }
    for path in &cached {
        gone(path, provider.remove(path, CACHED_FILE))?;
    }
    for path in &marks {
        gone(path, provider.remove(path, ALLOW_TOMBSTONE))?;
    }
    for directory in pruned.iter().rev() {
        remove_directory(&repository, provider, &state_target, directory).await?;
    }
    for directory in project {
        provider
            .project_into(directory.as_str())
            .map_err(internal)?;
    }

    Ok(plan.tracking)
}

fn replace_merge_files(provider: &Provider, paths: &[RelativePath]) -> Result<(), SyncError> {
    let _fence = provider
        .fence(paths.iter().map(RelativePath::as_str))
        .map_err(in_use)?;
    for path in paths {
        gone(
            path.as_str(),
            provider.remove(path.as_str(), LOCAL_FILE | ALLOW_TOMBSTONE),
        )?;
    }
    Ok(())
}

pub(super) fn remove_merge_file(path: &RelativePath) -> Result<(), SyncError> {
    let owner = served::serving();
    let provider = owner
        .as_deref()
        .and_then(|p| p.projection())
        .ok_or_else(|| internal("Missing projected workspace provider".into()))?;
    gone(
        path.as_str(),
        provider.remove(path.as_str(), LOCAL_FILE | ALLOW_TOMBSTONE),
    )
}

/// Discard a line merge or hand resolution, revealing the still-current revision. A
/// Windows unlink would leave a tombstone, so use the provider even for a full file.
pub(crate) fn discard_merge_files(paths: &[RelativePath]) -> Result<(), SyncError> {
    let owner = served::serving();
    let provider = owner
        .as_deref()
        .and_then(|p| p.projection())
        .ok_or_else(|| internal("Missing projected workspace provider".into()))?;
    let changed: HashSet<String> = paths
        .iter()
        .map(|p| p.as_lowercase_str().to_owned())
        .collect();
    let blocking = provider
        .open_paths()
        .into_iter()
        .filter(|p| changed.contains(&p.to_lowercase()))
        .collect::<Vec<_>>();
    if !blocking.is_empty() {
        return Err(open_files_error(blocking));
    }
    provider
        .begin_move(Arc::new(move |p| {
            let changed = changed.contains(&p.to_lowercase());
            Box::pin(async move { changed })
        }))
        .map_err(internal)?;
    replace_merge_files(provider, paths)
}

pub(crate) async fn abort(
    repository: &Arc<RepositoryContext>,
    staged: &Arc<State>,
    current: &Arc<State>,
) -> Result<(), SyncError> {
    let root = repository.require_path()?;
    let changes = state::diff_collect(
        repository.clone(),
        current.clone(),
        repository.clone(),
        staged.clone(),
        None,
        FilterMode::Full,
    )
    .await
    .forward::<SyncError>("Failed to list the paths of the merge")?;
    let mut discard = Vec::new();
    for change in changes {
        if !change.flags.is_conflict() && !change.flags.is_conflict_automerged() {
            continue;
        }
        let path = change.path.to_absolute_path(root);
        if crate::projfs::serve::on_disk_state(&path).map_err(internal)?
            == Some(FileState::Placeholder)
        {
            continue;
        }
        // A full, unmodified copy may predate the merge. It is already what abort
        // should show. A tombstone at a conflict path, on the other hand, must go.
        if let Some(original) = lookup(repository, current, change.path.as_str()).await?
            && let Ok(metadata) = std::fs::symlink_metadata(&path)
            && original.held_by(&path, &metadata).await?
        {
            continue;
        }
        discard.push(change.path);
    }
    if !execution_context().globals().dry_run() {
        let mut keep = Vec::new();
        state::collect_dirty_only_paths(
            staged.clone(),
            repository.clone(),
            crate::node::ROOT_NODE,
            RelativePath::new(),
            &mut keep,
        )
        .await
        .forward::<SyncError>("Failed to collect edits outside the merge")?;
        discard_merge_files(&discard)?;
        crate::instance::delete_staged_anchor(repository)
            .await
            .forward::<SyncError>("Failed to discard the staged merge")?;
        if !keep.is_empty() {
            crate::file::dirty::dirty_relative_paths(repository.clone(), keep)
                .await
                .forward::<SyncError>("Failed to restore edits outside the merge")?;
        }
    }
    Ok(())
}

/// A file the move replaces is held by a process the provider was never told of.
fn in_use((path, err): (String, std::io::Error)) -> SyncError {
    const SHARING_VIOLATION: i32 = 32;
    if err.raw_os_error() == Some(SHARING_VIOLATION) {
        open_files_error(vec![path])
    } else {
        internal(format!(
            "{path} would change with the incoming revision and cannot be taken out of use \
             ({err}). Nothing was changed"
        ))
    }
}

/// Remove a directory the incoming revision does not have. One that still holds files the
/// workspace does not own stays, unless the incoming revision has a file at its path: that
/// file could not be shown.
async fn remove_directory(
    repository: &Arc<RepositoryContext>,
    provider: &Provider,
    state_target: &Arc<State>,
    directory: &RelativePath,
) -> Result<(), SyncError> {
    match provider.remove(directory.as_str(), DIRECTORY) {
        Removed::NotEmpty
            if lookup(repository, state_target, directory.as_str())
                .await?
                .is_none() =>
        {
            Ok(())
        }
        removed => gone(directory.as_str(), removed),
    }
}

/// `--reset`: every local file of the workspace, every tracked change and every deletion
/// mark goes, so that the mount shows exactly the target revision.
#[allow(clippy::too_many_arguments)]
async fn reset(
    repository: &Arc<RepositoryContext>,
    provider: &Provider,
    state_current: &Arc<State>,
    state_target: &Arc<State>,
    overlay: &Overlay,
    cached: &[&str],
    created: &[RelativePath],
    on_disk: &HashSet<String>,
    tracked: bool,
    dry_run: bool,
) -> Result<LazyTracking, SyncError> {
    lore_info!(
        "Mounted workspace: reset discards {} local file(s) and all tracked changes; \
         revision {} is projected as committed",
        overlay.files.len(),
        state_target.revision_number()
    );
    if dry_run {
        return Ok(LazyTracking::untouched());
    }

    // Directories the target revision does not have, and deletion marks: of every directory
    // on disk, the names either revision has there that are not on disk themselves.
    let mut pruned: Vec<&RelativePath> = Vec::new();
    let mut marks: Vec<String> = Vec::new();
    let root = RelativePath::new();
    for directory in std::iter::once(&root).chain(&overlay.directories) {
        if !directory.is_empty() {
            let new = lookup(repository, state_target, directory.as_str()).await?;
            if !new.is_some_and(|new| new.kind() == Kind::Directory) {
                pruned.push(directory);
            }
        }
        let mut names = children(repository, state_current, directory.as_str()).await?;
        names.extend(children(repository, state_target, directory.as_str()).await?);
        for name in names {
            let path = directory.push_into_buf(&name).freeze();
            if !on_disk.contains(path.as_lowercase_str()) {
                marks.push(path.as_str().to_owned());
            }
        }
    }
    marks.sort_unstable();
    marks.dedup();

    let _fence = provider
        .fence(
            cached
                .iter()
                .copied()
                .chain(overlay.files.iter().map(|file| file.path.as_str()))
                .chain(pruned.iter().map(|path| path.as_str())),
        )
        .map_err(in_use)?;
    provider
        .mark_move(state_current.revision())
        .map_err(internal)?;

    // Tracking goes first: a recorded change whose file is gone would read as a deletion,
    // should the reset be cut short between the two.
    if tracked {
        crate::instance::delete_staged_anchor(repository)
            .await
            .forward::<SyncError>("Failed to discard the staged anchor")?;
    }
    for file in &overlay.files {
        gone(
            file.path.as_str(),
            provider.remove(file.path.as_str(), LOCAL_FILE),
        )?;
    }
    for path in cached {
        gone(path, provider.remove(path, CACHED_FILE))?;
    }
    for path in &marks {
        match provider.remove(path, ALLOW_TOMBSTONE) {
            // A file the workspace does not own, written since the listing: it stays.
            Removed::Local(_) | Removed::NotEmpty => {}
            removed => gone(path, removed)?,
        }
    }
    for directory in pruned.iter().rev() {
        remove_directory(repository, provider, state_target, directory).await?;
    }
    // A directory created here where the target revision has one shows that one's entries.
    for directory in created {
        if lookup(repository, state_target, directory.as_str())
            .await?
            .is_some_and(|new| new.kind() == Kind::Directory)
            && !pruned
                .iter()
                .any(|pruned| pruned.as_str() == directory.as_str())
        {
            provider
                .project_into(directory.as_str())
                .map_err(internal)?;
        }
    }
    Ok(LazyTracking::untouched())
}
