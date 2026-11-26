// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! What a mount owner accepts from another process: a closed set of commands, each with the
//! options whose meaning the owner can keep, and targets that stay inside the workspace.
use std::any::TypeId;
use std::io;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use lore_revision::interface::LoreArray;
use lore_revision::interface::LoreGlobalArgs;
use lore_revision::interface::LoreMetadataType;
use lore_revision::interface::LoreString;
use lore_revision::repository::served::Fence;
use serde::Deserialize;

use crate::branch::LoreBranchCreateArgs;
use crate::branch::LoreBranchListArgs;
use crate::branch::LoreBranchMergeAbortArgs;
use crate::branch::LoreBranchMergeResolveArgs;
use crate::branch::LoreBranchMergeResolveMineArgs;
use crate::branch::LoreBranchMergeResolveTheirsArgs;
use crate::branch::LoreBranchMergeStartArgs;
use crate::branch::LoreBranchMergeUnresolveArgs;
use crate::branch::LoreBranchMetadataGetArgs;
use crate::branch::LoreBranchMetadataSetArgs;
use crate::branch::LoreBranchPushArgs;
use crate::branch::LoreBranchResetArgs;
use crate::branch::LoreBranchSwitchArgs;
use crate::file::LoreFileStageArgs;
use crate::remote::command::LoreCommand;
use crate::remote::message::MessageToServer;
use crate::repository::LoreRepositoryStatusArgs;
use crate::repository::LoreRepositoryVerifyStateArgs;
use crate::revision::LoreRevisionCommitArgs;
use crate::revision::LoreRevisionHistoryArgs;
use crate::revision::LoreRevisionSyncArgs;

/// Whether a command of this argument type is ever sent to a mount owner. Everything else
/// opens the repository itself, and so fails on the owner's lock while the mount lives.
pub(super) fn routable<T: 'static>() -> bool {
    let id = TypeId::of::<T>();
    id == TypeId::of::<LoreRepositoryStatusArgs>()
        || id == TypeId::of::<LoreFileStageArgs>()
        || id == TypeId::of::<LoreRevisionCommitArgs>()
        || id == TypeId::of::<LoreBranchListArgs>()
        || id == TypeId::of::<LoreRevisionHistoryArgs>()
        || id == TypeId::of::<LoreBranchPushArgs>()
        || id == TypeId::of::<LoreRepositoryVerifyStateArgs>()
        || id == TypeId::of::<LoreBranchMetadataGetArgs>()
        || id == TypeId::of::<LoreBranchMetadataSetArgs>()
        || id == TypeId::of::<LoreBranchCreateArgs>()
        || id == TypeId::of::<LoreBranchSwitchArgs>()
        || id == TypeId::of::<LoreRevisionSyncArgs>()
        || id == TypeId::of::<LoreBranchMergeStartArgs>()
        || id == TypeId::of::<LoreBranchMergeAbortArgs>()
        || id == TypeId::of::<LoreBranchMergeResolveArgs>()
        || id == TypeId::of::<LoreBranchMergeResolveMineArgs>()
        || id == TypeId::of::<LoreBranchMergeResolveTheirsArgs>()
        || id == TypeId::of::<LoreBranchMergeUnresolveArgs>()
        || id == TypeId::of::<LoreBranchResetArgs>()
}

/// The same serde representation as [`MessageToServer`], restricted to the admitted
/// commands: a general service command (raw storage, login, service control) does not
/// deserialize at all.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    globals: LoreGlobalArgs,
    command: Command,
}

#[derive(Deserialize)]
enum Command {
    RepositoryStatus(LoreRepositoryStatusArgs),
    FileStage(LoreFileStageArgs),
    RevisionCommit(LoreRevisionCommitArgs),
    BranchList(LoreBranchListArgs),
    RevisionHistory(LoreRevisionHistoryArgs),
    BranchPush(LoreBranchPushArgs),
    RepositoryVerifyState(LoreRepositoryVerifyStateArgs),
    BranchMetadataGet(LoreBranchMetadataGetArgs),
    BranchMetadataSet(LoreBranchMetadataSetArgs),
    BranchCreate(LoreBranchCreateArgs),
    BranchSwitch(LoreBranchSwitchArgs),
    RevisionSync(LoreRevisionSyncArgs),
    BranchMergeStart(LoreBranchMergeStartArgs),
    BranchMergeAbort(LoreBranchMergeAbortArgs),
    BranchMergeResolve(LoreBranchMergeResolveArgs),
    BranchMergeResolveMine(LoreBranchMergeResolveMineArgs),
    BranchMergeResolveTheirs(LoreBranchMergeResolveTheirsArgs),
    BranchMergeUnresolve(LoreBranchMergeUnresolveArgs),
    BranchReset(LoreBranchResetArgs),
}

/// How a command has to be ordered with the changes made through the mount: `None` when it
/// neither reads nor changes the working tree, the staged state or the workspace's anchors.
/// Listing branches, reading history, pushing committed revisions and reading or writing a
/// branch's metadata touch none of them.
pub(super) fn fence(command: &LoreCommand) -> Option<Fence> {
    match command {
        LoreCommand::BranchList(_)
        | LoreCommand::RevisionHistory(_)
        | LoreCommand::BranchPush(_)
        // Verification reads the owner's stores and the recorded states, no working file.
        | LoreCommand::RepositoryVerifyState(_)
        | LoreCommand::BranchMetadataGet(_)
        | LoreCommand::BranchMetadataSet(_) => None,
        // These move the workspace's anchors and hash no file a writer could still change;
        // the ones that change what the mount serves ask the provider which files are open
        // once they know where they are going. A merge changes what the mount serves
        // without moving the anchors: the mount projects the staged tree of the merge
        // until it is committed or aborted, and a path in conflict changes again when it
        // is resolved to one side.
        // A reset of the branch the workspace is on is a sync to the revision it names.
        LoreCommand::BranchCreate(_)
        | LoreCommand::BranchSwitch(_)
        | LoreCommand::BranchReset(_)
        | LoreCommand::RevisionSync(_)
        | LoreCommand::BranchMergeStart(_)
        | LoreCommand::BranchMergeAbort(_)
        | LoreCommand::BranchMergeResolveMine(_)
        | LoreCommand::BranchMergeResolveTheirs(_) => Some(Fence::Moved),
        _ => Some(Fence::Recorded),
    }
}

/// Refuse the options the owner cannot honour. Run by the client before it sends anything
/// and again by the owner on what it received.
///
/// The owner acts with its own connection and the identity it logged in with. Both peers
/// are the same OS user, so that is the caller's stored login too; an identity named for
/// one call is not something the owner can take on, and is refused.
pub(super) fn check(globals: &LoreGlobalArgs, command: &LoreCommand) -> io::Result<()> {
    if !globals.identity.is_empty()
        || globals.in_memory != 0
        || globals.store_keep_alive != 0
        || globals.store_keep_alive_seconds != 0
    {
        return Err(io::Error::other(
            "identity overrides and store overrides are not supported through a mounted \
             workspace",
        ));
    }
    // `--force` gives the incoming revision precedence over local changes in a sync, which
    // the owner makes by the rules of any move. Elsewhere it overrides a check the owner
    // would have to make for the caller, and is refused.
    if globals.force != 0 && !matches!(command, LoreCommand::RevisionSync(_)) {
        return Err(io::Error::other(
            "--force is not supported through a mounted workspace, except for sync",
        ));
    }
    // `--remote` asks the server instead of the local stores; only the branch listing has
    // such a form here.
    if globals.remote != 0 && !matches!(command, LoreCommand::BranchList(_)) {
        return Err(io::Error::other(
            "--remote is not supported for this command through a mounted workspace",
        ));
    }
    let unsupported = match command {
        LoreCommand::RepositoryStatus(args) => (args.reset != 0).then_some("status --reset"),
        LoreCommand::FileStage(args) => (args.case_change > 2).then_some("this stage option"),
        LoreCommand::RevisionCommit(args) => (!(args.link.is_empty()
            && args.layer.is_empty()
            && args.link_paths.is_empty()
            && args.link_messages.is_empty()
            && args.layer_paths.is_empty()
            && args.layer_messages.is_empty()))
        .then_some("committing links or layers"),
        // A fast-forward merge moves the workspace to the server's revision: a sync.
        LoreCommand::BranchPush(args) => {
            (args.fast_forward_merge != 0).then_some("push with a fast-forward merge")
        }
        // Moving only the anchors would leave the mount serving a revision the repository
        // is no longer at.
        LoreCommand::BranchSwitch(args) => (args.bare != 0).then_some("branch switch --bare"),
        // A served workspace materializes nothing, so there is nothing to select.
        LoreCommand::RevisionSync(args) => (!(args.root_files.is_empty()
            && args.dependency_tags.is_empty()
            && args.dependency_recursive == 0
            && args.dependency_depth_limit == 0))
            .then_some("a dependency-selective sync"),
        // A binary value is a path the owner would read on the caller's word.
        LoreCommand::BranchMetadataSet(args) => args
            .formats
            .as_slice()
            .contains(&LoreMetadataType::Binary)
            .then_some("branch metadata set --binary"),
        // Healing writes a staged state over the one the mount tracks its changes in, and a
        // path is one in the owner's working tree.
        LoreCommand::RepositoryVerifyState(args) => (args.heal != 0 || !args.path.is_empty())
            .then_some("repository verify --heal or --path"),
        // A merge is made on the tree and served by projection, which a linked repository
        // cannot be: its files are realized at its mount path.
        LoreCommand::BranchMergeStart(args) => {
            (!args.link.is_empty()).then_some("merging a linked repository")
        }
        LoreCommand::BranchMergeAbort(args) => {
            (!args.link.is_empty()).then_some("aborting the merge of a linked repository")
        }
        LoreCommand::BranchList(_)
        | LoreCommand::RevisionHistory(_)
        | LoreCommand::BranchMetadataGet(_)
        | LoreCommand::BranchCreate(_)
        | LoreCommand::BranchReset(_)
        | LoreCommand::BranchMergeResolve(_)
        | LoreCommand::BranchMergeResolveMine(_)
        | LoreCommand::BranchMergeResolveTheirs(_)
        | LoreCommand::BranchMergeUnresolve(_) => None,
        _ => Some("this command"),
    };
    match unsupported {
        None => Ok(()),
        Some(what) => Err(io::Error::other(format!(
            "{what} is not supported through a mounted workspace"
        ))),
    }
}

/// What this mount refuses of the commands a mount can answer. A read-only mount refuses
/// every command that records something or moves the workspace: it reports the revision,
/// the workspace state, the branches and the history, and nothing else. A mount whose
/// provider cannot replace what it serves (`transitions` false) refuses the commands that
/// move the workspace to another revision.
pub(super) fn permit(command: &LoreCommand, read_only: bool, transitions: bool) -> io::Result<()> {
    let (mutation, transition) = match command {
        LoreCommand::FileStage(_) => ("stage", false),
        LoreCommand::RevisionCommit(_) => ("commit", false),
        LoreCommand::BranchPush(_) => ("push", false),
        LoreCommand::BranchCreate(_) => ("branch create", false),
        LoreCommand::BranchMetadataSet(_) => ("branch metadata set", false),
        LoreCommand::BranchSwitch(_) => ("branch switch", true),
        LoreCommand::BranchReset(_) => ("branch reset", true),
        LoreCommand::RevisionSync(_) => ("sync", true),
        LoreCommand::BranchMergeStart(_) => ("branch merge", true),
        LoreCommand::BranchMergeAbort(_) => ("branch merge abort", true),
        LoreCommand::BranchMergeResolveMine(_) | LoreCommand::BranchMergeResolveTheirs(_) => {
            ("branch merge resolve", true)
        }
        LoreCommand::BranchMergeResolve(_) => ("branch merge resolve", false),
        LoreCommand::BranchMergeUnresolve(_) => ("branch merge unresolve", false),
        _ => return Ok(()),
    };
    if read_only {
        return Err(io::Error::other(format!(
            "the workspace is mounted read-only: {mutation} is refused through it; remount \
             without --read-only to record changes"
        )));
    }
    if transition && !transitions {
        return Err(io::Error::other(format!(
            "{mutation} is refused through this mount: its provider cannot yet replace the \
             files it has projected while it serves them, so the workspace cannot move to \
             another revision; unmount it first"
        )));
    }
    Ok(())
}

/// The directories a request's paths are resolved against, all normalized.
struct Roots {
    /// The owner's working tree: where the workspace's files are on disk.
    working: PathBuf,
    /// Where the workspace is served; the working tree itself unless the provider keeps
    /// written files in a separate overlay.
    mountpoint: PathBuf,
    /// The repository directory.
    metadata: PathBuf,
}

fn safe_component(name: &std::ffi::OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    if [".urc", ".lore", ".git"]
        .iter()
        .any(|dot| name.eq_ignore_ascii_case(dot))
        || name.contains('\0')
    {
        return false;
    }
    #[cfg(windows)]
    {
        // Alternate data streams, device names and Win32 name aliases must not escape the
        // regular workspace file namespace.
        if name.contains(':') || name.ends_with(['.', ' ']) {
            return false;
        }
        let stem = name.split('.').next().unwrap_or("").to_ascii_uppercase();
        let numbered = |prefix: &str| {
            stem.strip_prefix(prefix).is_some_and(|n| {
                matches!(
                    n,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
        };
        if matches!(
            stem.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
        ) || numbered("COM")
            || numbered("LPT")
        {
            return false;
        }
    }
    true
}

fn normalized(path: &Path) -> io::Result<PathBuf> {
    let text = path
        .to_str()
        .ok_or_else(|| io::Error::other("non-UTF-8 workspace path"))?;
    Ok(PathBuf::from(lore_revision::util::path::clean(
        text.to_owned(),
    )))
}

/// Refuse a path that leaves the working tree through a symbolic link or junction, a
/// dangling one included. Stops at the first missing component: a deleted file is a valid
/// target.
fn check_under(root: &Path, relative: &Path) -> io::Result<()> {
    let mut target = root.to_owned();
    let mut missing = false;
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return Err(io::Error::other("invalid workspace path component"));
        };
        if !safe_component(name) {
            return Err(io::Error::other("reserved workspace path component"));
        }
        target.push(name);
        if missing {
            continue;
        }
        match std::fs::symlink_metadata(&target) {
            Ok(info) if info.is_symlink() => {
                return Err(io::Error::other(
                    "mounted commands do not traverse symbolic links",
                ));
            }
            Ok(_) =>
            {
                #[cfg(windows)]
                if normalized(&std::fs::canonicalize(&target)?)? != target {
                    return Err(io::Error::other("redirected mounted workspace path"));
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => missing = true,
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

/// Rewrite each path the caller named to the file it means in the owner's working tree.
///
/// A path is taken as the caller's shell would take it — relative to the caller's working
/// directory — and must then lie in the workspace as the caller sees it: under the
/// mountpoint, or under the repository directory when the caller ran the command from
/// there (its files are the mount's). `stage` also takes a relative path from any other
/// directory as workspace-relative, whether or not a file is there: a file deleted or
/// renamed away through the mount is staged by the name it had.
fn bind_targets(
    paths: &mut LoreArray<LoreString>,
    roots: &Roots,
    cwd: &Path,
    stage: bool,
) -> io::Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let mut bound = Vec::with_capacity(paths.len());
    for path in paths.as_slice() {
        let text = path.as_str();
        if text.is_empty() || text == "." {
            bound.push(LoreString::from("."));
            continue;
        }
        let input = normalized(Path::new(text))?;
        let target = normalized(&cwd.join(&input))?;
        let relative = if let Ok(relative) = target.strip_prefix(&roots.mountpoint) {
            relative
        } else if let Ok(relative) = target.strip_prefix(&roots.working) {
            relative
        } else if !input.is_absolute()
            && let Ok(relative) = target.strip_prefix(&roots.metadata)
        {
            relative
        } else if stage && !input.is_absolute() {
            input.as_path()
        } else {
            return Err(io::Error::other(format!(
                "{text} is outside the mounted workspace"
            )));
        };
        check_under(&roots.working, relative)?;
        bound.push(LoreString::from_path(roots.working.join(relative)));
    }
    *paths = LoreArray::from_vec(bound);
    Ok(())
}

impl Request {
    /// Validate a request against the owner's own identity and bind it to the owner's
    /// working tree. `metadata` is the canonical repository directory the owner serves,
    /// `working_root` its working tree and `mountpoint` where the workspace is served.
    pub(super) fn prepare(
        self,
        metadata: &Path,
        working_root: &Path,
        mountpoint: &Path,
    ) -> io::Result<MessageToServer> {
        let mut globals = self.globals;
        // Compare the claimed path to the identity the owner is already bound to. In
        // particular, never open or canonicalize a path the peer supplied.
        if Path::new(globals.repository_path()) != metadata {
            return Err(io::Error::other("mounted workspace repository mismatch"));
        }
        let mut command = match self.command {
            Command::RepositoryStatus(args) => LoreCommand::RepositoryStatus(args),
            Command::FileStage(args) => LoreCommand::FileStage(args),
            Command::RevisionCommit(args) => LoreCommand::RevisionCommit(args),
            Command::BranchList(args) => LoreCommand::BranchList(args),
            Command::RevisionHistory(args) => LoreCommand::RevisionHistory(args),
            Command::BranchPush(args) => LoreCommand::BranchPush(args),
            Command::RepositoryVerifyState(args) => LoreCommand::RepositoryVerifyState(args),
            Command::BranchMetadataGet(args) => LoreCommand::BranchMetadataGet(args),
            Command::BranchMetadataSet(args) => LoreCommand::BranchMetadataSet(args),
            Command::BranchCreate(args) => LoreCommand::BranchCreate(args),
            Command::BranchSwitch(args) => LoreCommand::BranchSwitch(args),
            Command::RevisionSync(args) => LoreCommand::RevisionSync(args),
            Command::BranchMergeStart(args) => LoreCommand::BranchMergeStart(args),
            Command::BranchMergeAbort(args) => LoreCommand::BranchMergeAbort(args),
            Command::BranchMergeResolve(args) => LoreCommand::BranchMergeResolve(args),
            Command::BranchMergeResolveMine(args) => LoreCommand::BranchMergeResolveMine(args),
            Command::BranchMergeResolveTheirs(args) => LoreCommand::BranchMergeResolveTheirs(args),
            Command::BranchMergeUnresolve(args) => LoreCommand::BranchMergeUnresolve(args),
            Command::BranchReset(args) => LoreCommand::BranchReset(args),
        };
        check(&globals, &command)?;
        let cwd = normalized(Path::new(globals.working_directory().unwrap_or("")))?;
        if !cwd.is_absolute() {
            return Err(io::Error::other(
                "mounted request requires an absolute caller working directory",
            ));
        }
        let roots = Roots {
            working: normalized(working_root)?,
            mountpoint: normalized(mountpoint)?,
            metadata: normalized(metadata)?,
        };
        match &mut command {
            LoreCommand::RepositoryStatus(args) => {
                bind_targets(&mut args.paths, &roots, &cwd, false)?;
            }
            LoreCommand::FileStage(args) => bind_targets(&mut args.paths, &roots, &cwd, true)?,
            LoreCommand::BranchMergeResolve(args) => {
                bind_targets(&mut args.paths, &roots, &cwd, false)?;
            }
            LoreCommand::BranchMergeResolveMine(args) => {
                bind_targets(&mut args.paths, &roots, &cwd, false)?;
            }
            LoreCommand::BranchMergeResolveTheirs(args) => {
                bind_targets(&mut args.paths, &roots, &cwd, false)?;
            }
            LoreCommand::BranchMergeUnresolve(args) => {
                bind_targets(&mut args.paths, &roots, &cwd, false)?;
            }
            _ => (),
        }
        // Every target is bound. Whatever else the command resolves is relative to the
        // owner's working tree, never to the owner process's own working directory.
        globals.working_directory = LoreString::from_path(roots.working);
        Ok(MessageToServer { globals, command })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file::LoreFileUnstageArgs;

    struct Fixture {
        _dir: tempfile::TempDir,
        metadata: PathBuf,
        working: PathBuf,
        mountpoint: PathBuf,
        elsewhere: PathBuf,
    }

    /// A FUSE-shaped layout: the repository, the mountpoint and the overlay holding the
    /// written files are three different directories. `edit.bin` and `sub/new.bin` were
    /// written; `cold.bin` was not, so the overlay has no such file.
    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().expect("tempdir");
        let base = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
        let fixture = Fixture {
            metadata: base.join("repository"),
            working: base.join("overlay"),
            mountpoint: base.join("view"),
            elsewhere: base.join("elsewhere"),
            _dir: dir,
        };
        for directory in [
            &fixture.metadata,
            &fixture.mountpoint,
            &fixture.elsewhere,
            &fixture.owned("sub"),
        ] {
            std::fs::create_dir_all(directory).expect("create directory");
        }
        std::fs::write(fixture.owned("edit.bin"), b"edit").expect("write");
        std::fs::write(fixture.owned("sub/new.bin"), b"new").expect("write");
        fixture
    }

    impl Fixture {
        /// A path in the owner's working tree, spelled as a bound request spells it. The
        /// directories themselves are handed to the owner as the operating system reports
        /// them, which on Windows is the verbatim form (`\\?\C:\...`) no command takes.
        fn owned(&self, relative: &str) -> PathBuf {
            let root = normalized(&self.working).expect("working tree path");
            if relative.is_empty() {
                root
            } else {
                normalized(&root.join(relative)).expect("workspace path")
            }
        }
    }

    fn request(fixture: &Fixture, cwd: &Path, command: LoreCommand) -> io::Result<LoreCommand> {
        let message = MessageToServer {
            globals: LoreGlobalArgs {
                repository_path: LoreString::from_path(fixture.metadata.clone()),
                working_directory: LoreString::from_path(cwd),
                ..Default::default()
            },
            command,
        };
        let frame = serde_json::to_vec(&message).expect("encode");
        let request: Request = serde_json::from_slice(&frame)?;
        let prepared = request.prepare(&fixture.metadata, &fixture.working, &fixture.mountpoint)?;
        assert_eq!(
            prepared.globals.working_directory().map(PathBuf::from),
            Some(fixture.owned("")),
            "the command must resolve against the owner's working tree"
        );
        Ok(prepared.command)
    }

    fn stage(paths: &[&str]) -> LoreCommand {
        LoreCommand::FileStage(LoreFileStageArgs {
            paths: LoreArray::from_vec(paths.iter().map(|path| LoreString::from(*path)).collect()),
            case_change: 0,
            scan: 0,
        })
    }

    fn status(paths: &[&str]) -> LoreCommand {
        LoreCommand::RepositoryStatus(LoreRepositoryStatusArgs {
            staged: 1,
            scan: 1,
            check_dirty: 0,
            reset: 0,
            sync_point: 0,
            revision_only: 0,
            count: 0,
            paths: LoreArray::from_vec(paths.iter().map(|path| LoreString::from(*path)).collect()),
        })
    }

    fn switch(bare: u8) -> LoreCommand {
        LoreCommand::BranchSwitch(LoreBranchSwitchArgs {
            branch: LoreString::from("other"),
            revision: LoreString::default(),
            reset: 0,
            bare,
        })
    }

    fn sync(root_files: &[&str]) -> LoreCommand {
        LoreCommand::RevisionSync(LoreRevisionSyncArgs {
            root_files: LoreArray::from_vec(
                root_files
                    .iter()
                    .map(|path| LoreString::from(*path))
                    .collect(),
            ),
            ..Default::default()
        })
    }

    fn paths(paths: &[&str]) -> LoreArray<LoreString> {
        LoreArray::from_vec(paths.iter().map(|path| LoreString::from(*path)).collect())
    }

    fn merge_start(link: &str) -> LoreCommand {
        LoreCommand::BranchMergeStart(LoreBranchMergeStartArgs {
            branch: LoreString::from("feature"),
            message: LoreString::default(),
            no_commit: 0,
            link: LoreString::from(link),
            ignore_links: 0,
        })
    }

    fn merge_abort(link: &str) -> LoreCommand {
        LoreCommand::BranchMergeAbort(LoreBranchMergeAbortArgs {
            link: LoreString::from(link),
            ignore_links: 0,
        })
    }

    fn resolve_to(theirs: bool, targets: &[&str]) -> LoreCommand {
        if theirs {
            LoreCommand::BranchMergeResolveTheirs(LoreBranchMergeResolveTheirsArgs {
                paths: paths(targets),
            })
        } else {
            LoreCommand::BranchMergeResolveMine(LoreBranchMergeResolveMineArgs {
                paths: paths(targets),
            })
        }
    }

    fn bound(command: io::Result<LoreCommand>) -> Vec<PathBuf> {
        match command.expect("request accepted") {
            LoreCommand::FileStage(args) => args.paths,
            LoreCommand::RepositoryStatus(args) => args.paths,
            _ => panic!("unexpected command"),
        }
        .as_slice()
        .iter()
        .map(|path| PathBuf::from(path.as_str()))
        .collect()
    }

    fn refusal(command: io::Result<LoreCommand>) -> String {
        match command {
            Ok(_) => panic!("request must be refused"),
            Err(err) => err.to_string(),
        }
    }

    #[test]
    fn a_path_named_from_the_mountpoint_binds_to_the_owners_working_tree() {
        let fixture = fixture();
        let sub = fixture.mountpoint.join("sub");
        std::fs::create_dir_all(&sub).expect("create directory");

        assert_eq!(
            bound(request(&fixture, &sub, stage(&["new.bin", "../edit.bin"]))),
            [fixture.owned("sub/new.bin"), fixture.owned("edit.bin")]
        );
        let absolute = fixture.mountpoint.join("edit.bin");
        assert_eq!(
            bound(request(
                &fixture,
                &fixture.elsewhere,
                status(&[absolute.to_str().expect("utf-8")])
            )),
            [fixture.owned("edit.bin")]
        );
        // A file nobody wrote is not in the overlay; it is still a workspace path.
        assert_eq!(
            bound(request(&fixture, &fixture.mountpoint, stage(&["cold.bin"]))),
            [fixture.owned("cold.bin")]
        );
    }

    #[test]
    fn a_path_named_from_the_repository_directory_binds_to_its_mounted_counterpart() {
        let fixture = fixture();
        assert_eq!(
            bound(request(
                &fixture,
                &fixture.metadata,
                stage(&["sub/new.bin", "."])
            )),
            [fixture.owned("sub/new.bin"), PathBuf::from(".")]
        );
    }

    #[test]
    fn stage_from_elsewhere_takes_a_relative_path_as_workspace_relative() {
        let fixture = fixture();
        // A file that is there, and one that is not: deleted through the mount, perhaps.
        assert_eq!(
            bound(request(
                &fixture,
                &fixture.elsewhere,
                stage(&["edit.bin", "sub/gone.bin"])
            )),
            [fixture.owned("edit.bin"), fixture.owned("sub/gone.bin")]
        );
        // Status has no such convenience: its path must lie in the workspace.
        assert!(
            refusal(request(&fixture, &fixture.elsewhere, status(&["edit.bin"])))
                .contains("outside the mounted workspace")
        );
    }

    #[test]
    fn a_read_only_mount_permits_reports_and_refuses_records() {
        let history = LoreCommand::RevisionHistory(LoreRevisionHistoryArgs::default());
        let list = LoreCommand::BranchList(LoreBranchListArgs { archived: 0 });
        for command in [status(&[]), history, list] {
            assert!(permit(&command, true, false).is_ok());
        }
        let push = LoreCommand::BranchPush(LoreBranchPushArgs {
            branch: LoreString::from("main"),
            fast_forward_merge: 0,
        });
        let create = LoreCommand::BranchCreate(LoreBranchCreateArgs {
            branch: LoreString::from("other"),
            category: LoreString::default(),
            id: LoreString::default(),
        });
        for (command, name) in [
            (stage(&["edit.bin"]), "stage"),
            (push, "push"),
            (create, "branch create"),
            (switch(0), "branch switch"),
            (sync(&[]), "sync"),
        ] {
            assert!(permit(&command, false, true).is_ok());
            let refusal = permit(&command, true, true)
                .expect_err("read-only")
                .to_string();
            assert!(refusal.contains("mounted read-only"), "{refusal}");
            assert!(refusal.contains(name), "{refusal}");
        }
    }

    #[test]
    fn a_mount_that_cannot_replace_what_it_serves_refuses_to_move() {
        let reset = LoreCommand::BranchReset(LoreBranchResetArgs {
            revision: LoreString::from("latest"),
            branch: LoreString::default(),
        });
        for (command, name) in [
            (switch(0), "branch switch"),
            (sync(&[]), "sync"),
            (reset, "branch reset"),
        ] {
            assert_eq!(fence(&command), Some(Fence::Moved));
            assert!(permit(&command, false, true).is_ok());
            let refusal = permit(&command, false, false)
                .expect_err("no transitions")
                .to_string();
            assert!(refusal.contains(name), "{refusal}");
            assert!(refusal.contains("unmount it first"), "{refusal}");
        }
        // Everything that leaves the served revision alone is unaffected.
        assert!(permit(&stage(&["edit.bin"]), false, false).is_ok());
    }

    // A merge, its abort and a resolution to one side change what the mount serves, as a
    // move to another revision does; marking a file resolved or unresolved only records.
    #[test]
    fn a_merge_is_admitted_as_a_move_and_its_paths_are_bound() {
        let fixture = fixture();
        let cwd = &fixture.metadata;
        let moves = [
            (merge_start(""), "branch merge"),
            (merge_abort(""), "branch merge abort"),
            (resolve_to(true, &["edit.bin"]), "branch merge resolve"),
            (resolve_to(false, &["edit.bin"]), "branch merge resolve"),
        ];
        for (command, name) in moves {
            assert_eq!(fence(&command), Some(Fence::Moved), "{name}");
            assert!(permit(&command, false, true).is_ok(), "{name}");
            for (read_only, transitions, reason) in [
                (true, true, "mounted read-only"),
                (false, false, "unmount it first"),
            ] {
                let refusal = permit(&command, read_only, transitions)
                    .expect_err(reason)
                    .to_string();
                assert!(refusal.contains(name), "{refusal}");
                assert!(refusal.contains(reason), "{refusal}");
            }
            assert!(request(&fixture, cwd, command).is_ok(), "{name}");
        }
        let marks = [
            LoreCommand::BranchMergeResolve(LoreBranchMergeResolveArgs {
                paths: paths(&["edit.bin"]),
            }),
            LoreCommand::BranchMergeUnresolve(LoreBranchMergeUnresolveArgs {
                paths: paths(&["edit.bin"]),
            }),
        ];
        for command in marks {
            assert_eq!(fence(&command), Some(Fence::Recorded));
            assert!(permit(&command, false, false).is_ok());
            assert!(
                permit(&command, true, true)
                    .expect_err("read-only")
                    .to_string()
                    .contains("mounted read-only")
            );
            assert!(request(&fixture, cwd, command).is_ok());
        }

        // A path is the caller's, and means the file in the owner's working tree.
        let sub = fixture.mountpoint.join("sub");
        std::fs::create_dir_all(&sub).expect("create directory");
        for theirs in [true, false] {
            let bound = request(
                &fixture,
                &sub,
                resolve_to(theirs, &["new.bin", "../edit.bin"]),
            );
            let bound = match bound.expect("request accepted") {
                LoreCommand::BranchMergeResolveTheirs(args) => args.paths,
                LoreCommand::BranchMergeResolveMine(args) => args.paths,
                _ => panic!("unexpected command"),
            };
            assert_eq!(
                bound
                    .as_slice()
                    .iter()
                    .map(|path| PathBuf::from(path.as_str()))
                    .collect::<Vec<_>>(),
                [fixture.owned("sub/new.bin"), fixture.owned("edit.bin")]
            );
        }
        assert!(
            refusal(request(
                &fixture,
                &fixture.elsewhere,
                resolve_to(true, &["edit.bin"])
            ))
            .contains("outside the mounted workspace")
        );

        // A linked repository is merged by realizing its files, which a mount does not do.
        assert!(refusal(request(&fixture, cwd, merge_start("linked"))).contains("linked"));
        assert!(refusal(request(&fixture, cwd, merge_abort("linked"))).contains("linked"));
    }

    #[test]
    fn a_path_cannot_leave_the_workspace() {
        let fixture = fixture();
        let outside = fixture.elsewhere.join("secret");
        std::fs::write(&outside, b"secret").expect("write");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&fixture.elsewhere, fixture.owned("link")).expect("symlink");

        for (cwd, path) in [
            (&fixture.metadata, outside.to_str().expect("utf-8")),
            (&fixture.metadata, "../elsewhere/secret"),
            (&fixture.elsewhere, "../elsewhere/secret"),
            (&fixture.mountpoint, ".lore/id"),
            (&fixture.mountpoint, "sub/.git/config"),
            #[cfg(unix)]
            (&fixture.mountpoint, "link/secret"),
        ] {
            let reason = refusal(request(&fixture, cwd, stage(&[path])));
            assert!(
                reason.contains("workspace") || reason.contains("symbolic"),
                "{path} from {}: {reason}",
                cwd.display()
            );
        }
    }

    #[test]
    fn only_the_admitted_commands_and_options_are_accepted() {
        let fixture = fixture();
        let cwd = &fixture.metadata;

        let commit = |link: &str| {
            LoreCommand::RevisionCommit(LoreRevisionCommitArgs {
                message: LoreString::from("message"),
                link: LoreString::from(link),
                link_paths: LoreArray::default(),
                link_messages: LoreArray::default(),
                layer: LoreString::default(),
                layer_paths: LoreArray::default(),
                layer_messages: LoreArray::default(),
                stats: 0,
            })
        };
        assert!(request(&fixture, cwd, commit("")).is_ok());
        assert!(
            request(
                &fixture,
                cwd,
                LoreCommand::BranchList(LoreBranchListArgs { archived: 0 })
            )
            .is_ok()
        );
        assert!(refusal(request(&fixture, cwd, commit("all"))).contains("not supported"));

        // Reading history and pushing committed revisions touch no working tree. A push
        // that may fast-forward the workspace to the server's revision is a sync.
        let history = LoreCommand::RevisionHistory(LoreRevisionHistoryArgs::default());
        assert_eq!(fence(&history), None);
        assert!(request(&fixture, cwd, history).is_ok());
        let push = |fast_forward_merge| {
            LoreCommand::BranchPush(LoreBranchPushArgs {
                branch: LoreString::from("main"),
                fast_forward_merge,
            })
        };
        assert_eq!(fence(&push(0)), None);
        assert!(request(&fixture, cwd, push(0)).is_ok());
        assert!(refusal(request(&fixture, cwd, push(1))).contains("fast-forward merge"));
        assert_eq!(fence(&status(&[])), Some(Fence::Recorded));
        assert_eq!(fence(&commit("")), Some(Fence::Recorded));

        // Moving to another branch or revision is admitted in the forms that move what the
        // mount serves along with the anchors.
        assert!(request(&fixture, cwd, switch(0)).is_ok());
        assert!(refusal(request(&fixture, cwd, switch(1))).contains("--bare"));
        assert!(request(&fixture, cwd, sync(&[])).is_ok());
        assert!(refusal(request(&fixture, cwd, sync(&["a.uasset"]))).contains("selective"));

        // A reset of the branch moves the workspace as a sync does, and is admitted like
        // one. `--force` is taken with a sync and with nothing else: there it is the
        // precedence of the incoming revision, which the owner applies by its own rules.
        let reset = || {
            LoreCommand::BranchReset(LoreBranchResetArgs {
                revision: LoreString::from("latest"),
                branch: LoreString::default(),
            })
        };
        assert!(request(&fixture, cwd, reset()).is_ok());
        assert!(
            permit(&reset(), true, true)
                .expect_err("read-only")
                .to_string()
                .contains("branch reset")
        );
        let forced = LoreGlobalArgs {
            force: 1,
            ..Default::default()
        };
        assert!(check(&forced, &sync(&[])).is_ok());
        for command in [reset(), switch(0), commit(""), status(&[])] {
            let refusal = check(&forced, &command).expect_err("--force").to_string();
            assert!(refusal.contains("--force is not supported"), "{refusal}");
        }

        // Verifying reads the owner's stores; healing would write, and is not admitted.
        let verify = |heal| {
            LoreCommand::RepositoryVerifyState(LoreRepositoryVerifyStateArgs {
                path: LoreString::default(),
                heal,
            })
        };
        assert_eq!(fence(&verify(0)), None);
        assert!(request(&fixture, cwd, verify(0)).is_ok());
        assert!(permit(&verify(0), true, false).is_ok());
        assert!(refusal(request(&fixture, cwd, verify(1))).contains("--heal"));

        // A branch's metadata is not in the working tree. A value is taken as given, not
        // read from a file the caller names.
        let metadata = |format| {
            LoreCommand::BranchMetadataSet(LoreBranchMetadataSetArgs {
                branch: LoreString::default(),
                keys: LoreArray::from_vec(vec![LoreString::from("git-branch")]),
                values: LoreArray::from_vec(vec![LoreString::from("feature")]),
                formats: LoreArray::from_vec(vec![format]),
            })
        };
        assert_eq!(fence(&metadata(LoreMetadataType::String)), None);
        assert!(request(&fixture, cwd, metadata(LoreMetadataType::String)).is_ok());
        assert!(
            refusal(request(&fixture, cwd, metadata(LoreMetadataType::Binary)))
                .contains("--binary")
        );
        assert!(
            permit(&metadata(LoreMetadataType::String), true, true)
                .expect_err("read-only")
                .to_string()
                .contains("branch metadata set")
        );

        let mut reset = status(&[]);
        if let LoreCommand::RepositoryStatus(args) = &mut reset {
            args.reset = 1;
        }
        assert!(refusal(request(&fixture, cwd, reset)).contains("not supported"));

        // A command outside the admitted set does not even parse as a request.
        let unstage = LoreCommand::FileUnstage(LoreFileUnstageArgs {
            paths: LoreArray::default(),
        });
        assert!(request(&fixture, cwd, unstage).is_err());
    }

    #[test]
    fn a_request_cannot_redirect_the_owner() {
        let fixture = fixture();
        let message = |globals: LoreGlobalArgs| {
            let frame = serde_json::to_vec(&MessageToServer {
                globals,
                command: status(&[]),
            })
            .expect("encode");
            serde_json::from_slice::<Request>(&frame)
                .and_then(|request| {
                    request
                        .prepare(&fixture.metadata, &fixture.working, &fixture.mountpoint)
                        .map_err(serde::de::Error::custom)
                })
                .map(|_| ())
                .map_err(|err| err.to_string())
        };
        let globals = || LoreGlobalArgs {
            repository_path: LoreString::from_path(fixture.metadata.clone()),
            working_directory: LoreString::from_path(fixture.metadata.clone()),
            ..Default::default()
        };
        assert_eq!(message(globals()), Ok(()));

        let mut other_repository = globals();
        other_repository.repository_path = LoreString::from_path(fixture.elsewhere.clone());
        assert!(
            message(other_repository)
                .expect_err("another repository")
                .contains("repository mismatch")
        );

        for change in [
            (|globals: &mut LoreGlobalArgs| globals.force = 1) as fn(&mut LoreGlobalArgs),
            |globals| globals.in_memory = 1,
            |globals| globals.remote = 1,
            |globals| globals.identity = LoreString::from("someone-else"),
            |globals| globals.store_keep_alive = 1,
        ] {
            let mut globals = globals();
            change(&mut globals);
            assert!(
                message(globals)
                    .expect_err("override")
                    .contains("not supported")
            );
        }

        let mut relative = globals();
        relative.working_directory = LoreString::from("relative/cwd");
        assert!(
            message(relative)
                .expect_err("relative cwd")
                .contains("absolute")
        );
    }
}
