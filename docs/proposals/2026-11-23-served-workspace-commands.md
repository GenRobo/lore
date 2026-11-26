---
lep: 2026-11-23-served-workspace-commands
title: Run repository commands through a live workspace provider
authors:
  - GenRobo Lore contributors
status: Draft
created: 2026-11-23
updated: 2026-11-25
discussion: https://github.com/GenRobo/GRID/issues/3670
---

# Run repository commands through a live workspace provider

## Summary

A developer should be able to read a file, inspect its revision, edit it, and commit it without stopping the process that serves the working tree. Keep one repository owner. Route supported commands to that owner instead of opening a second writable store or returning a cached answer.

## Motivation

[`mount`](../../lore/src/repository.rs) holds the repository write token until unmount. This protects the store, but a second CLI process cannot even report the revision for a commit hook. On both FUSE and ProjFS a clean code-only commit failed, and a dirty commit failed because the hook could not inspect the assets, not because it detected the edit. Ordinary reads through the same mounts succeeded. A test that unmounts before running the hook exercises a different workflow.

## Goals and non-goals

- Report the mounted revision and actual working-tree changes to a separate process, including offline. Do not read every projected file to answer a scan.
- Stage and commit the exact edited bytes. Preserve edits across a refused sync or branch switch and never serve old bytes after a successful revision change.
- Preserve existing exclusive repository access. Do not turn read-only or shared mounts into writable control endpoints.
- Do not change origin deployment, remote authentication, file formats, or the general-purpose service. Do not make a first offline read of an uncached fragment appear to succeed.

## Proposed design

The provider starts a repository-specific local listener after acquiring the existing lock and before announcing readiness. The provider records the endpoint it bound in a file only its user can read, in the repository's metadata directory. The client discovers the endpoint from that record alone: from the canonical metadata location and its OS user, never from its own environment or working directory, and not from an address in the working tree. Peers verify the repository identity and compatible build and protocol in both directions. An old client, old provider, or ambiguous identity receives no new access.

Use typed requests and the existing command implementations and result events. Accept only explicit commands and options whose working-tree and credential semantics the owner can preserve. Start with status (revision-only and scan), stage, commit, and the read-only branch listing a commit workflow uses to check which branch it is recording to. Run each command against the owner's stores; preserve the caller's offline restriction. Never treat an unavailable command as a clean result or replay an interrupted write.

A command and filesystem mutations must have a defined order. Before reading the anchor or hashing an edit, fence writes and reconcile pending notifications. If an external writer is active, an event was lost, or the provider cannot determine filesystem state, refuse the command. Allow hydration reads needed by the command without taking the mutation gate recursively. Flush persistent state and reconcile the provider view before reporting success. On shutdown stop admitting requests, finish or fail active commands, then release the repository lock.

A FUSE mount shuts down when its mountpoint is unmounted in the provider's own mount namespace, whether or not the kernel ends the session then. The kernel keeps a FUSE session for as long as any mount of the filesystem exists. A mount namespace made while the workspace was mounted has one of its own (a container, a sandbox, a systemd service with `PrivateMounts=` or `PrivateTmp=` that happens to start), and where `/` does not propagate unmounts, as in a container and under WSL, unmounting the workspace leaves that one standing; a file left open across a lazy unmount keeps the session the same way. A provider that waited for the kernel would hold the repository lock on a mountpoint that is gone until that other process exits. So the provider watches the mount table of its namespace. Once it holds no mount of the filesystem and the kernel has not ended the session within a second, the provider shuts down as above, and before it releases the lock it lets the kernel callbacks that are answering finish and answers `ENOTCONN` to every later one: the kernel can still send requests for the mount another namespace kept, and none of them reads or changes the repository again.

FUSE must distinguish an absent cold file in its sparse backing directory from a deletion. ProjFS must distinguish an untouched placeholder from local edits and tombstones without opening its payload. Do not admit sync or branch switch until the provider can invalidate old content, preserve edits and deletions, and complete that transition without exposing stale bytes. A refusal is not a passing switch or sync test.

FUSE admits `sync`, `branch switch` and `branch create`. The owner runs the transition an unmounted lazy workspace takes: it materializes nothing, removes overlay copies the incoming revision supersedes, keeps every local edit, addition and deletion the incoming revision does not touch, and fails naming the paths where both sides changed one. Three rules make it safe under a live mount. A file open through the mount (a descriptor or a mapping, for reading or writing) that the transition would change, delete or discard fails it before anything changes, naming the file; other open files stay open. From that check until the mount serves the new revision, an open waits unanswered, so no handle spans two revisions. After the anchors move the provider replaces its projection only once every callback answering from the old one has replied, then tells the kernel to drop the attributes and pages of every inode it was ever given except those proven unchanged by the first rule, and only then reports success. If the projection or the kernel's cache cannot be brought up to date, the command fails and the mount opens nothing more until it is remounted.

`ProjFS` admits the same commands and makes the same decisions, over a different tree: its mountpoint also holds the placeholders it handed out, with or without their content. The owner lists what is on disk with its own projection switched off and asks `PrjGetOnDiskFileState` for each entry. An untouched placeholder at the path it was created for is a cache of the revision and is removed where the incoming one differs (`PrjDeleteFile`), hydrated or not. A file written here is a local file, and so is a placeholder that was renamed; a deletion mark is a local deletion, or is removed where nothing tracks it and it would hide an incoming file. `ProjFS` reports an open after the fact, cannot refuse one, and replaces a file beneath a handle that shares deletion, which then reads the old content. So the owner counts every handle other processes hold, from the open and close notifications, and fails the move on one it would change; and it holds everything it is about to replace with delete access shared only for deletion, which no reader or writer can coexist with, from that check until the entry is gone. A path with nothing on disk is not answered until the mount serves the incoming revision. All of it happens before the anchors move, so a file that cannot be replaced (a mapped view with no handle left) fails the command with the workspace where it was. The revision the placeholders were made for is recorded beside the mount; a mount that finds another one there, after a move cut short or anchors moved while it was not serving, replaces every placeholder before it serves, or does not start. For `stage` and `commit` the owner refuses while a counted handle can write, and reads each file it records with writers excluded. `--read-only` stays refused: `ProjFS` cannot refuse the creation of a file, nor a write to one that already holds local content.

FUSE also admits a merge: `sync` when the local branch has diverged from its remote, `branch merge`, `branch merge resolve` (as the file stands, `mine`, `theirs`), `branch merge unresolve`, `branch merge abort`, and the commit of the merge. A merge takes the workspace to a tree that is in no revision yet. The owner builds that tree, the staged state of the merge, from the trees of the three revisions: a path only the incoming side changed takes that side's node, and a path both sides changed keeps this side's node. Until the merge is committed or aborted the mount projects the staged tree instead of the revision the workspace is at. A file only the incoming side changed reads as that side has it, and none of its content is fetched for the merge. The overlay is reconciled with that tree by the rules of a move: an unmodified copy the merge supersedes is removed, a local change at a path the merge touches, in conflict or not, fails the merge and is named, and every other local edit, addition and deletion stays, tracked, and stays out of the merge commit. Resolving a path to one side stages that side's node and removes what the overlay holds there. The commit records a merged file by its node where the overlay has no file, and by its content where one was written. Starting a merge, aborting it and resolving a path to one side change what the mount serves, so they take the three rules of a move as well. An unmounted lazy workspace runs the same commands against its overlay. Refused, naming the path, because settling them takes a working tree that holds both sides: a change of a linked repository, and a file one side moved or replaced by a directory. `ProjFS` refuses a merge: its provider serves the revision its placeholders were made for and cannot yet serve a staged tree.

A file both sides changed is settled as a full checkout settles it, by the same function, from the same three versions; they are read from the store instead of from files. The first 4 KiB of this side's version decide whether the file is text, as the file in the working tree decides it for a full checkout. A file that is not text is in conflict between two whole files: it reads as this side has it, where this side deleted it there is no file, and nothing more of it is read. A file that is text is merged line by line from the version the two sides share, this side's and the incoming one, each fetched whole. A result with no region in conflict is written to the overlay, where the mount serves it and the commit records it by its content, and the path is not in conflict. A result with regions in conflict is written there too, with both versions of each region between the markers a full checkout writes, and the path is in conflict: the file is edited and resolved as it stands, or resolved to one side, which removes it from the overlay. A version that cannot be read fails the merge with nothing changed, because a merge whose outcome depended on what the local store happens to hold would not be the same merge twice. The merged files are written after everything that can refuse the merge and before the merge is recorded, each complete and flushed before it takes its name, and are taken out again if the merge is then not recorded: a recorded merge without them would commit this side's version. A file the merge rewrites is one a move would change, so it fails the merge while it is open through the mount. An abort removes what the merge wrote and what was written over a path of the merge. Unlike a full checkout, a lazy workspace writes no copy of the versions it merged beside a file in conflict.

Giving up local commits is a move as well, and both providers admit its two commands. `branch reset <revision>` on the branch the workspace is on is a sync to that revision, after which the branch's local head is set to it; it keeps a local change the move does not touch and fails, naming it, on one the move collides with. `--force` is taken with `sync` and with no other command: in a sync it gives the incoming revision precedence over local changes, which the owner applies by the rules of every move (a file that is open and would change or be discarded fails it, named, before anything changes), and with `--reset` every local change goes. Anywhere else `--force` overrides a check the owner would have to make on the caller's word, and stays refused, as an identity or a store override does.

A path names a file of the workspace wherever the caller stands. Through a mount the caller's paths are bound to the owner's working tree before the command is sent. Where nothing serves the mount the working tree of a FUSE workspace is its overlay, in which nobody stands: every command that takes a path there takes it first as one inside the overlay, then as one beneath the recorded mountpoint, then as one beneath the repository directory. One directory is inside another only where its path continues at a component boundary, so `<ws>.repo/a.bin` is not a file of the mountpoint `<ws>`. In a lazy workspace a path given to `branch merge resolve` or `unresolve` that is no path of the workspace, that the merge does not have, or that it left without a conflict fails the command and is named: a command that settled nothing must not exit as one that did.

The owner asks the server on the connection it has had since the mount began, and it answers one command at a time. What a command asks before it transfers anything has 30 s to be answered (`ASK_TIMEOUT` in `lore-revision/src/repository/served.rs`; `LORE_MOUNT_ASK_TIMEOUT_SECS` overrides it, in whole seconds): where a branch is, which branches there are, what a branch name stands for, the state of a revision a reset moves to, and for a push the storage session it transfers in. The question hands its deadline to the transport, as one kernel request of a FUSE mount does (`lore-transport/src/deadline.rs`). The first question asked of a server that is away waits that long for it to come back; each one after it makes a single attempt; both fail as disconnected, with nothing changed, and a server that returns in time answers the question that waited. A server that could not be asked where a branch is is not a server without the branch: a merge and a push fail on it, and so does a branch name only the server could know. Once the server has answered, the command transfers as it does in any checkout. A connection lost in the middle of a transfer is waited for as long as a transfer's reconnect attempts last, and content the command has to read before it can go on is a transfer too: the history of the parent of a commit, the versions of a text file to merge. A merge that cannot read one of those versions fails and changes nothing. Resolving a conflict to one side reads nothing: the file then reads as that side's bytes, which the server gives when it is read. A login that has expired fails the command as not authenticated, and tells its caller that the login has expired and which command renews it; a login that another process renews is picked up without a remount.

## Compatibility

- **Wire format:** The local channel uses bounded, versioned request and event frames. The origin protocol does not change.
- **Client/server protocols:** A local client receives the command's normal events and final result. Incompatible peers fail closed. No remote RPC changes.
- **On-disk format:** No changes to revisions, repository schema, or pin files. Never persist an authoritative clean flag beside the mount.
- **CLI and public API:** Existing command syntax and output stay unchanged. Supported commands can succeed on a live developer mount where lock acquisition previously failed. No C API or SDK change is needed to opt into this behavior.

## Non-functional considerations

- **Concurrency:** Serialize repository commands and fence competing filesystem modifications. An ambiguous command outcome must never become an automatic retry.
- **Memory:** Bound event frames and queues. Retain no file payload solely for the command channel.
- **Statelessness:** The existing provider owns the endpoint for the mount lifetime. No machine-wide daemon or durable command queue.
- **Determinism:** Staging the same edit from a mount must record the same file contents as staging it from a materialized checkout.

## Migration plan

No repository conversion. Restart the mount with a compatible CLI. Rolling back restores the previous lock refusal; committed revisions remain readable.

## Security and privacy

Limit the endpoint to the mounting OS user and its own repository. Authenticate both peers using OS-local mechanisms. Do not trust socket paths from checkout contents, allow arbitrary commands, pass credentials between users, or accept a request to redirect stores or roots. A read-only consumer cannot gain write privileges through IPC. Paths and command events stay local; no new telemetry.

## Risks and assumptions

- **Assumption:** Each provider can establish a reliable write boundary. *Invalidated if:* a writer can change file bytes after inspection but before success without the provider detecting it. Refuse that operation until the provider can guarantee the boundary.
- **Risk:** Scanning hydrates unrelated files. *Mitigation:* inspect placeholder state or sparse backing metadata and measure cold files before and after the hooks.
- **Risk:** A mount shutting down acknowledges an undurable write. *Mitigation:* check completion and disposal ordering and reopen the recorded revision with fresh backing.

## Drawbacks

A caller with a different protocol or build cannot use this path. An open write handle may temporarily prevent a commit. Both are preferable to accepting an unverified revision.

## Alternatives considered

- **Drop and reacquire the repository lock.** Independent live stores can retain different anchors. Lock handoff alone does not reconcile either cache.
- **Return the mounted pin or bypass the dirty guard.** Neither proves whether a working file changed; both can accept the wrong commit.
- **Unmount for every commit.** This interrupts readers, changes the working-tree semantics, and does not exercise the required workflow.

## Unresolved questions

Maintainers must agree on the admitted command set, shared-mount exclusions, version negotiation, and each provider's write fence. Acceptance requires uninterrupted FUSE and ProjFS runs: cold reads, clean commit, correct dirty and wrong-pin refusals without moving the Git ref, add/rename/delete and racing writes, persisted bytes from a fresh projection, and safe sync and branch changes. A green ordinary filesystem read or a passing unmounted commit is insufficient.
