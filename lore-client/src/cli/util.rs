// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::io::BufRead;
use std::io::IsTerminal;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use lore::interface::LoreArray;
use lore::interface::LoreGlobalArgs;
use lore::interface::LoreMaintenanceEventData;
use lore::interface::LorePathIgnoreEventData;
use lore::interface::LoreRevisionSyncProgressEventData;
use lore::interface::LoreString;

use crate::eprintln;
use crate::println;
use crate::styling::CommonStyles;

pub fn get_repository_path(path: Option<String>) -> LoreString {
    if let Some(path) = path {
        path.into()
    } else {
        let current_dir = std::env::current_dir().unwrap_or_default();
        let mut current_path = current_dir.as_path();
        loop {
            // Only an initialized repository counts: the dot directory must carry the
            // repository id file. A bare dot directory (e.g. a virtual mountpoint's `.lore`,
            // which holds only the virtualization instance id) does not stop the walk.
            if has_repository_id(current_path) {
                break current_path.into();
            }
            if let Some(repository_path) = virtual_clone_repository(current_path) {
                break repository_path.as_path().into();
            }
            if let Some(parent_path) = current_path.parent() {
                current_path = parent_path;
            } else {
                break current_dir.as_path().into();
            }
        }
    }
}

fn has_repository_id(path: &Path) -> bool {
    path.join(".urc").join("id").is_file() || path.join(".lore").join("id").is_file()
}

/// The repository of the virtual clone served at `mountpoint`, if there is one.
///
/// On Linux `lore clone --virtual <path>` serves the workspace at `<path>` and keeps the
/// repository beside it at `<path>-repo`, so nothing inside the mountpoint leads back to the
/// repository. The sibling only counts when its recorded mount binding names `mountpoint`: a
/// directory that merely happens to be called `<something>-repo` is never picked up.
fn virtual_clone_repository(mountpoint: &Path) -> Option<PathBuf> {
    let mut name = mountpoint.file_name()?.to_os_string();
    name.push("-repo");
    let repository_path = mountpoint.with_file_name(name);
    if !has_repository_id(&repository_path) {
        return None;
    }
    let serves_mountpoint = |binding: lore_revision::repository::MountBinding| {
        binding.mountpoint == mountpoint
            || std::fs::canonicalize(&binding.mountpoint).is_ok_and(|bound| {
                std::fs::canonicalize(mountpoint).is_ok_and(|path| path == bound)
            })
    };
    [".lore", ".urc"]
        .iter()
        .filter_map(|dot| lore_revision::repository::read_mount_binding(&repository_path.join(dot)))
        .any(serves_mountpoint)
        .then_some(repository_path)
}

/// Compute `target` expressed relative to `base`, inserting `..` components as
/// needed. Returns `None` if a relative path can't be formed (e.g. mismatched
/// path prefixes/roots, such as different Windows drives).
fn diff_paths(target: &Path, base: &Path) -> Option<PathBuf> {
    let mut ta = target.components();
    let mut ba = base.components();

    let mut ta_rest;
    let mut ba_rest;
    loop {
        ta_rest = ta.clone();
        ba_rest = ba.clone();
        match (ta.next(), ba.next()) {
            (Some(Component::Normal(t)), Some(Component::Normal(b))) => {
                if !t.eq_ignore_ascii_case(b) {
                    // Components diverged; rewind both to this point.
                    break;
                }
            }
            (Some(t), Some(b)) => {
                // Root / prefix / cur-dir components must match exactly.
                if t != b {
                    return None;
                }
            }
            // One side exhausted (or both): rewind to the pre-`next()` state.
            _ => break,
        }
    }

    let mut result = PathBuf::new();
    for component in ba_rest {
        match component {
            Component::Normal(_) => result.push(".."),
            Component::CurDir => {}
            // A `..` or root/prefix in the remaining base means we can't form a
            // sane relative path.
            _ => return None,
        }
    }

    for component in ta_rest {
        result.push(component.as_os_str());
    }
    Some(result)
}

/// Build a repo-root-relative path for display, rebased on the current working
/// directory. Falls back to repo-root-relative string on any failure.
pub fn relativize_for_display(repo_root: &Path, cwd: &Path, repo_relative: &str) -> String {
    if repo_relative.is_empty() {
        return String::new();
    }
    let target = repo_root.join(repo_relative);
    match diff_paths(&target, cwd) {
        Some(rel) if rel.as_os_str().is_empty() => ".".to_string(),
        Some(rel) => rel.to_string_lossy().replace('\\', "/"),
        None => repo_relative.to_string(),
    }
}

/// Build a closure that rebases repo-root-relative paths onto the current
/// working directory for display, capturing the repo root and cwd once.
pub fn cwd_relativizer(globals: &LoreGlobalArgs) -> impl Fn(&str) -> String + 'static {
    let repo_root = std::path::absolute(globals.repository_path())
        .unwrap_or_else(|_| PathBuf::from(globals.repository_path()));
    let cwd = std::env::current_dir().unwrap_or_else(|_| repo_root.clone());
    let tree_root = working_tree_root(&repo_root, &cwd);
    move |path: &str| relativize_for_display(&tree_root, &cwd, path)
}

/// Where the workspace's files are for someone standing in `cwd`: the mountpoint the
/// repository's workspace is mounted at when `cwd` is inside it, else the repository
/// directory. From inside a mount, `sub/file` is `sub/file`, not a path back out of the
/// mount and into the repository directory.
fn working_tree_root(repo_root: &Path, cwd: &Path) -> PathBuf {
    [".lore", ".urc"]
        .iter()
        .filter_map(|dot| lore_revision::repository::read_mount_binding(&repo_root.join(dot)))
        .map(|binding| binding.mountpoint)
        .find(|mountpoint| mountpoint != repo_root && cwd.starts_with(mountpoint))
        .unwrap_or_else(|| repo_root.to_path_buf())
}

pub fn read_targets_file(path: &String) -> Vec<String> {
    let targets_file = std::fs::File::open(path).unwrap();
    let reader = std::io::BufReader::new(targets_file);

    reader
        .lines()
        .map(|line| {
            if let Ok(line) = line {
                // TODO(mjansson): If this is a relative path it should be made absolute
                // using the target_file path as the base path
                line
            } else {
                "".to_owned()
            }
        })
        .filter(|path| !path.is_empty())
        .collect()
}

pub fn convert_to_lore_string_vec(paths: &[String]) -> Vec<LoreString> {
    paths.iter().map(LoreString::from).collect()
}

pub fn convert_paths_and_targets(
    paths: &Option<Vec<String>>,
    targets: &Option<String>,
) -> LoreArray<LoreString> {
    let mut converted = vec![];

    if let Some(paths) = paths {
        converted.append(&mut convert_to_lore_string_vec(paths));
    }

    if let Some(targets) = targets {
        converted.append(&mut convert_to_lore_string_vec(&read_targets_file(targets)));
    }

    LoreArray::from_vec(converted)
}

pub fn handle_maintenance_event(event: &LoreMaintenanceEventData) {
    eprintln!(
        "{}Server is in maintenance mode: {}{}",
        CommonStyles::MAINTENANCE,
        event.message,
        anstyle::Reset
    );
}

pub fn handle_path_ignore_event(event: &LorePathIgnoreEventData) {
    println!("Ignoring invalid path: {}", event.path);
}

pub fn format_bytes_to_string(bytes: u64) -> String {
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

pub fn progress_info_display(progress: &LoreRevisionSyncProgressEventData) -> String {
    let bytes_info = if progress.bytes_update_total > 0 {
        format!(
            ", {}/{}",
            format_bytes_to_string(progress.bytes_update),
            format_bytes_to_string(progress.bytes_update_total)
        )
    } else {
        String::new()
    };

    if progress.file_conflict > 0 {
        format!(
            "Syncing {}/{} files{}, {}/{} deleted, {} merged, {} conflicted",
            progress.file_update,
            progress.file_update_total,
            bytes_info,
            progress.file_delete,
            progress.file_delete_total,
            progress.file_automerge,
            progress.file_conflict
        )
    } else if progress.file_automerge > 0 {
        format!(
            "Syncing {}/{} files{}, {}/{} deleted, {} merged",
            progress.file_update,
            progress.file_update_total,
            bytes_info,
            progress.file_delete,
            progress.file_delete_total,
            progress.file_automerge
        )
    } else {
        format!(
            "Syncing {}/{} files{}, {}/{} deleted",
            progress.file_update,
            progress.file_update_total,
            bytes_info,
            progress.file_delete,
            progress.file_delete_total
        )
    }
}

pub fn merge_result_display(progress: &LoreRevisionSyncProgressEventData) -> String {
    format!(
        "Merged files, {} updated, {} deleted, {} merged, {} conflicted",
        progress.file_update, progress.file_delete, progress.file_automerge, progress.file_conflict
    )
}

pub async fn listen_for_termination(timeout: Option<Duration>) -> tokio::io::Result<()> {
    let timeout = timeout.unwrap_or(Duration::from_secs(u64::MAX));

    #[cfg(unix)]
    let (mut ctrl_c, mut sigterm, timeout) = {
        use tokio::signal::unix::SignalKind;
        use tokio::signal::unix::signal;
        (
            signal(SignalKind::interrupt())?,
            signal(SignalKind::terminate())?,
            tokio::time::sleep(timeout),
        )
    };

    #[cfg(unix)]
    tokio::select! {
        _ = ctrl_c.recv() => { println!(); },
        _ = sigterm.recv() => { println!("SIGTERM received"); },
        _ = timeout => {}
    }

    #[cfg(windows)]
    let (mut ctrl_c, timeout) = {
        (
            tokio::signal::windows::ctrl_c()?,
            tokio::time::sleep(timeout),
        )
    };

    #[cfg(windows)]
    tokio::select! {
        _ = ctrl_c.recv() => { println!(); },
        _ = timeout => {}
    }

    Ok(())
}

/// Whether the command may ask the user a question on stdin.
///
/// Prompts are only for a person at a terminal: they are off with `--non-interactive`, with
/// structured (`--json`) output, and whenever stdin is not a terminal. A stdin that is an open
/// pipe nobody writes to never delivers a line or EOF, so a prompt read from it blocks the
/// command forever.
pub fn can_prompt() -> bool {
    let config = crate::config::config();
    !config.non_interactive && !config.json && std::io::stdin().is_terminal()
}

/// Read a line from stdin with proper visual line editing (backspace, etc.).
///
/// Some terminals have `ECHOE` / `ECHOK` disabled, which causes backspace to
/// echo as `^?` instead of visually erasing the character. This function
/// temporarily enables those flags for the duration of the read, then restores
/// the original terminal settings.
///
/// The read blocks until a line or EOF arrives: callers must gate the prompt on
/// [`can_prompt`].
pub fn read_line_with_editing(buf: &mut String) -> std::io::Result<usize> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;

        let fd = std::io::stdin().as_raw_fd();
        let mut original: libc::termios = unsafe { std::mem::zeroed() };
        let got_attrs = unsafe { libc::tcgetattr(fd, &mut original) } == 0;

        if got_attrs {
            let needs_fix =
                (original.c_lflag & libc::ECHOE) == 0 || (original.c_lflag & libc::ECHOK) == 0;

            if needs_fix {
                let mut modified = original;
                modified.c_lflag |= libc::ECHOE | libc::ECHOK;
                unsafe {
                    libc::tcsetattr(fd, libc::TCSANOW, &modified);
                }
                let result = std::io::stdin().read_line(buf);
                unsafe {
                    libc::tcsetattr(fd, libc::TCSANOW, &original);
                }
                return result;
            }
        }

        std::io::stdin().read_line(buf)
    }

    #[cfg(not(unix))]
    {
        std::io::stdin().read_line(buf)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::relativize_for_display;
    use super::virtual_clone_repository;
    use super::working_tree_root;

    fn repository_at(path: &Path, bound_to: Option<&Path>) {
        let dot = path.join(".lore");
        std::fs::create_dir_all(&dot).expect("create dot directory");
        std::fs::write(dot.join("id"), b"id").expect("write id");
        if let Some(mountpoint) = bound_to {
            lore_revision::repository::write_mount_binding(&dot, mountpoint, None)
                .expect("write binding");
        }
    }

    // GRID#3295: from a virtual clone's mountpoint the repository is the sibling
    // `<mountpoint>-repo`, but only when that repository's binding names the mountpoint.
    #[test]
    fn virtual_clone_repository_needs_a_binding_back_to_the_mountpoint() {
        let root = std::env::temp_dir().join(format!(
            "lore-client-discovery-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&root);

        let workspace = root.join("ws");
        std::fs::create_dir_all(&workspace).expect("create mountpoint");
        assert_eq!(
            virtual_clone_repository(&workspace),
            None,
            "no sibling repository"
        );

        repository_at(&root.join("ws-repo"), None);
        assert_eq!(
            virtual_clone_repository(&workspace),
            None,
            "a sibling with no binding is unrelated"
        );

        repository_at(&root.join("ws-repo"), Some(&root.join("elsewhere")));
        assert_eq!(
            virtual_clone_repository(&workspace),
            None,
            "a sibling bound to another mountpoint is unrelated"
        );

        repository_at(&root.join("ws-repo"), Some(&workspace));
        assert_eq!(
            virtual_clone_repository(&workspace),
            Some(root.join("ws-repo"))
        );
        assert_eq!(
            virtual_clone_repository(&workspace.join("nested")),
            None,
            "only the mountpoint itself maps to the sibling; the walk reaches it"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    // GRID#3670: a status run from inside a mounted workspace names its files as they
    // are seen from there.
    #[test]
    fn paths_are_displayed_relative_to_the_mount_the_caller_stands_in() {
        let root = std::env::temp_dir().join(format!(
            "lore-client-display-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let (repository, view) = (root.join("repository"), root.join("view"));
        let display = |cwd: &Path, path: &str| {
            relativize_for_display(&working_tree_root(&repository, cwd), cwd, path)
        };

        repository_at(&repository, None);
        assert_eq!(display(&repository, "sub/a.bin"), "sub/a.bin");

        repository_at(&repository, Some(&view));
        assert_eq!(display(&view, "sub/a.bin"), "sub/a.bin");
        assert_eq!(display(&view.join("sub"), "sub/a.bin"), "a.bin");
        assert_eq!(display(&view.join("sub"), "top.bin"), "../top.bin");
        // From the repository directory, or anywhere else, nothing changes.
        assert_eq!(display(&repository, "sub/a.bin"), "sub/a.bin");
        assert_eq!(
            display(&root.join("elsewhere"), "a.bin"),
            "../repository/a.bin"
        );

        let _ = std::fs::remove_dir_all(&root);
    }
}
