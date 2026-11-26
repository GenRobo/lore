// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![cfg(target_os = "linux")]
// The CLI's own output macros are the CLI's; a test says on stderr why it was skipped.
#![allow(clippy::disallowed_macros)]

//! The CLI when the operating system refuses it threads: it answers, or it says at once
//! that it cannot start. It never waits.
//!
//! A machine reaches its thread limit when enough processes start together, each with a
//! worker and a compute thread per processor; a control group's `pids.max` is a few
//! thousand threads on some hosts. Here the limit is on the one process under test, in a
//! user namespace of its own: `RLIMIT_NPROC` then counts the threads of that namespace
//! alone, so every limit from one thread up is tried exactly, whatever else the machine
//! runs. Skipped where this user cannot make a user namespace, where `prlimit` is missing,
//! or where the kernel counts the limit across namespaces (before Linux 5.14).

use std::fs;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

const LORE: &str = env!("CARGO_BIN_EXE_lore");
const STARTUP: &str = "Lore cannot start";
/// How long the CLI may take to answer or to give up. It takes a moment either way; the
/// bound is for a machine busy with other tests.
const ANSWERS_WITHIN: Duration = Duration::from_secs(30);

/// The CLI, isolated from the developer's own configuration, with no server to reach.
fn lore(base: &Path) -> Command {
    let mut command = Command::new(LORE);
    isolate(&mut command, base);
    command
}

fn isolate(command: &mut Command, base: &Path) {
    command
        .current_dir(base.join("repository"))
        .env("HOME", base.join("home"))
        .env("LORE_GLOBAL_PATH", base.join("global"))
        .env("LORE_SERVER_URL", "lore://127.0.0.1:1")
        .env("NO_COLOR", "1")
        .env_remove("LORE_USE_SERVICE")
        .env_remove("LORE_MAX_THREADS")
        .env_remove("LORE_WORKER_THREADS")
        .env_remove("LORE_COMPUTE_THREADS")
        .env_remove("LORE_BLOCKING_THREADS");
}

/// `lore status`, allowed `threads` threads in all. `None` when it had not ended after
/// [`ANSWERS_WITHIN`]; otherwise whether it succeeded, and what it printed.
fn status_within(base: &Path, threads: usize) -> Option<(bool, String)> {
    // A file, not a pipe: nothing reads while the CLI runs, and it must not wait for that.
    let printed = base.join("printed");
    let output = fs::File::create(&printed).expect("output file");
    let mut command = Command::new("unshare");
    command
        .args(["--user", "--map-root-user", "prlimit"])
        .arg(format!("--nproc={threads}"))
        .arg(LORE)
        .args(["--offline", "status"])
        .stdin(Stdio::null())
        .stdout(output.try_clone().expect("output file"))
        .stderr(output);
    isolate(&mut command, base);
    let mut child = command.spawn().expect("unshare");
    let deadline = Instant::now() + ANSWERS_WITHIN;
    let status = loop {
        if let Some(status) = child.try_wait().expect("status of the CLI") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let said =
        String::from_utf8_lossy(&fs::read(&printed).expect("output of the CLI")).into_owned();
    Some((status.success(), said))
}

#[test]
fn a_thread_limit_fails_the_cli_at_once_or_not_at_all() {
    let can_unshare = Command::new("unshare")
        .args(["--user", "--map-root-user", "true"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if !can_unshare {
        eprintln!("skipping: this user cannot make a user namespace (unshare --user)");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
    for directory in ["repository", "home"] {
        fs::create_dir_all(base.join(directory)).expect("create directory");
    }
    for args in [
        &["--offline", "repository", "create", "thread-limit"][..],
        &["--offline", "status"],
    ] {
        let output = lore(&base).args(args).output().expect("run lore");
        assert!(
            output.status.success(),
            "lore {args:?} failed with no limit on it:\n{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    // A worker and a compute thread per processor, and room for everything else.
    let processors = std::thread::available_parallelism().map_or(1, |count| count.get());
    let enough = 4 * processors + 64;
    match status_within(&base, enough) {
        Some((true, _)) => {}
        outcome => {
            eprintln!(
                "skipping: `lore status` does not run with {enough} threads of its own, so \
                 the limit is not counted for its namespace alone: {outcome:?}"
            );
            return;
        }
    }

    let (mut runtime, mut compute) = (0, 0);
    for threads in (1..enough).step_by((processors / 8).max(1)) {
        let Some((succeeded, said)) = status_within(&base, threads) else {
            panic!(
                "with {threads} threads `lore status` was still running after {ANSWERS_WITHIN:?}"
            );
        };
        if succeeded {
            assert!(
                said.contains("On branch main"),
                "with {threads} threads `lore status` succeeded without an answer:\n{said}"
            );
        } else if said.contains(STARTUP) {
            assert!(said.contains("threads"), "with {threads} threads:\n{said}");
            runtime += usize::from(said.contains("its async runtime"));
            compute += usize::from(said.contains("its compute threads"));
        }
    }
    // Both ways of running short were met: some of the runtime's threads, and the
    // compute threads that are started after them.
    assert!(
        runtime > 0 && compute > 0,
        "the limits tried never left the runtime ({runtime}) and the compute pool \
         ({compute}) short of threads"
    );
}
