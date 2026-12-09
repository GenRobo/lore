// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! A tracked file changed in place at the same length, and staged with `file stage --scan`.
//!
//! A file of the same size as its tracked version is staged only if its content hash
//! differs, and its modification time tells the scan to hash it. The file here is larger
//! than one read window, so the hash reads it a window at a time. Both revisions are read
//! back by a separate process and must hold the exact bytes that were committed.
//!
//! Everything is the real CLI, offline, in separate processes.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::process::Output;
use std::time::Duration;
use std::time::SystemTime;

const LORE: &str = env!("CARGO_BIN_EXE_lore");
/// Larger than the 4 MiB that the CLI reads whole, and not a multiple of a window.
const SIZE: usize = (9 << 20) + 5;
const FILE: &str = "asset/big.bin";
/// What `file stage` says when it finds nothing to stage.
const NOTHING_STAGED: &str = "No changes staged";

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The CLI, offline and isolated from the developer's own configuration.
fn lore(base: &Path, args: &[&str]) -> String {
    let output = Command::new(LORE)
        .current_dir(base.join("repository"))
        .env("HOME", base.join("home"))
        .env("LORE_GLOBAL_PATH", base.join("global"))
        .env("LORE_AUTH_PATH", base.join("auth"))
        .env("NO_COLOR", "1")
        .env_remove("LORE_SERVER_URL")
        .env_remove("LORE_USE_SERVICE")
        .arg("--offline")
        .args(args)
        .output()
        .expect("run lore");
    let said = text(&output);
    assert!(output.status.success(), "lore {args:?} failed:\n{said}");
    said
}

/// The revision the repository is at.
fn revision(base: &Path) -> String {
    let output = lore(base, &["--json", "history", "1"]);
    output
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["tagName"] == "revisionHistoryEntry")
        .and_then(|event| event["data"]["revision"].as_str().map(str::to_owned))
        .unwrap_or_else(|| panic!("no revision in:\n{output}"))
}

/// The file as a separate process reads it back from `revision`.
fn read_back(base: &Path, revision: &str) -> Vec<u8> {
    let output = base.join(format!("read-back-{revision}"));
    let output_arg = output.to_str().expect("UTF-8 path");
    lore(
        base,
        &[
            "--local",
            "file",
            "write",
            "--revision",
            revision,
            "--path",
            FILE,
            "--output",
            output_arg,
        ],
    );
    fs::read(&output).expect("read the file back")
}

/// Write `content` to the tracked file and give it the modification time `modified`.
fn write_file(base: &Path, content: &[u8], modified: SystemTime) {
    let path = base.join("repository").join(FILE);
    fs::write(&path, content).expect("write the file");
    fs::File::options()
        .write(true)
        .open(&path)
        .expect("open the file")
        .set_modified(modified)
        .expect("set the modification time");
}

#[test]
fn same_length_change_is_staged_and_committed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
    for directory in ["home", "global", "repository/asset"] {
        fs::create_dir_all(base.join(directory)).expect("create directory");
    }
    lore(&base, &["repository", "create", "changed-file"]);

    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let first: Vec<u8> = (0..SIZE)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let first_modified = SystemTime::now() - Duration::from_secs(7200);
    write_file(&base, &first, first_modified);
    lore(&base, &["--local", "file", "stage", "--scan", "asset"]);
    lore(&base, &["--local", "revision", "commit", "first"]);
    let first_revision = revision(&base);

    // A later modification time alone: the scan hashes the file, finds the same
    // content, and stages nothing.
    write_file(&base, &first, first_modified + Duration::from_secs(1800));
    let said = lore(&base, &["--local", "file", "stage", "--scan", "asset"]);
    assert!(
        said.contains(NOTHING_STAGED),
        "the scan stages an unchanged file:\n{said}"
    );

    // The same length, 4 KiB changed three quarters in, and a later modification time.
    let mut second = first.clone();
    let at = SIZE / 4 * 3;
    for byte in &mut second[at..at + 4096] {
        *byte = !*byte;
    }
    write_file(&base, &second, first_modified + Duration::from_secs(3600));
    let said = lore(&base, &["--local", "file", "stage", "--scan", "asset"]);
    assert!(
        !said.contains(NOTHING_STAGED),
        "the scan misses the changed file:\n{said}"
    );
    lore(&base, &["--local", "revision", "commit", "second"]);
    let second_revision = revision(&base);
    assert_ne!(
        first_revision, second_revision,
        "the scan stages the changed file"
    );

    assert!(
        read_back(&base, &first_revision) == first,
        "the first revision holds the first content"
    );
    assert!(
        read_back(&base, &second_revision) == second,
        "the second revision holds the changed content"
    );
}
