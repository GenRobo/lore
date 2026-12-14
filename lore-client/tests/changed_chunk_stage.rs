// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! A tracked file with 4 KiB changed in place, at the same length, staged with
//! `file stage --scan` and committed.
//!
//! The change keeps the chunk boundaries of the stored content, so the scan
//! proves the file modified from the stored chunk at the change, without a
//! comparison of all of the stored content. The scan must stage the file as
//! modified; the commit then stores its content. Both revisions are read back
//! by a separate process, and their SHA-256 digests must be those of the bytes
//! written.
//!
//! Everything is the real CLI, offline, in separate processes.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;
use std::time::SystemTime;

const LORE: &str = env!("CARGO_BIN_EXE_lore");
/// Larger than the 4 MiB that the CLI reads whole, and not a multiple of a window.
const SIZE: usize = (9 << 20) + 5;
const FILE: &str = "asset/big.bin";
/// What `file stage` says when it stages the one changed file.
const ONE_MODIFIED: &str = "1 files (1 modified, 0 added, 0 deleted, 0 moved)";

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
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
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

fn sha256(bytes: &[u8]) -> Vec<u8> {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .to_vec()
}

/// The SHA-256 of the file as a separate process reads it back from `revision`.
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
    sha256(&fs::read(&output).expect("read the file back"))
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
fn change_in_place_is_staged_and_committed_with_its_bytes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let base = fs::canonicalize(dir.path()).expect("canonical tempdir");
    for directory in ["home", "global", "repository/asset"] {
        fs::create_dir_all(base.join(directory)).expect("create directory");
    }
    lore(&base, &["repository", "create", "changed-chunk"]);

    let mut state = 0x2545_f491_4f6c_dd1du64;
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

    let mut second = first.clone();
    let at = SIZE / 2;
    for byte in &mut second[at..at + 4096] {
        *byte = !*byte;
    }
    write_file(&base, &second, first_modified + Duration::from_secs(3600));
    let said = lore(&base, &["--local", "file", "stage", "--scan", "asset"]);
    assert!(
        said.contains(ONE_MODIFIED),
        "the scan does not stage the changed file:\n{said}"
    );

    lore(&base, &["--local", "revision", "commit", "second"]);
    let second_revision = revision(&base);
    assert_ne!(first_revision, second_revision, "the change is committed");
    assert_eq!(
        read_back(&base, &second_revision),
        sha256(&second),
        "the second revision holds the changed file"
    );
    assert_eq!(
        read_back(&base, &first_revision),
        sha256(&first),
        "the first revision holds the first file"
    );
}
