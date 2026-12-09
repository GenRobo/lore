// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! A configured fragment memory budget bounds what a write holds, whatever the
//! size of the file.
//!
//! The process sets its budget to [`BUDGET`] before the first fragment, as
//! `lore --fragment-memory-budget` does. A write of 64 MiB and one of 256 MiB
//! then hold the same live heap, within [`SIZE_DIFFERENCE_BOUND`], and neither
//! holds more than [`LIVE_HEAP_BOUND`]; so do 2,000 small files written at once.
//! Files of 64 MiB and 256 MiB written from disk grow the resident memory of
//! the process, which counts the pages of a mapped file, by the same amount
//! within [`SIZE_DIFFERENCE_BOUND`], and by no more than [`LIVE_HEAP_BOUND`];
//! so does hashing each of them again after a change at the same length.
//!
//! Like `fragment_memory_budget`, this test runs without the libtest harness
//! and without the standard runtime's start-up, so that its C `main` installs
//! the counting allocator before anything allocates, and the process-wide
//! budget belongs to this test alone. The cases that check the resident memory
//! run in a second process of this binary (`heap_budget::run_resident_cases`).

#![no_main]

mod heap_budget;

use heap_budget::HeldStore;
use heap_budget::MIB;

/// The fragment memory budget the process sets.
const BUDGET: usize = 8 * MIB;
/// The largest live heap a write may add: the chunk copies the budget admits,
/// their compressed forms, and the write's own bookkeeping.
const LIVE_HEAP_BOUND: usize = 4 * BUDGET;
/// How much more a write four times larger may hold: its longer chunk list.
const SIZE_DIFFERENCE_BOUND: usize = 4 * MIB;
const SMALL_FILE_COUNT: usize = 2_000;
const SMALL_FILE_SIZE: usize = 200 << 10;

#[unsafe(no_mangle)]
extern "C" fn main(
    _argc: std::ffi::c_int,
    _argv: *const *const std::ffi::c_char,
) -> std::ffi::c_int {
    // Nothing may allocate before this: Lore's allocator selects its backend
    // on the first allocation, and only an unselected one takes this one.
    let installed = heap_budget::install_counting_allocator();
    match std::panic::catch_unwind(|| run(installed)) {
        Ok(()) => 0,
        Err(_) => 101,
    }
}

fn run(installed: bool) {
    assert!(
        installed,
        "the counting allocator must be installed before the first allocation"
    );
    let resident_process = heap_budget::prepare_resident_process();
    assert!(
        lore_storage::set_fragment_budget_kib(BUDGET >> 10),
        "the budget is set before the first fragment"
    );
    assert_eq!(lore_storage::fragment_budget_kib(), BUDGET >> 10);

    // The compressor keeps a context of 1 to 2 MiB for each compute thread.
    // A few threads keep that fixed cost small and filled by the first write.
    // SAFETY: no other thread exists yet.
    unsafe { std::env::set_var("LORE_COMPUTE_THREADS", "4") };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let store = HeldStore::new();
        let buffer = heap_budget::content(SMALL_FILE_COUNT * SMALL_FILE_SIZE);

        if resident_process {
            let small_file = heap_budget::large_file_from_path(
                &store,
                buffer.slice(..64 * MIB),
                LIVE_HEAP_BOUND,
            )
            .await;
            let large_file = heap_budget::large_file_from_path(
                &store,
                buffer.slice(..256 * MIB),
                LIVE_HEAP_BOUND,
            )
            .await;
            assert!(
                large_file.abs_diff(small_file) < SIZE_DIFFERENCE_BOUND,
                "files of 64 MiB and 256 MiB grew the resident memory by {small_file} and \
                 {large_file} bytes; they differ by {SIZE_DIFFERENCE_BOUND} bytes or more"
            );

            heap_budget::changed_file_hash(buffer.slice(..64 * MIB), LIVE_HEAP_BOUND).await;
            heap_budget::changed_file_hash(buffer.slice(..256 * MIB), LIVE_HEAP_BOUND).await;
            return;
        }

        let small =
            heap_budget::large_file(&store, buffer.slice(..64 * MIB), LIVE_HEAP_BOUND).await;
        let large =
            heap_budget::large_file(&store, buffer.slice(..256 * MIB), LIVE_HEAP_BOUND).await;
        assert!(
            large.abs_diff(small) < SIZE_DIFFERENCE_BOUND,
            "writes of 64 MiB and 256 MiB grew the live heap by {small} and {large} bytes; \
             they differ by {SIZE_DIFFERENCE_BOUND} bytes or more"
        );

        heap_budget::many_small_files(&store, buffer, SMALL_FILE_SIZE, LIVE_HEAP_BOUND).await;
    });
    if !resident_process {
        heap_budget::run_resident_cases();
        println!("configured fragment memory budget: ok");
    }
}
