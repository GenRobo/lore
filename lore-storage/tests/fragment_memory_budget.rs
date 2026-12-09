// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! The fragment memory budget bounds the copies a write makes of a buffer or a
//! file.
//!
//! A write with `clone_buffer` set copies each chunk before it hashes and
//! stores it, and a write or a hash of a file copies each chunk out of the
//! window it reads. The copy must wait for the chunk's share of the budget, so
//! the process holds at most the budget in copies for a file of any size, and
//! for any number of small files written at once.
//!
//! This test runs without the libtest harness and without the standard
//! runtime's start-up, which allocates the main thread's name on Unix: its C
//! `main` installs a counting allocator under Lore's global allocator before
//! anything allocates, and the process-wide budget belongs to this test alone.
//! The test holds all but [`FREE_BUDGET`] of the budget, and a store keeps
//! every write waiting until the writes have taken everything they can, so the
//! largest live heap shows what a write holds when the budget is in use. The
//! cases that also check the resident memory run in a second process of this
//! binary (`heap_budget::run_resident_cases`).

#![no_main]

mod heap_budget;

use heap_budget::HeldStore;
use heap_budget::MIB;

/// The part of the fragment budget the test leaves to the writes.
const FREE_BUDGET: usize = 8 << 20;
/// The largest live heap a write may add while the budget is in use: the
/// chunk copies the free budget admits, their compressed forms, and the
/// write's own bookkeeping. It is below the size of every write in the test.
const LIVE_HEAP_BOUND: usize = 3 * FREE_BUDGET;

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
        let held = lore_storage::fragment_budget_kib() - (FREE_BUDGET >> 10);
        let _held = lore_storage::fragment_limiter()
            .acquire_many(held as u32)
            .await
            .expect("hold the fragment budget");

        let store = HeldStore::new();
        let buffer = heap_budget::content(256 * MIB);
        if resident_process {
            heap_budget::large_file_from_path(&store, buffer.slice(..64 * MIB), LIVE_HEAP_BOUND)
                .await;
            heap_budget::large_file_from_path(&store, buffer.clone(), LIVE_HEAP_BOUND).await;
            heap_budget::changed_file_hash(buffer.slice(..64 * MIB), LIVE_HEAP_BOUND).await;
            heap_budget::changed_file_hash(buffer, LIVE_HEAP_BOUND).await;
            return;
        }
        heap_budget::large_file(&store, buffer.slice(..64 * MIB), LIVE_HEAP_BOUND).await;
        heap_budget::large_file(&store, buffer.clone(), LIVE_HEAP_BOUND).await;
        heap_budget::many_small_files(
            &store,
            buffer.slice(..100 * MIB),
            200 << 10,
            LIVE_HEAP_BOUND,
        )
        .await;
    });
    if !resident_process {
        heap_budget::run_resident_cases();
        println!("fragment memory budget: ok");
    }
}
