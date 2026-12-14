// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! What a stream of stored content holds in memory while its consumer is slower than the
//! store.
//!
//! `file stage --scan` hashes a tracked file of the same size whose modification time
//! changed. If the hash differs, it compares the file with its stored content
//! (`state::is_file_content_equal`), which streams the stored content
//! (`immutable::read_stream`) and reads the file at the pace of the stream. Here the
//! tracked file is 64 MiB or 256 MiB, in an on-disk store, and 4 KiB three quarters in is
//! changed at the same length. The stream may fetch ahead only within the fragment memory
//! budget, so the live heap that the comparison adds must stay under [`LIVE_HEAP_BOUND`]
//! and must not grow with the file. The same holds for a consumer that stops taking
//! buffers until the stream has fetched all that it may, and the stream still delivers
//! every byte in order.
//!
//! The process sets its budget to [`BUDGET`] before the first fragment, as
//! `lore --fragment-memory-budget` does. It runs without the libtest harness so that its C
//! `main` installs a counting allocator under Lore's allocator before anything allocates,
//! and the process-wide budget belongs to this test alone.

#![no_main]
#![allow(clippy::disallowed_methods)] // Test fixture writes; not subject to repository write-token discipline.

use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::alloc::System;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use lore_base::error::NoRemote;
use lore_revision::immutable;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryFormat;
use lore_revision::state;
use lore_storage::Address;
use lore_storage::Context;
use lore_storage::local::immutable_store::ImmutableStoreSettings;
use lore_storage::options::WriteOptions;
use lore_transport::ProtocolError;

include!("helper.rs");

const MIB: usize = 1 << 20;
/// The fragment memory budget the process sets.
const BUDGET: usize = 8 * MIB;
/// The largest live heap a stream may add: the payloads the budget admits, the
/// consumer's own buffers, and the store's buffers for the reads in flight.
const LIVE_HEAP_BOUND: usize = 4 * BUDGET;
/// How much more a stream of a file four times larger may hold.
const SIZE_DIFFERENCE_BOUND: usize = 4 * MIB;
/// The changed bytes, three quarters into the file.
const CHANGE: usize = 4 << 10;

// ---------------------------------------------------------------------------
// Counting allocator

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

/// Each block has a header of `header_size(align)` bytes in front of it. Its
/// last two words hold the block's requested size and alignment.
fn header_size(align: usize) -> usize {
    align.max(2 * size_of::<usize>())
}

fn block_layout(align: usize, size: usize) -> Layout {
    Layout::from_size_align(size + header_size(align), align.max(align_of::<usize>()))
        .expect("block layout")
}

unsafe fn finish_alloc(base: *mut u8, align: usize, size: usize) -> *mut std::ffi::c_void {
    if base.is_null() {
        return std::ptr::null_mut();
    }
    unsafe {
        let block = base.add(header_size(align));
        block.cast::<usize>().sub(2).write(size);
        block.cast::<usize>().sub(1).write(align);
        let live = LIVE.fetch_add(size, Ordering::Relaxed) + size;
        PEAK.fetch_max(live, Ordering::Relaxed);
        block.cast()
    }
}

unsafe extern "C" fn counting_alloc(align: usize, size: usize) -> *mut std::ffi::c_void {
    unsafe { finish_alloc(System.alloc(block_layout(align, size)), align, size) }
}

unsafe extern "C" fn counting_alloc_zeroed(align: usize, size: usize) -> *mut std::ffi::c_void {
    unsafe { finish_alloc(System.alloc_zeroed(block_layout(align, size)), align, size) }
}

unsafe extern "C" fn counting_dealloc(ptr: *mut std::ffi::c_void) {
    if ptr.is_null() {
        return;
    }
    unsafe {
        let block = ptr.cast::<u8>();
        let size = block.cast::<usize>().sub(2).read();
        let align = block.cast::<usize>().sub(1).read();
        LIVE.fetch_sub(size, Ordering::Relaxed);
        System.dealloc(block.sub(header_size(align)), block_layout(align, size));
    }
}

unsafe extern "C" fn counting_realloc(
    ptr: *mut std::ffi::c_void,
    align: usize,
    size: usize,
) -> *mut std::ffi::c_void {
    unsafe {
        let new = counting_alloc(align, size);
        if !new.is_null() && !ptr.is_null() {
            let old_size = ptr.cast::<usize>().sub(2).read();
            std::ptr::copy_nonoverlapping(ptr.cast::<u8>(), new.cast::<u8>(), old_size.min(size));
            counting_dealloc(ptr);
        }
        new
    }
}

/// Runs `work` and returns its output and the largest live heap it added.
async fn measure<T>(work: impl Future<Output = T>) -> (T, usize) {
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);
    let output = work.await;
    (
        output,
        PEAK.load(Ordering::Relaxed).saturating_sub(baseline),
    )
}

// ---------------------------------------------------------------------------
// Cases

#[unsafe(no_mangle)]
extern "C" fn main(
    _argc: std::ffi::c_int,
    _argv: *const *const std::ffi::c_char,
) -> std::ffi::c_int {
    // Nothing may allocate before this: Lore's allocator selects its backend
    // on the first allocation, and only an unselected one takes this one.
    let installed =
        lore_base::allocator::set_external_allocator(lore_base::allocator::ExternalAllocator {
            alloc: counting_alloc,
            alloc_zeroed: counting_alloc_zeroed,
            realloc: counting_realloc,
            dealloc: counting_dealloc,
        });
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
    assert!(
        lore_storage::set_fragment_budget_kib(BUDGET >> 10),
        "the budget is set before the first fragment"
    );

    // The compressor keeps a context of 1 to 2 MiB for each compute thread.
    // SAFETY: no other thread exists yet.
    unsafe { std::env::set_var("LORE_COMPUTE_THREADS", "4") };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(
        lore_base::runtime::LORE_CONTEXT.scope(setup_test_execution(), async {
            let dir = generate_tempdir();
            let repository = repository(&dir).await;

            let mut grown = Vec::new();
            for size in [64 * MIB, 256 * MIB] {
                let content = content(size);
                let address = write(&repository, content.clone()).await;

                let stalled = stalled_consumer(&repository, address, &content).await;
                let changed = changed_file(&repository, address, &dir, &content).await;
                println!(
                    "{} MiB: stalled consumer {:.1} MiB, changed file compare {:.1} MiB",
                    size / MIB,
                    stalled as f64 / MIB as f64,
                    changed as f64 / MIB as f64
                );
                grown.push((stalled, changed));
            }
            let [
                (stalled_small, changed_small),
                (stalled_large, changed_large),
            ] = grown[..]
            else {
                unreachable!()
            };
            assert!(
                stalled_large.abs_diff(stalled_small) < SIZE_DIFFERENCE_BOUND
                    && changed_large.abs_diff(changed_small) < SIZE_DIFFERENCE_BOUND,
                "streams of 64 MiB and 256 MiB grew the live heap by {stalled_small} and \
             {stalled_large} bytes (stalled consumer) and by {changed_small} and \
             {changed_large} bytes (changed file); they differ by \
             {SIZE_DIFFERENCE_BOUND} bytes or more"
            );
        }),
    );
    println!("content compare memory: ok");
}

/// A repository whose immutable store is on disk, as a workspace's is.
async fn repository(dir: &Path) -> Arc<RepositoryContext> {
    let immutable = lore_storage::local::immutable_store::create(
        Some(dir.join("store")),
        ImmutableStoreCreateOptions::none(),
        false,
        ImmutableStoreSettings::default(),
    )
    .await
    .expect("on-disk immutable store");
    let mutable = lore_storage::local::mutable_store::create(
        None::<&str>,
        lore_storage::MutableStoreSettings::default(),
        immutable.clone(),
    )
    .await
    .expect("in-memory mutable store");
    Arc::new(RepositoryContext::new(
        Some(dir.to_path_buf()),
        immutable,
        mutable,
        rand::random(),
        lore_revision::instance::InstanceId::default(),
        Err(ProtocolError::from(NoRemote)),
        Arc::default(),
        RepositoryFormat::Lore,
    ))
}

/// Bytes that do not repeat, so that no two chunks are the same.
fn content(size: usize) -> Bytes {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut data = Vec::with_capacity(size);
    while data.len() < size {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        data.extend_from_slice(&state.to_le_bytes());
    }
    data.truncate(size);
    Bytes::from(data)
}

/// Stores `content` as a file's content is committed, and writes the store to disk.
async fn write(repository: &Arc<RepositoryContext>, content: Bytes) -> Address {
    let (address, fragment) = immutable::write(
        repository.clone(),
        Context::from([0x5A; 16]),
        content.clone(),
        WriteOptions::default(),
    )
    .await
    .expect("store the content");
    assert_eq!(fragment.size_content, content.len() as u64);
    repository
        .immutable_store()
        .flush(false)
        .await
        .expect("flush the store");
    address
}

/// Streams the stored content to a consumer that takes the first buffer, then
/// waits until the live heap has not grown for a while, then takes the rest.
/// Checks every byte, and returns how much the live heap grew.
async fn stalled_consumer(
    repository: &Arc<RepositoryContext>,
    address: Address,
    content: &Bytes,
) -> usize {
    const SETTLE: Duration = Duration::from_millis(250);
    const STALL_LIMIT: Duration = Duration::from_secs(60);

    let options = immutable::read_options_from_repository(repository);
    let (received, grown) = measure(async {
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<Bytes>(4);
        let size = immutable::read_stream(repository.clone(), address, options, sender)
            .await
            .expect("read_stream");
        assert_eq!(size, content.len() as u64);

        let mut received = 0;
        let mut stalled = false;
        while let Some(buffer) = receiver.recv().await {
            assert!(
                content.get(received..received + buffer.len()) == Some(buffer.as_ref()),
                "the stream differs from the content at {received}"
            );
            received += buffer.len();
            drop(buffer);
            if !stalled {
                stalled = true;
                let started = Instant::now();
                let mut last_peak = PEAK.load(Ordering::Relaxed);
                let mut last_growth = Instant::now();
                while last_growth.elapsed() < SETTLE && started.elapsed() < STALL_LIMIT {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    let peak = PEAK.load(Ordering::Relaxed);
                    if peak != last_peak {
                        last_peak = peak;
                        last_growth = Instant::now();
                    }
                }
            }
        }
        received
    })
    .await;
    assert_eq!(received, content.len(), "the stream ended early");
    assert!(
        grown <= LIVE_HEAP_BOUND,
        "a stream of {} MiB to a stalled consumer grew the live heap by {grown} bytes, \
         more than {LIVE_HEAP_BOUND}",
        content.len() / MIB
    );
    grown
}

/// Compares the stored content with a file of the same size: first the same
/// bytes, then with [`CHANGE`] bytes changed three quarters in. Returns how much
/// the changed file's comparison grew the live heap.
async fn changed_file(
    repository: &Arc<RepositoryContext>,
    address: Address,
    dir: &Path,
    content: &Bytes,
) -> usize {
    let size = content.len();
    let path = dir.join(format!("tracked-{}.bin", size / MIB));
    std::fs::write(&path, content).expect("write the tracked file");
    assert!(
        state::is_file_content_equal(repository.clone(), address, &path, size as u64).await,
        "the same bytes compare equal"
    );

    let mut changed = content.to_vec();
    let at = size / 4 * 3;
    for byte in &mut changed[at..at + CHANGE] {
        *byte = !*byte;
    }
    std::fs::write(&path, &changed).expect("change the tracked file");
    drop(changed);

    let (equal, grown) = measure(state::is_file_content_equal(
        repository.clone(),
        address,
        &path,
        size as u64,
    ))
    .await;
    assert!(
        !equal,
        "a file with {CHANGE} bytes changed compares unequal"
    );
    assert!(
        grown <= LIVE_HEAP_BOUND,
        "comparing a changed file of {} MiB grew the live heap by {grown} bytes, more than \
         {LIVE_HEAP_BOUND}",
        size / MIB
    );
    std::fs::remove_file(&path).expect("remove the tracked file");
    grown
}
