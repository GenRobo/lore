// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! The fragment memory budget bounds the copies a write makes of a mapped file.
//!
//! A write with `clone_buffer` set copies each chunk before it hashes and
//! stores it. The copy must wait for the chunk's share of the budget, so the
//! process holds at most the budget in copies for a file of any size, and for
//! any number of small files written at once.
//!
//! This test runs without the libtest harness and without the standard
//! runtime's start-up, which allocates the main thread's name on Unix: its C
//! `main` installs a counting allocator under Lore's global allocator before
//! anything allocates, and the process-wide budget belongs to this test alone.
//! The test holds all but [`FREE_BUDGET`] of the budget, and a store keeps
//! every write waiting until the writes have taken everything they can, so the
//! largest live heap shows what a write holds when the budget is in use.

#![no_main]

use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::alloc::System;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use lore_storage::Address;
use lore_storage::Context;
use lore_storage::FRAGMENT_BUDGET_KIB;
use lore_storage::FRAGMENT_SIZE_THRESHOLD;
use lore_storage::Fragment;
use lore_storage::ImmutableStore;
use lore_storage::Partition;
use lore_storage::StoreError;
use lore_storage::StoreMatch;
use lore_storage::StoreObliterateStats;
use lore_storage::StoreQueryResult;
use lore_storage::WriteOptions;
use tokio::sync::watch;
use tokio::task::JoinSet;

/// The part of the fragment budget the test leaves to the writes.
const FREE_BUDGET: usize = 8 << 20;
/// The largest live heap a write may add while the budget is in use: the
/// chunk copies the free budget admits, their compressed forms, and the
/// write's own bookkeeping. It is below the size of every write in the test.
const LIVE_HEAP_BOUND: usize = 3 * FREE_BUDGET;
const MIB: usize = 1 << 20;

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

/// Runs `work` while the store holds every write, and returns its output and
/// the largest live heap it added.
///
/// The store opens once the writes have stalled: one write waits in the
/// store, and the largest live heap has not grown for [`SETTLE`]. A write
/// that copies without waiting for the budget grows the heap past the bound
/// before that, so the store opens at once and the check below fails.
async fn measure<T: Send + 'static>(
    store: &Arc<HeldStore>,
    work: impl Future<Output = T> + Send + 'static,
) -> (T, usize) {
    const SETTLE: Duration = Duration::from_millis(100);
    const STALL_LIMIT: Duration = Duration::from_secs(30);

    store.gate.send_replace(false);
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);

    let mut tasks = JoinSet::new();
    lore_base::lore_spawn!(tasks, work);

    let started = Instant::now();
    let mut last_peak = baseline;
    let mut last_growth = Instant::now();
    loop {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let peak = PEAK.load(Ordering::Relaxed);
        if peak != last_peak {
            last_peak = peak;
            last_growth = Instant::now();
        }
        if peak - baseline > LIVE_HEAP_BOUND {
            break;
        }
        if store.waiting.load(Ordering::Relaxed) > 0 && last_growth.elapsed() >= SETTLE {
            break;
        }
        assert!(
            started.elapsed() < STALL_LIMIT,
            "no write reached the store while the budget was held"
        );
    }

    store.gate.send_replace(true);
    let output = tasks
        .join_next()
        .await
        .expect("work task")
        .expect("work task panicked");
    (output, PEAK.load(Ordering::Relaxed) - baseline)
}

// ---------------------------------------------------------------------------
// A store that holds each write until the test opens it, then discards it

struct HeldStore {
    gate: watch::Sender<bool>,
    waiting: AtomicUsize,
}

impl HeldStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            gate: watch::Sender::new(true),
            waiting: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl ImmutableStore for HeldStore {
    async fn exist(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _match_requested: StoreMatch,
    ) -> Result<StoreMatch, StoreError> {
        Ok(StoreMatch::MatchNone)
    }

    async fn exist_batch(
        self: Arc<Self>,
        _partition: Partition,
        addresses: &[Address],
        _match_requested: StoreMatch,
    ) -> Result<Vec<StoreMatch>, StoreError> {
        Ok(vec![StoreMatch::MatchNone; addresses.len()])
    }

    async fn query(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _match_requested: StoreMatch,
    ) -> Result<StoreQueryResult, StoreError> {
        Ok(StoreQueryResult {
            fragment: Fragment::default(),
            match_made: StoreMatch::MatchNone,
        })
    }

    async fn get(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _match_required: StoreMatch,
    ) -> Result<(Fragment, Bytes), StoreError> {
        Err(StoreError::internal("HeldStore keeps no payloads"))
    }

    async fn put(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _fragment: Fragment,
        _payload: Option<Bytes>,
        _force: bool,
    ) -> Result<(), StoreError> {
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let mut gate = self.gate.subscribe();
        let opened = gate.wait_for(|open| *open).await.is_ok();
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        if opened {
            Ok(())
        } else {
            Err(StoreError::internal("HeldStore gate dropped"))
        }
    }

    async fn obliterate(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _stats: Arc<StoreObliterateStats>,
    ) -> Result<(), StoreError> {
        Ok(())
    }

    async fn evict(
        self: Arc<Self>,
        _max_capacity: usize,
        _sync_data: bool,
        _sink: Option<lore_storage::gc_event::GcEventSinkRef>,
    ) -> Result<usize, StoreError> {
        Ok(0)
    }

    async fn compact(
        self: Arc<Self>,
        _max_size: usize,
        _at: Option<usize>,
        _sync_data: bool,
        _sink: Option<lore_storage::gc_event::GcEventSinkRef>,
    ) -> Result<Option<usize>, StoreError> {
        Ok(None)
    }

    async fn compact_resume_at(self: Arc<Self>) -> Option<usize> {
        None
    }

    async fn compact_stop(self: Arc<Self>) {}

    fn max_query_batch(&self) -> Option<usize> {
        None
    }

    async fn flush(self: Arc<Self>, _sync_data: bool) -> Result<(), StoreError> {
        Ok(())
    }

    async fn verify(self: Arc<Self>, _heal: bool) -> Result<(), StoreError> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Cases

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

fn partition() -> Partition {
    Partition::from([0x51; 16])
}

fn context() -> Context {
    Context::from([0x52; 16])
}

/// One large buffer through `write_fragmented`, as `commit` writes a mapped
/// file: the store holds at most the free budget in copies.
async fn large_file(store: &Arc<HeldStore>, buffer: Bytes) {
    let size = buffer.len();
    // The same write without copies gives the address the copies must keep.
    // It also fills the compressor's pool of contexts, which the process
    // keeps for its life whatever it writes, before the measured write.
    let (expected, _) = lore_storage::write_fragmented(
        store.clone(),
        partition(),
        context(),
        buffer.clone(),
        WriteOptions::default(),
        false,
        None,
        None,
    )
    .await
    .expect("write the buffer without copies");

    let task_store: Arc<dyn ImmutableStore> = store.clone();
    let (written, peak) = measure(store, async move {
        let flags = WriteOptions {
            clone_buffer: true,
            ..WriteOptions::default()
        };
        lore_storage::write_fragmented(
            task_store,
            partition(),
            context(),
            buffer,
            flags,
            false,
            None,
            None,
        )
        .await
    })
    .await;
    let (address, fragment) = written.expect("write the buffer");

    println!(
        "large file of {} MiB: live heap grew by at most {:.1} MiB",
        size / MIB,
        peak as f64 / MIB as f64
    );
    assert_eq!(address, expected, "the copies keep the bytes of the buffer");
    assert_eq!(fragment.size_content, size as u64);
    assert!(
        peak <= LIVE_HEAP_BOUND,
        "a write of {} MiB grew the live heap by {peak} bytes, over the bound of {LIVE_HEAP_BOUND}",
        size / MIB
    );
}

/// Many small buffers through `write_content` at once, as `commit` writes
/// many mapped files: the store holds at most the free budget in copies.
async fn many_small_files(store: &Arc<HeldStore>, buffer: Bytes, file_size: usize) {
    assert!(
        file_size <= FRAGMENT_SIZE_THRESHOLD,
        "a small file is a single fragment"
    );
    let count = buffer.len() / file_size;
    let files: Vec<Bytes> = (0..count)
        .map(|index| buffer.slice(index * file_size..(index + 1) * file_size))
        .collect();
    let expected: Vec<_> = files
        .iter()
        .map(|file| lore_storage::hash_slice(file.as_ref()))
        .collect();

    let task_store: Arc<dyn ImmutableStore> = store.clone();
    let (written, peak) = measure(store, async move {
        let flags = WriteOptions {
            clone_buffer: true,
            ..WriteOptions::default()
        };
        let mut writes = JoinSet::new();
        for (index, file) in files.into_iter().enumerate() {
            let store = task_store.clone();
            lore_base::lore_spawn!(writes, async move {
                let written = lore_storage::write_content(
                    store,
                    partition(),
                    context(),
                    file,
                    flags,
                    None,
                    None,
                )
                .await;
                (index, written)
            });
        }
        let mut addresses = vec![None; count];
        while let Some(joined) = writes.join_next().await {
            let (index, written) = joined.expect("write task panicked");
            addresses[index] = Some(written.expect("write a small file").0);
        }
        addresses
    })
    .await;

    println!(
        "{count} files of {} KiB: live heap grew by at most {:.1} MiB",
        file_size >> 10,
        peak as f64 / MIB as f64
    );
    for (address, hash) in written.into_iter().zip(expected) {
        assert_eq!(
            address.expect("every file written").hash,
            hash,
            "the copies keep the bytes of every file"
        );
    }
    assert!(
        peak <= LIVE_HEAP_BOUND,
        "{count} files of {} KiB grew the live heap by {peak} bytes, over the bound of {LIVE_HEAP_BOUND}",
        file_size >> 10
    );
}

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
        let held = FRAGMENT_BUDGET_KIB - (FREE_BUDGET >> 10);
        let _held = lore_storage::fragment_limiter()
            .acquire_many(held as u32)
            .await
            .expect("hold the fragment budget");

        let store = HeldStore::new();
        let buffer = content(256 * MIB);
        large_file(&store, buffer.slice(..64 * MIB)).await;
        large_file(&store, buffer.clone()).await;
        many_small_files(&store, buffer.slice(..100 * MIB), 200 << 10).await;
    });
    println!("fragment memory budget: ok");
}
