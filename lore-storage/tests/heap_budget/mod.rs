// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! What a write holds in memory while the fragment budget is in use, shared by
//! the test binaries that bound it.
//!
//! A counting allocator under Lore's global allocator records the live heap and
//! its largest value, and a store keeps every write waiting until the writes
//! have taken everything they can, so the largest live heap shows what a write
//! holds when the budget is in use. The resident memory of the process, which
//! also counts the pages of a file it maps, is sampled alongside.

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

pub const MIB: usize = 1 << 20;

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

/// Puts the counting allocator under Lore's global allocator. It must run
/// before anything in the process allocates; returns whether it did.
pub fn install_counting_allocator() -> bool {
    lore_base::allocator::set_external_allocator(lore_base::allocator::ExternalAllocator {
        alloc: counting_alloc,
        alloc_zeroed: counting_alloc_zeroed,
        realloc: counting_realloc,
        dealloc: counting_dealloc,
    })
}

/// Set in the environment of the process that [`run_resident_cases`] starts.
const RESIDENT_PROCESS: &str = "LORE_HEAP_BUDGET_RESIDENT_PROCESS";

/// Runs this test binary again, in a process of its own, for its cases that
/// check the resident memory, and checks that the process succeeds.
///
/// That process calls [`prepare_resident_process`] first, so no case before
/// it leaves freed blocks in its heap; the cases that check only the live heap
/// stay in this process with glibc's default settings.
pub fn run_resident_cases() {
    let status = std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .env(RESIDENT_PROCESS, "1")
        .status()
        .expect("start the process for the resident memory cases");
    assert!(
        status.success(),
        "the resident memory cases failed in their own process: {status}"
    );
}

/// Whether this is the process that [`run_resident_cases`] starts, which runs
/// only the cases that check the resident memory; call it first. If it is,
/// from now on glibc gives each block of
/// [`FRAGMENT_SIZE_MINIMUM`](lore_storage::FRAGMENT_SIZE_MINIMUM) bytes or
/// more a mapping of its own, which it returns to the system when the block is
/// freed. A chunk, its compressed form and a file window then add new pages
/// to the resident memory while they live, and none after, so the resident
/// memory a measurement adds is what its work holds.
///
/// With glibc's default, a freed block stays in the heap and a later block
/// reuses its pages without growing the resident memory, and the size from
/// which a block gets its own mapping rises when the first file window is
/// freed. What the same write added to the resident memory then depended on
/// what the cases before it left free in each thread's heap. The setting must
/// apply from the start of the process: glibc serves a block from the free
/// blocks of the heap before it maps one. It is not used for the cases that
/// check only the live heap: their largest live heap depends on how chunk
/// copies and compressions overlap in time, which the setting changes.
pub fn prepare_resident_process() -> bool {
    if std::env::var_os(RESIDENT_PROCESS).is_none() {
        return false;
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: `mallopt` only changes a setting of glibc's allocator. A fixed
    // threshold also stops glibc from raising it.
    unsafe {
        libc::mallopt(
            libc::M_MMAP_THRESHOLD,
            lore_storage::FRAGMENT_SIZE_MINIMUM as libc::c_int,
        );
    }
    true
}

/// The resident memory of this process: its heap and the pages of the files it
/// maps.
///
/// On Linux it is the `Rss` of `/proc/self/smaps_rollup`, which counts the
/// pages mapped when it is read. The count in `/proc/self/statm`, which
/// `sysinfo` reads, is kept per CPU and read without what each CPU has not yet
/// added to the total, so two reads of the same pages can differ.
#[cfg(target_os = "linux")]
struct Resident;

#[cfg(target_os = "linux")]
impl Resident {
    fn new() -> Self {
        Self
    }

    // The same method as on other systems, where it refreshes `sysinfo`.
    #[allow(clippy::unused_self)]
    fn sample(&mut self) -> usize {
        let rollup = std::fs::read_to_string("/proc/self/smaps_rollup")
            .expect("read /proc/self/smaps_rollup");
        let kib: usize = rollup
            .lines()
            .find_map(|line| line.strip_prefix("Rss:"))
            .and_then(|rss| rss.trim().strip_suffix("kB"))
            .and_then(|kib| kib.trim().parse().ok())
            .expect("Rss in /proc/self/smaps_rollup");
        kib << 10
    }
}

#[cfg(not(target_os = "linux"))]
struct Resident {
    system: sysinfo::System,
    pid: sysinfo::Pid,
}

#[cfg(not(target_os = "linux"))]
impl Resident {
    fn new() -> Self {
        let mut resident = Self {
            system: sysinfo::System::new(),
            pid: sysinfo::get_current_pid().expect("the process id"),
        };
        resident.sample();
        resident
    }

    fn sample(&mut self) -> usize {
        self.system.refresh_processes_specifics(
            sysinfo::ProcessesToUpdate::Some(&[self.pid]),
            false,
            sysinfo::ProcessRefreshKind::nothing().with_memory(),
        );
        self.system
            .process(self.pid)
            .expect("this process")
            .memory() as usize
    }
}

/// Runs `work` while the store holds every write, and returns its output, the
/// largest live heap it added and the largest resident memory it added.
///
/// The store opens once the writes have stalled: one write waits in the
/// store, and the largest live heap has not grown for [`SETTLE`]. A write
/// that copies without waiting for the budget grows the heap past `bound`
/// before that, and a write that maps a whole file grows the resident memory
/// past `bound`, so the store opens at once and the caller's check fails.
async fn measure<T: Send + 'static>(
    store: &Arc<HeldStore>,
    bound: usize,
    work: impl Future<Output = T> + Send + 'static,
) -> (T, usize, usize) {
    const SETTLE: Duration = Duration::from_millis(100);
    const STALL_LIMIT: Duration = Duration::from_secs(30);

    store.gate.send_replace(false);
    let mut resident = Resident::new();
    let resident_baseline = resident.sample();
    let mut resident_peak = resident_baseline;
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);

    let mut tasks = JoinSet::new();
    lore_base::lore_spawn!(tasks, work);

    let started = Instant::now();
    let mut last_peak = baseline;
    let mut last_growth = Instant::now();
    loop {
        tokio::time::sleep(Duration::from_millis(1)).await;
        resident_peak = resident_peak.max(resident.sample());
        let peak = PEAK.load(Ordering::Relaxed);
        if peak != last_peak {
            last_peak = peak;
            last_growth = Instant::now();
        }
        if peak - baseline > bound || resident_peak.saturating_sub(resident_baseline) > bound {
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
    (
        output,
        PEAK.load(Ordering::Relaxed) - baseline,
        resident_peak.saturating_sub(resident_baseline),
    )
}

/// Runs `work` to its end, and returns its output, the largest live heap it
/// added and the largest resident memory it added.
///
/// Nothing holds the work, so a thread of its own samples the resident memory
/// as often as it can: a timer of the runtime may wake only every 15 ms.
async fn measure_to_end<T: Send + 'static>(
    work: impl Future<Output = T> + Send + 'static,
) -> (T, usize, usize) {
    let mut resident = Resident::new();
    let resident_baseline = resident.sample();
    let resident_peak = Arc::new(AtomicUsize::new(resident_baseline));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sampler = {
        let resident_peak = resident_peak.clone();
        let done = done.clone();
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                resident_peak.fetch_max(resident.sample(), Ordering::Relaxed);
            }
            resident_peak.fetch_max(resident.sample(), Ordering::Relaxed);
        })
    };
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);

    let mut tasks = JoinSet::new();
    lore_base::lore_spawn!(tasks, work);
    let output = tasks
        .join_next()
        .await
        .expect("work task")
        .expect("work task panicked");
    let heap = PEAK.load(Ordering::Relaxed) - baseline;
    done.store(true, Ordering::Relaxed);
    sampler.join().expect("sampler thread panicked");
    (
        output,
        heap,
        resident_peak
            .load(Ordering::Relaxed)
            .saturating_sub(resident_baseline),
    )
}

// ---------------------------------------------------------------------------
// A store that holds each write until the test opens it, then discards it

pub struct HeldStore {
    gate: watch::Sender<bool>,
    waiting: AtomicUsize,
}

impl HeldStore {
    pub fn new() -> Arc<Self> {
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
pub fn content(size: usize) -> Bytes {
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

/// One large buffer through `write_fragmented` with a copy of each chunk, as a
/// caller writes a buffer it shares: the store holds at most the free budget in
/// copies. Checks that the live heap grows by at most `bound`, and returns how
/// much it grew.
pub async fn large_file(store: &Arc<HeldStore>, buffer: Bytes, bound: usize) -> usize {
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
    let (written, peak, _) = measure(store, bound, async move {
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
        peak <= bound,
        "a write of {} MiB grew the live heap by {peak} bytes, over the bound of {bound}",
        size / MIB
    );
    peak
}

/// One large file through `write_from_file`, as `commit` writes a file: only a
/// window of the file and the chunks the free budget admits are in memory, so
/// the live heap and the resident memory, which counts the pages of a mapped
/// file, each grow by at most `bound`. The file has the address of the same
/// bytes written from one buffer. Returns how much the resident memory grew.
pub async fn large_file_from_path(store: &Arc<HeldStore>, buffer: Bytes, bound: usize) -> usize {
    let size = buffer.len();
    let path = std::env::temp_dir().join(format!(
        "lore-storage-heap-budget-{}-{}-mib",
        std::process::id(),
        size / MIB
    ));
    std::fs::write(&path, &buffer).expect("write the file");
    let (expected, _) = lore_storage::write_fragmented(
        store.clone(),
        partition(),
        context(),
        buffer,
        WriteOptions::default(),
        false,
        None,
        None,
    )
    .await
    .expect("write the buffer");

    let task_store: Arc<dyn ImmutableStore> = store.clone();
    let task_path = path.clone();
    let (written, heap, resident) = measure(store, bound, async move {
        lore_storage::write_from_file(
            task_store,
            partition(),
            &task_path,
            context(),
            WriteOptions::default(),
            None,
            None,
        )
        .await
    })
    .await;
    std::fs::remove_file(&path).expect("remove the file");
    let (address, fragment) = written.expect("write the file");

    println!(
        "file of {} MiB: live heap grew by at most {:.1} MiB, resident memory by {:.1} MiB",
        size / MIB,
        heap as f64 / MIB as f64,
        resident as f64 / MIB as f64
    );
    assert_eq!(address, expected, "the file has the address of its bytes");
    assert_eq!(fragment.size_content, size as u64);
    assert!(
        heap <= bound,
        "a file of {} MiB grew the live heap by {heap} bytes, over the bound of {bound}",
        size / MIB
    );
    assert!(
        resident <= bound,
        "a file of {} MiB grew the resident memory by {resident} bytes, over the bound of {bound}",
        size / MIB
    );
    resident
}

/// A tracked file changed in place at the same length, hashed with `hash_file`
/// against its previous address, as `file stage --scan` hashes it: the chunks
/// before the change are compared with the previous fragment list, then the
/// whole file is cut again for its new hash. Only a window of the file and the
/// chunks the free budget admits are in memory, so the live heap and the
/// resident memory each grow by at most `bound`. The hash is that of the
/// changed bytes cut from one buffer. Returns how much the resident memory
/// grew.
pub async fn changed_file_hash(buffer: Bytes, bound: usize) -> usize {
    let size = buffer.len();
    let dir = std::env::temp_dir().join(format!(
        "lore-storage-heap-budget-{}-hash-{}-mib",
        std::process::id(),
        size / MIB
    ));
    std::fs::create_dir_all(&dir).expect("create the directory");
    let store: Arc<dyn ImmutableStore> = lore_storage::LocalImmutableStore::new(
        Some(dir.join("store")),
        lore_storage::ImmutableStoreSettings::default(),
    )
    .await
    .expect("create the store");
    let path = dir.join("file");
    std::fs::write(&path, &buffer).expect("write the file");
    let (previous, _) = lore_storage::write_from_file(
        store.clone(),
        partition(),
        &path,
        context(),
        WriteOptions::default(),
        None,
        None,
    )
    .await
    .expect("write the file");

    // Change 4 KiB three quarters into the file, at the same length.
    let mut changed = buffer.to_vec();
    let at = size / 4 * 3;
    for byte in &mut changed[at..at + 4096] {
        *byte = !*byte;
    }
    std::fs::write(&path, &changed).expect("change the file");
    let (expected, _) = lore_storage::write_fragmented(
        store.clone(),
        partition(),
        previous.context,
        Bytes::from(changed),
        WriteOptions::default().no_remote_write(),
        true,
        None,
        None,
    )
    .await
    .expect("hash the changed buffer");

    // A delayed flush of the store that starts while the hash runs holds the
    // store until it has written. Remove the directory only after the last
    // hold ends; a flush that starts later finds the store gone.
    let held_store = Arc::downgrade(&store);
    let task_path = path.clone();
    let (hash, heap, resident) = measure_to_end(async move {
        lore_storage::hash_file(
            store,
            partition(),
            &task_path,
            Some(previous),
            Some(size),
            None,
        )
        .await
    })
    .await;
    while held_store.strong_count() > 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    std::fs::remove_dir_all(&dir).expect("remove the directory");
    let hash = hash.expect("hash the changed file");

    println!(
        "changed file of {} MiB hashed: live heap grew by at most {:.1} MiB, resident memory by {:.1} MiB",
        size / MIB,
        heap as f64 / MIB as f64,
        resident as f64 / MIB as f64
    );
    assert_ne!(expected.hash, previous.hash, "the change changes the hash");
    assert_eq!(hash, expected.hash, "the file has the hash of its bytes");
    assert!(
        heap <= bound,
        "hashing a file of {} MiB grew the live heap by {heap} bytes, over the bound of {bound}",
        size / MIB
    );
    assert!(
        resident <= bound,
        "hashing a file of {} MiB grew the resident memory by {resident} bytes, over the bound of {bound}",
        size / MIB
    );
    resident
}

/// Many small buffers through `write_content` at once, as `commit` writes
/// many mapped files: the store holds at most the free budget in copies.
/// Checks that the live heap grows by at most `bound`, and returns how much it
/// grew.
pub async fn many_small_files(
    store: &Arc<HeldStore>,
    buffer: Bytes,
    file_size: usize,
    bound: usize,
) -> usize {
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
    let (written, peak, _) = measure(store, bound, async move {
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
        peak <= bound,
        "{count} files of {} KiB grew the live heap by {peak} bytes, over the bound of {bound}",
        file_size >> 10
    );
    peak
}
