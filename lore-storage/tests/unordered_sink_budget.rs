// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! The unordered defragment pipeline (`read_into_file` → file or mmap sink)
//! keeps every loaded leaf inside the fragment budget until the sink has
//! written it.
//!
//! The tests drive `defragment_pipeline` through its public API with a store
//! of their own that counts loads, can hold one load back and fail it, and
//! counts the payloads it has handed out that are still alive. A test makes
//! the budget small by holding the rest of the process budget itself, and
//! stalls the file sink by holding the lock of the sink's file. The tests
//! share the process budget, so they run one at a time.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use lore_storage::Address;
use lore_storage::Context;
use lore_storage::DefragmentSink;
use lore_storage::Fragment;
use lore_storage::FragmentFlags;
use lore_storage::FragmentReference;
use lore_storage::Hash;
use lore_storage::ImmutableStore;
use lore_storage::Partition;
use lore_storage::ReadOptions;
use lore_storage::StorageError;
use lore_storage::StoreError;
use lore_storage::StoreMatch;
use lore_storage::StoreObliterateStats;
use lore_storage::StoreQueryResult;
use lore_storage::defragment::WritableMapping;
use lore_storage::defragment::defragment_pipeline;
use lore_storage::defragment::open_file_write;
use lore_storage::defragment::open_mmap_write;
use lore_storage::fragment_limiter;
use lore_storage::fragment_permit_count;
use lore_storage::gc_event::GcEventSinkRef;
use lore_storage::hash_fragment;
use tokio::sync::Mutex;
use tokio::sync::Semaphore;
use tokio::sync::SemaphorePermit;
use tokio::task::JoinHandle;
use zerocopy::IntoBytes;

/// The tests share the process-wide fragment budget.
static SERIAL: Mutex<()> = Mutex::const_new(());

const PARTITION: [u8; 16] = [0x5A; 16];
const CONTEXT: [u8; 16] = [0xA5; 16];

/// Payloads handed out by the store and not dropped yet.
#[derive(Default)]
struct Live {
    count: AtomicUsize,
    bytes: AtomicUsize,
}

/// Owner of one handed-out payload: shares the stored bytes (no copy) and
/// counts itself in [`Live`] until the last `Bytes` that refers to it drops.
struct Tracked {
    data: Arc<[u8]>,
    live: Arc<Live>,
}

impl Tracked {
    fn new(data: Arc<[u8]>, live: &Arc<Live>) -> Self {
        live.count.fetch_add(1, Ordering::SeqCst);
        live.bytes.fetch_add(data.len(), Ordering::SeqCst);
        Self {
            data,
            live: live.clone(),
        }
    }
}

impl AsRef<[u8]> for Tracked {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.live.count.fetch_sub(1, Ordering::SeqCst);
        self.live.bytes.fetch_sub(self.data.len(), Ordering::SeqCst);
    }
}

/// In-memory store of uncompressed leaves.
#[derive(Default)]
struct ScriptedStore {
    leaves: BTreeMap<Hash, Arc<[u8]>>,
    gets: AtomicUsize,
    live: Arc<Live>,
    /// A load of this leaf waits until the semaphore has a permit, then fails.
    failure: std::sync::Mutex<Option<(Hash, Arc<Semaphore>)>>,
}

#[async_trait]
impl ImmutableStore for ScriptedStore {
    async fn exist(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _match_requested: StoreMatch,
    ) -> Result<StoreMatch, StoreError> {
        Err(StoreError::internal("not scripted"))
    }

    async fn exist_batch(
        self: Arc<Self>,
        _partition: Partition,
        _addresses: &[Address],
        _match_requested: StoreMatch,
    ) -> Result<Vec<StoreMatch>, StoreError> {
        Err(StoreError::internal("not scripted"))
    }

    async fn query(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _match_requested: StoreMatch,
    ) -> Result<StoreQueryResult, StoreError> {
        Err(StoreError::internal("not scripted"))
    }

    async fn get(
        self: Arc<Self>,
        _partition: Partition,
        address: Address,
        _match_required: StoreMatch,
    ) -> Result<(Fragment, Bytes), StoreError> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        let gate = match &*self.failure.lock().expect("failure script") {
            Some((hash, gate)) if *hash == address.hash => Some(gate.clone()),
            _ => None,
        };
        if let Some(gate) = gate {
            let _open = gate.acquire().await;
            return Err(StoreError::internal("scripted load failure"));
        }
        let data = self
            .leaves
            .get(&address.hash)
            .ok_or_else(|| StoreError::internal("unknown leaf"))?
            .clone();
        let fragment = leaf_fragment(data.len());
        Ok((fragment, Bytes::from_owner(Tracked::new(data, &self.live))))
    }

    async fn put(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _fragment: Fragment,
        _payload: Option<Bytes>,
        _force: bool,
    ) -> Result<(), StoreError> {
        Err(StoreError::internal("not scripted"))
    }

    async fn obliterate(
        self: Arc<Self>,
        _partition: Partition,
        _address: Address,
        _stats: Arc<StoreObliterateStats>,
    ) -> Result<(), StoreError> {
        Err(StoreError::internal("not scripted"))
    }

    async fn evict(
        self: Arc<Self>,
        _max_capacity: usize,
        _sync_data: bool,
        _sink: Option<GcEventSinkRef>,
    ) -> Result<usize, StoreError> {
        Ok(0)
    }

    async fn compact(
        self: Arc<Self>,
        _max_size: usize,
        _at: Option<usize>,
        _sync_data: bool,
        _sink: Option<GcEventSinkRef>,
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

fn leaf_fragment(len: usize) -> Fragment {
    Fragment {
        flags: 0,
        size_payload: len as u32,
        size_content: len as u64,
    }
}

/// One fragmented content: `leaf_count` leaves of `leaf_size` bytes in a
/// single fragment list.
struct Fixture {
    store: Arc<ScriptedStore>,
    hashes: Vec<Hash>,
    root: Fragment,
    root_payload: Bytes,
    content: Vec<u8>,
}

impl Fixture {
    fn new(leaf_count: usize, leaf_size: usize) -> Self {
        let mut store = ScriptedStore::default();
        let mut hashes = Vec::with_capacity(leaf_count);
        let mut refs = Vec::with_capacity(leaf_count);
        let mut content = Vec::with_capacity(leaf_count * leaf_size);
        for index in 0..leaf_count {
            let mut leaf: Vec<u8> = (0..leaf_size)
                .map(|byte| ((index * 7 + byte) % 251) as u8)
                .collect();
            leaf[..4].copy_from_slice(&(index as u32).to_le_bytes());
            let hash = hash_fragment(leaf_fragment(leaf_size), &leaf).expect("leaf hash");
            refs.push(FragmentReference {
                hash,
                offset_content: (index * leaf_size) as u64,
            });
            hashes.push(hash);
            content.extend_from_slice(&leaf);
            store.leaves.insert(hash, Arc::from(leaf));
        }
        let root_payload = Bytes::copy_from_slice(refs.as_bytes());
        let root = Fragment {
            flags: FragmentFlags::PayloadFragmented.bits(),
            size_payload: root_payload.len() as u32,
            size_content: content.len() as u64,
        };
        Self {
            store: Arc::new(store),
            hashes,
            root,
            root_payload,
            content,
        }
    }

    /// Loads of leaves by the fetch pool. The walker loads the first leaf
    /// once to see that the list is a leaf list; that load is not counted.
    fn leaf_loads(&self) -> usize {
        self.store.gets.load(Ordering::SeqCst).saturating_sub(1)
    }

    fn live_payloads(&self) -> usize {
        self.store.live.count.load(Ordering::SeqCst)
    }

    fn live_payload_bytes(&self) -> usize {
        self.store.live.bytes.load(Ordering::SeqCst)
    }

    /// Runs the pipeline into `sink` on a task of its own.
    fn start(&self, sink: DefragmentSink) -> JoinHandle<Result<(), StorageError>> {
        let store: Arc<dyn ImmutableStore> = self.store.clone();
        let address = Address {
            hash: Hash::default(),
            context: Context::from(CONTEXT),
        };
        lore_base::lore_spawn!(defragment_pipeline(
            store,
            Partition::from(PARTITION),
            address,
            self.root,
            self.root_payload.clone(),
            sink,
            ReadOptions::default().no_verify(),
            None,
        ))
    }
}

/// A file sink whose file the test can lock to stall the writer.
struct FileSink {
    _dir: TempDir,
    path: PathBuf,
    file: Arc<Mutex<tokio::fs::File>>,
}

impl FileSink {
    async fn new(len: usize) -> Self {
        let dir = TempDir::new();
        let path = dir.0.join("out.bin");
        let file = open_file_write(&path, len).await.expect("open output");
        Self {
            _dir: dir,
            path,
            file: Arc::new(Mutex::new(file)),
        }
    }

    fn sink(&self) -> DefragmentSink {
        DefragmentSink::File {
            file: self.file.clone(),
        }
    }

    fn content(&self) -> Vec<u8> {
        std::fs::read(&self.path).expect("read output")
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "lore-unordered-sink-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The process budget, less what the test holds itself.
struct Budget {
    kib: usize,
    _rest: SemaphorePermit<'static>,
}

/// The process budget: what the limiter holds before the first pipeline of the
/// process. Every test takes `SERIAL` and calls `Budget::limit` before it
/// starts a pipeline, so the first use reads an idle limiter, whatever budget
/// the process has.
static PROCESS_BUDGET_KIB: LazyLock<usize> =
    LazyLock::new(|| fragment_limiter().available_permits());

impl Budget {
    /// Leaves `leaves` leaves of `leaf_size` bytes of the process budget for
    /// the pipeline.
    async fn limit(leaves: usize, leaf_size: usize) -> Self {
        let budget_kib = *PROCESS_BUDGET_KIB;
        wait_until("the process budget is free", || {
            fragment_limiter().available_permits() == budget_kib
        })
        .await;
        let kib = leaves * fragment_permit_count(leaf_size) as usize;
        let rest = fragment_limiter()
            .acquire_many((budget_kib - kib) as u32)
            .await
            .expect("hold the rest of the budget");
        Self { kib, _rest: rest }
    }

    fn held_kib(&self) -> usize {
        self.kib - fragment_limiter().available_permits()
    }
}

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Waits until the pipeline, with its sink stalled, has taken the whole
/// budget, then checks that it stays there: exactly `leaves` leaves loaded,
/// each loaded payload alive and inside the budget the pipeline holds. A
/// pipeline that returns a leaf's share before the sink writes it loads past
/// the budget instead.
async fn expect_stalled_at_budget(fixture: &Fixture, budget: &Budget, leaves: usize) {
    wait_until("the stalled pipeline holds the whole budget", || {
        fixture.leaf_loads() > leaves
            || (fixture.leaf_loads() == leaves
                && fixture.live_payloads() == leaves
                && budget.held_kib() == budget.kib)
    })
    .await;
    // Nothing can move while the sink is stalled; give a pipeline that leaks
    // the budget the time to show it.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        fixture.leaf_loads(),
        leaves,
        "leaves loaded while the sink is stalled (budget {} KiB)",
        budget.kib
    );
    assert_eq!(fixture.live_payloads(), leaves, "payloads alive");
    assert!(
        fixture.live_payload_bytes() <= budget.held_kib() * 1024,
        "{} payload bytes alive, but the pipeline holds only {} KiB of budget",
        fixture.live_payload_bytes(),
        budget.held_kib()
    );
}

async fn expect_budget_returned(fixture: &Fixture, budget: &Budget) {
    wait_until("every share and payload is returned", || {
        budget.held_kib() == 0 && fixture.live_payloads() == 0
    })
    .await;
}

/// A sink that stops writing stops the loads at the budget. When it writes
/// again, the whole content arrives and every share returns.
#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_sink_holds_the_loads_to_the_budget() {
    let _serial = SERIAL.lock().await;
    let (leaves, leaf_size, budget_leaves) = (64, 64 * 1024, 8);
    let fixture = Fixture::new(leaves, leaf_size);
    let budget = Budget::limit(budget_leaves, leaf_size).await;
    let output = FileSink::new(fixture.content.len()).await;

    let stall = output.file.lock().await;
    let pipeline = fixture.start(output.sink());
    expect_stalled_at_budget(&fixture, &budget, budget_leaves).await;

    drop(stall);
    pipeline.await.expect("join").expect("pipeline");
    assert_eq!(fixture.leaf_loads(), leaves);
    expect_budget_returned(&fixture, &budget).await;
    assert!(output.content() == fixture.content, "output differs");
}

/// With a budget larger than the data channel, leaves wait in fetch tasks
/// whose send is blocked. Those payloads hold their shares too.
#[tokio::test(flavor = "multi_thread")]
async fn a_blocked_send_keeps_its_share() {
    let _serial = SERIAL.lock().await;
    // 160 leaves in flight: one in the writer, 128 in the data channel and
    // 31 in fetch tasks that wait to send.
    let (leaves, leaf_size, budget_leaves) = (256, 16 * 1024, 160);
    let fixture = Fixture::new(leaves, leaf_size);
    let budget = Budget::limit(budget_leaves, leaf_size).await;
    let output = FileSink::new(fixture.content.len()).await;

    let stall = output.file.lock().await;
    let pipeline = fixture.start(output.sink());
    expect_stalled_at_budget(&fixture, &budget, budget_leaves).await;

    drop(stall);
    pipeline.await.expect("join").expect("pipeline");
    assert_eq!(fixture.leaf_loads(), leaves);
    expect_budget_returned(&fixture, &budget).await;
    assert!(output.content() == fixture.content, "output differs");
}

/// Dropping a pipeline whose sink is stalled stops its loads and returns
/// every share and payload while the sink stays stalled. A new read of the
/// same content then writes all of it.
#[tokio::test(flavor = "multi_thread")]
async fn cancelling_a_stalled_read_returns_its_budget() {
    let _serial = SERIAL.lock().await;
    let (leaves, leaf_size, budget_leaves) = (64, 64 * 1024, 8);
    let fixture = Fixture::new(leaves, leaf_size);
    let budget = Budget::limit(budget_leaves, leaf_size).await;
    let output = FileSink::new(fixture.content.len()).await;

    let stall = output.file.lock().await;
    let pipeline = fixture.start(output.sink());
    expect_stalled_at_budget(&fixture, &budget, budget_leaves).await;

    pipeline.abort();
    assert!(pipeline.await.expect_err("cancelled").is_cancelled());
    expect_budget_returned(&fixture, &budget).await;
    assert_eq!(
        fixture.leaf_loads(),
        budget_leaves,
        "leaves loaded after the read was cancelled"
    );
    drop(stall);

    let again = FileSink::new(fixture.content.len()).await;
    fixture
        .start(again.sink())
        .await
        .expect("join")
        .expect("pipeline after cancel");
    expect_budget_returned(&fixture, &budget).await;
    assert!(again.content() == fixture.content, "output differs");
}

/// A load that fails while the sink is stalled ends the read with its error,
/// stops the other loads and returns every share and payload. Once the leaf
/// loads again, a new read writes all of the content.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_load_ends_the_read_and_returns_its_budget() {
    let _serial = SERIAL.lock().await;
    let (leaves, leaf_size, budget_leaves) = (64, 64 * 1024, 8);
    let fixture = Fixture::new(leaves, leaf_size);
    let budget = Budget::limit(budget_leaves, leaf_size).await;
    let output = FileSink::new(fixture.content.len()).await;
    let gate = Arc::new(Semaphore::new(0));
    *fixture.store.failure.lock().expect("failure script") =
        Some((fixture.hashes[3], gate.clone()));

    let stall = output.file.lock().await;
    let pipeline = fixture.start(output.sink());
    // Leaf 3 waits in its load and holds its share; the 7 others are loaded.
    wait_until("the stalled pipeline holds the whole budget", || {
        fixture.leaf_loads() > budget_leaves
            || (fixture.leaf_loads() == budget_leaves
                && fixture.live_payloads() == budget_leaves - 1
                && budget.held_kib() == budget.kib)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(fixture.leaf_loads(), budget_leaves, "leaves loaded");
    assert_eq!(fixture.live_payloads(), budget_leaves - 1, "payloads alive");
    assert_eq!(budget.held_kib(), budget.kib, "budget held");

    gate.add_permits(1);
    // The failed load returns its share. At most one more leaf can take it
    // before the fetch pool sees the failure; after that it loads nothing
    // more, although the sink has not resumed.
    let cost = fragment_permit_count(leaf_size) as usize;
    wait_until("the failed leaf returns its share", || {
        budget.held_kib() == fixture.live_payloads() * cost
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        fixture.leaf_loads() <= budget_leaves + 1,
        "{} leaves loaded after the failure, before the sink resumed",
        fixture.leaf_loads()
    );

    drop(stall);
    let err = pipeline
        .await
        .expect("join")
        .expect_err("the read must fail");
    assert!(
        matches!(err, StorageError::AddressNotFound(_)),
        "unexpected error: {err}"
    );
    expect_budget_returned(&fixture, &budget).await;
    assert!(
        fixture.leaf_loads() <= budget_leaves + 1,
        "{} leaves loaded after the failure",
        fixture.leaf_loads()
    );

    *fixture.store.failure.lock().expect("failure script") = None;
    let again = FileSink::new(fixture.content.len()).await;
    fixture
        .start(again.sink())
        .await
        .expect("join")
        .expect("pipeline after the failure");
    expect_budget_returned(&fixture, &budget).await;
    assert!(again.content() == fixture.content, "output differs");
}

/// The file sink and the mmap sink both write the whole content when the
/// budget is a small part of it, so each share is used many times.
#[tokio::test(flavor = "multi_thread")]
async fn both_sinks_write_the_whole_content_through_a_small_budget() {
    let _serial = SERIAL.lock().await;
    let (leaves, leaf_size, budget_leaves) = (256, 64 * 1024, 4);
    let fixture = Fixture::new(leaves, leaf_size);
    let budget = Budget::limit(budget_leaves, leaf_size).await;

    let output = FileSink::new(fixture.content.len()).await;
    fixture
        .start(output.sink())
        .await
        .expect("join")
        .expect("file sink");
    expect_budget_returned(&fixture, &budget).await;
    assert!(
        output.content() == fixture.content,
        "file sink output differs"
    );

    let dir = TempDir::new();
    let path = dir.0.join("mapped.bin");
    let (file, mmap) = open_mmap_write(&path, fixture.content.len())
        .await
        .expect("map output");
    fixture
        .start(DefragmentSink::Mmap {
            mapping: Arc::new(WritableMapping::new(mmap)),
        })
        .await
        .expect("join")
        .expect("mmap sink");
    expect_budget_returned(&fixture, &budget).await;
    drop(file);
    let mapped = std::fs::read(&path).expect("read mapped output");
    assert!(mapped == fixture.content, "mmap sink output differs");
    assert_eq!(fixture.leaf_loads(), 2 * leaves + 1);
}
