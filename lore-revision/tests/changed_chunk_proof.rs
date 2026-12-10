// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! A tracked file of its stored size, hashed by `is_file_modified` against the
//! content of its node.
//!
//! When the hash differs, the file is still unmodified if the stored content
//! has the same bytes cut another way, so `is_file_modified` compares all of
//! the stored content with the file. It skips that comparison only if the
//! hash proved that the file differs from a verified stored chunk at the same
//! place. The stored content is read by the comparison from its first chunk;
//! the hash and its proof never read that chunk, so a read of it tells that
//! the comparison ran.
#![allow(clippy::disallowed_methods)] // Test fixture writes; not subject to repository write-token discipline.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use lore_base::error::NoRemote;
use lore_base::runtime::LORE_CONTEXT;
use lore_base::types::Address;
use lore_base::types::Context;
use lore_base::types::Fragment;
use lore_base::types::FragmentFlags;
use lore_base::types::FragmentReference;
use lore_base::types::Hash;
use lore_base::types::Partition;
use lore_revision::immutable;
use lore_revision::node::Node;
use lore_revision::node::NodeFlags;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryFormat;
use lore_revision::state::is_file_modified;
use lore_revision::util::path::RelativePath;
use lore_storage::ImmutableStore;
use lore_storage::ReadOptions;
use lore_storage::StoreError;
use lore_storage::StoreMatch;
use lore_storage::StoreObliterateStats;
use lore_storage::StoreQueryResult;
use lore_storage::TypedBytes;
use lore_storage::WriteOptions;
use lore_transport::ProtocolError;
use zerocopy::IntoBytes;

include!("helper.rs");

/// Larger than one read window of the hash, and not a multiple of a chunk.
const SIZE: usize = (9 << 20) + 5;
/// Where 4 KiB of the file change: three quarters in.
const CHANGED_AT: usize = SIZE / 4 * 3;
/// Leaves of the layouts built here.
const LEAF: usize = 64 << 10;
const FILE: &str = "big.bin";

/// The local store, which records the hashes read and fails to read one.
struct ProbeStore {
    inner: Arc<dyn ImmutableStore>,
    read: Mutex<HashSet<Hash>>,
    unreadable: Mutex<Option<Hash>>,
}

impl ProbeStore {
    fn was_read(&self, hash: Hash) -> bool {
        self.read.lock().unwrap().contains(&hash)
    }
}

#[async_trait]
impl ImmutableStore for ProbeStore {
    async fn exist(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
        match_requested: StoreMatch,
    ) -> Result<StoreMatch, StoreError> {
        self.inner
            .clone()
            .exist(partition, address, match_requested)
            .await
    }

    async fn exist_batch(
        self: Arc<Self>,
        partition: Partition,
        addresses: &[Address],
        match_requested: StoreMatch,
    ) -> Result<Vec<StoreMatch>, StoreError> {
        self.inner
            .clone()
            .exist_batch(partition, addresses, match_requested)
            .await
    }

    async fn query(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
        match_requested: StoreMatch,
    ) -> Result<StoreQueryResult, StoreError> {
        self.inner
            .clone()
            .query(partition, address, match_requested)
            .await
    }

    async fn get(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
        match_required: StoreMatch,
    ) -> Result<(Fragment, Bytes), StoreError> {
        self.read.lock().unwrap().insert(address.hash);
        if *self.unreadable.lock().unwrap() == Some(address.hash) {
            return Err(StoreError::internal("unreadable chunk"));
        }
        self.inner
            .clone()
            .get(partition, address, match_required)
            .await
    }

    async fn put(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
        fragment: Fragment,
        payload: Option<Bytes>,
        force: bool,
    ) -> Result<(), StoreError> {
        self.inner
            .clone()
            .put(partition, address, fragment, payload, force)
            .await
    }

    async fn obliterate(
        self: Arc<Self>,
        partition: Partition,
        address: Address,
        stats: Arc<StoreObliterateStats>,
    ) -> Result<(), StoreError> {
        self.inner
            .clone()
            .obliterate(partition, address, stats)
            .await
    }

    async fn evict(
        self: Arc<Self>,
        max_capacity: usize,
        sync_data: bool,
        sink: Option<lore_storage::gc_event::GcEventSinkRef>,
    ) -> Result<usize, StoreError> {
        self.inner
            .clone()
            .evict(max_capacity, sync_data, sink)
            .await
    }

    async fn compact(
        self: Arc<Self>,
        max_size: usize,
        at: Option<usize>,
        sync_data: bool,
        sink: Option<lore_storage::gc_event::GcEventSinkRef>,
    ) -> Result<Option<usize>, StoreError> {
        self.inner
            .clone()
            .compact(max_size, at, sync_data, sink)
            .await
    }

    async fn compact_resume_at(self: Arc<Self>) -> Option<usize> {
        self.inner.clone().compact_resume_at().await
    }

    async fn compact_stop(self: Arc<Self>) {
        self.inner.clone().compact_stop().await;
    }

    fn max_query_batch(&self) -> Option<usize> {
        self.inner.max_query_batch()
    }

    async fn flush(self: Arc<Self>, sync_data: bool) -> Result<(), StoreError> {
        self.inner.clone().flush(sync_data).await
    }

    async fn verify(self: Arc<Self>, heal: bool) -> Result<(), StoreError> {
        self.inner.clone().verify(heal).await
    }
}

/// Pseudo-random bytes, the same in every run.
fn content() -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    (0..SIZE)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// `content` with 4 KiB changed in place at `at`.
fn changed(mut content: Vec<u8>, at: usize) -> Vec<u8> {
    for byte in &mut content[at..at + 4096] {
        *byte = !*byte;
    }
    content
}

/// Run `test` with a repository in a new directory over a [`ProbeStore`].
async fn with_repository<F, Fut>(test: F)
where
    F: FnOnce(Arc<RepositoryContext>, Arc<ProbeStore>, std::path::PathBuf) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let tempdir = generate_tempdir();
    let dir = tempdir.path().to_path_buf();
    let (inner, mutable_store, execution) = test_store_create().await.expect("create the stores");
    LORE_CONTEXT
        .scope(execution, async move {
            let store = Arc::new(ProbeStore {
                inner,
                read: Mutex::default(),
                unreadable: Mutex::default(),
            });
            let repository = Arc::new(RepositoryContext::new(
                Some(dir.clone()),
                store.clone(),
                mutable_store,
                rand::random(),
                lore_revision::instance::InstanceId::default(),
                Err(ProtocolError::from(NoRemote)),
                Arc::default(),
                RepositoryFormat::Lore,
            ));
            test(repository, store, dir).await;
        })
        .await;
}

/// Write `content` to the file and store it as Lore writes a file.
async fn store_written(
    repository: &Arc<RepositoryContext>,
    dir: &Path,
    context: Context,
    content: &[u8],
) -> Address {
    let path = dir.join(FILE);
    std::fs::write(&path, content).expect("write the file");
    immutable::write_from_file(repository.clone(), &path, context, WriteOptions::default())
        .await
        .expect("store the file")
        .0
}

/// Store each [`LEAF`] bytes of `content` as a chunk.
async fn store_leaves(
    repository: &Arc<RepositoryContext>,
    context: Context,
    content: &[u8],
) -> Vec<FragmentReference> {
    let mut references = Vec::new();
    for (index, leaf) in content.chunks(LEAF).enumerate() {
        let hash = Hash::hash_buffer(leaf);
        let fragment = Fragment {
            flags: FragmentFlags::PayloadStoredLocal.bits(),
            size_payload: leaf.len() as u32,
            size_content: leaf.len() as u64,
        };
        immutable::store_raw(
            repository.clone(),
            Address { hash, context },
            fragment,
            Bytes::copy_from_slice(leaf),
            true,
            false,
        )
        .await
        .expect("store a chunk");
        references.push(FragmentReference {
            hash,
            offset_content: (index * LEAF) as u64,
        });
    }
    references
}

/// Store a list of `references` that holds `content_size` bytes.
async fn store_list(
    repository: &Arc<RepositoryContext>,
    context: Context,
    references: &[FragmentReference],
    content_size: usize,
) -> Hash {
    let list = Bytes::copy_from_slice(references.as_bytes());
    let hash = Hash::hash_buffer(&list);
    let fragment = Fragment {
        flags: FragmentFlags::PayloadStoredLocal.bits() | FragmentFlags::PayloadFragmented.bits(),
        size_payload: list.len() as u32,
        size_content: content_size as u64,
    };
    immutable::store_raw(
        repository.clone(),
        Address { hash, context },
        fragment,
        list,
        true,
        false,
    )
    .await
    .expect("store a fragment list");
    hash
}

/// Store `content` as chunks of [`LEAF`] bytes under two lists: one of all
/// chunks but the last two, and one of the last two (at most 128 KiB). Lore
/// writes such a list when a file has more chunks than one list holds. The
/// short list has the size of a chunk, so the hash takes it for a chunk and
/// cannot match it.
async fn store_two_lists(
    repository: &Arc<RepositoryContext>,
    context: Context,
    content: &[u8],
) -> (Address, Vec<FragmentReference>) {
    let leaves = store_leaves(repository, context, content).await;
    let (head, tail) = leaves.split_at(leaves.len() - 2);
    let tail_offset = tail[0].offset_content;
    let root = [
        FragmentReference {
            hash: store_list(repository, context, head, tail_offset as usize).await,
            offset_content: 0,
        },
        FragmentReference {
            hash: store_list(
                repository,
                context,
                tail,
                content.len() - tail_offset as usize,
            )
            .await,
            offset_content: tail_offset,
        },
    ];
    let hash = store_list(repository, context, &root, content.len()).await;
    (Address { hash, context }, leaves)
}

/// The chunks of the list at `address`, which has no lists under it.
async fn leaves_of(
    repository: &Arc<RepositoryContext>,
    address: Address,
) -> Vec<FragmentReference> {
    let (_, list) = lore_storage::load_fragment(
        repository.immutable_store(),
        repository.id,
        address,
        ReadOptions::default(),
        None,
    )
    .await
    .expect("load the fragment list");
    let list = list.to_aligned::<FragmentReference>();
    list.as_type_slice::<FragmentReference>().to_vec()
}

/// The chunk of `leaves` that holds `offset`.
fn leaf_at(leaves: &[FragmentReference], offset: usize) -> Hash {
    leaves
        .iter()
        .rev()
        .find(|leaf| leaf.offset_content <= offset as u64)
        .expect("a chunk at the offset")
        .hash
}

/// Write `content` to the file and check it against `address`: whether it is
/// modified, its hash, and whether the full comparison read `first_leaf`.
async fn check(
    repository: &Arc<RepositoryContext>,
    store: &ProbeStore,
    dir: &Path,
    address: Address,
    content: &[u8],
    first_leaf: Hash,
) -> (bool, Hash, bool) {
    std::fs::write(dir.join(FILE), content).expect("write the file");
    let node = Node {
        flags: NodeFlags::File.bits(),
        size: SIZE as u64,
        address,
        ..Default::default()
    };
    check_file(repository, store, dir, &node, first_leaf).await
}

/// Check the file as it is against `node`: whether it is modified, its hash,
/// and whether the full comparison read `first_leaf`.
async fn check_file(
    repository: &Arc<RepositoryContext>,
    store: &ProbeStore,
    dir: &Path,
    node: &Node,
    first_leaf: Hash,
) -> (bool, Hash, bool) {
    let metadata = std::fs::metadata(dir.join(FILE)).expect("file metadata");
    let (mtime, size) = lore_revision::util::fs::file_mtime_and_size(&metadata);
    store.read.lock().unwrap().clear();
    let (modified, hash) = is_file_modified(
        repository.clone(),
        node,
        mtime,
        size,
        &RelativePath::new_from_initial_path(FILE).unwrap(),
        true,
    )
    .await
    .expect("check the file");
    (modified, hash, store.was_read(first_leaf))
}

/// The hash of `content` with no previous address.
async fn hash_of(repository: &Arc<RepositoryContext>, dir: &Path, content: &[u8]) -> Hash {
    let path = dir.join("expected.bin");
    std::fs::write(&path, content).expect("write the file");
    immutable::hash_file(repository.clone(), &path, None, None)
        .await
        .expect("hash the file")
}

#[tokio::test]
async fn changed_bytes_at_a_stored_chunk_are_modified_without_the_full_comparison() {
    with_repository(|repository, store, dir| async move {
        let context: Context = rand::random();
        let first = content();
        let address = store_written(&repository, &dir, context, &first).await;
        let first_leaf = leaves_of(&repository, address).await[0].hash;
        let second = changed(first, CHANGED_AT);
        let expected = hash_of(&repository, &dir, &second).await;

        let (modified, hash, compared) =
            check(&repository, &store, &dir, address, &second, first_leaf).await;
        assert!(modified, "the changed file is modified");
        assert_eq!(hash, expected, "the hash of the changed file");
        assert!(!compared, "the stored content was compared in full");
    })
    .await;
}

#[tokio::test]
async fn changed_bytes_under_a_long_list_are_modified_without_the_full_comparison() {
    with_repository(|repository, store, dir| async move {
        let context: Context = rand::random();
        let first = content();
        let (address, leaves) = store_two_lists(&repository, context, &first).await;
        let second = changed(first, CHANGED_AT);
        let expected = hash_of(&repository, &dir, &second).await;

        let (modified, hash, compared) =
            check(&repository, &store, &dir, address, &second, leaves[0].hash).await;
        assert!(modified, "the changed file is modified");
        assert_eq!(hash, expected, "the hash of the changed file");
        assert!(!compared, "the stored content was compared in full");
    })
    .await;
}

/// One working file, unchanged on disk, checked against the nodes of the
/// same path in two revisions. The first revision has other bytes, stored as
/// Lore writes a file, so the file is proven modified. The second has the
/// same bytes cut another way, so the file is unmodified, and only the full
/// comparison can tell it: what the first check proved must not count here.
#[tokio::test]
async fn proof_against_one_revision_does_not_decide_another() {
    with_repository(|repository, store, dir| async move {
        let first = content();
        let working = changed(first.clone(), CHANGED_AT);
        let older = store_written(&repository, &dir, rand::random(), &first).await;
        let older_first_leaf = leaves_of(&repository, older).await[0].hash;
        let (newer, newer_leaves) = store_two_lists(&repository, rand::random(), &working).await;
        std::fs::write(dir.join(FILE), &working).expect("write the file");
        let node = |parent, name_hash, address| Node {
            flags: NodeFlags::File.bits(),
            parent,
            name_hash,
            size: SIZE as u64,
            address,
            ..Default::default()
        };
        let older_node = node(1, 0x0123_4567_89ab_cdef, older);
        let newer_node = node(7, 0xfedc_ba98_7654_3210, newer);

        let (modified, _, compared) =
            check_file(&repository, &store, &dir, &older_node, older_first_leaf).await;
        assert!(modified, "the file is modified from the older revision");
        assert!(!compared, "the older content was compared in full");

        let (modified, hash, compared) =
            check_file(&repository, &store, &dir, &newer_node, newer_leaves[0].hash).await;
        assert!(!modified, "the file is modified from the newer revision");
        assert_ne!(hash, newer.hash, "the file is cut as the newer content");
        assert!(compared, "the newer content was not compared");
    })
    .await;
}

#[tokio::test]
async fn unchanged_bytes_cut_another_way_are_equal_by_the_full_comparison() {
    with_repository(|repository, store, dir| async move {
        let context: Context = rand::random();
        let first = content();
        let (address, leaves) = store_two_lists(&repository, context, &first).await;

        let (modified, hash, compared) =
            check(&repository, &store, &dir, address, &first, leaves[0].hash).await;
        assert!(!modified, "the same bytes are modified");
        assert_ne!(hash, address.hash, "the file is cut as the stored content");
        assert!(compared, "the stored content was not compared");
    })
    .await;
}

#[tokio::test]
async fn changed_bytes_under_a_short_list_are_compared_in_full() {
    with_repository(|repository, store, dir| async move {
        let context: Context = rand::random();
        let first = content();
        let (address, leaves) = store_two_lists(&repository, context, &first).await;
        let second = changed(first, SIZE - LEAF);

        let (modified, _, compared) =
            check(&repository, &store, &dir, address, &second, leaves[0].hash).await;
        assert!(modified, "the changed file is modified");
        assert!(compared, "the stored content was not compared");
    })
    .await;
}

#[tokio::test]
async fn changed_bytes_at_a_missing_chunk_are_compared_in_full() {
    with_repository(|repository, store, dir| async move {
        let context: Context = rand::random();
        let first = content();
        let address = store_written(&repository, &dir, context, &first).await;
        let leaves = leaves_of(&repository, address).await;
        store
            .inner
            .clone()
            .obliterate(
                repository.id,
                Address {
                    context,
                    hash: leaf_at(&leaves, CHANGED_AT),
                },
                Arc::default(),
            )
            .await
            .expect("remove the chunk");
        let second = changed(first, CHANGED_AT);

        let (modified, _, compared) =
            check(&repository, &store, &dir, address, &second, leaves[0].hash).await;
        assert!(modified, "the changed file is modified");
        assert!(compared, "the stored content was not compared");
    })
    .await;
}

#[tokio::test]
async fn changed_bytes_at_an_unreadable_chunk_are_compared_in_full() {
    with_repository(|repository, store, dir| async move {
        let context: Context = rand::random();
        let first = content();
        let address = store_written(&repository, &dir, context, &first).await;
        let leaves = leaves_of(&repository, address).await;
        *store.unreadable.lock().unwrap() = Some(leaf_at(&leaves, CHANGED_AT));
        let second = changed(first, CHANGED_AT);

        let (modified, _, compared) =
            check(&repository, &store, &dir, address, &second, leaves[0].hash).await;
        assert!(modified, "the changed file is modified");
        assert!(compared, "the stored content was not compared");
    })
    .await;
}

#[tokio::test]
async fn changed_bytes_against_another_context_are_compared_in_full() {
    with_repository(|repository, store, dir| async move {
        let context: Context = rand::random();
        let first = content();
        let stored = store_written(&repository, &dir, context, &first).await;
        let leaves = leaves_of(&repository, stored).await;
        // The node names the same content in a context its chunks are not stored in.
        let address = Address {
            context: rand::random(),
            hash: stored.hash,
        };
        let second = changed(first, CHANGED_AT);

        let (modified, _, compared) =
            check(&repository, &store, &dir, address, &second, leaves[0].hash).await;
        assert!(modified, "the changed file is modified");
        assert!(compared, "the stored content was not compared");
    })
    .await;
}
