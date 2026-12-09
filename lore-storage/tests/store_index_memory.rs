// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! Memory held by the local immutable store's in-memory index. One test in its own binary,
//! because it reads the process-wide count of bytes held in `GrowVec` chunks.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lore_base::types::Address;
use lore_base::types::Context;
use lore_base::types::Partition;
use lore_storage::immutable_store::ImmutableStore;
use lore_storage::local::immutable_store::ImmutableStoreSettings;
use lore_storage::local::immutable_store::LocalImmutableStore;
use lore_storage::options::ReadOptions;
use lore_storage::options::WriteOptions;

/// Bytes one entry needs: the entry itself and its `u32` slot in the sorted index.
const ENTRY_BYTES: usize = 100;

fn partition() -> Partition {
    Partition::from([0x42u8; 16])
}

fn held() -> usize {
    lore_base::allocator::memory_stats().used_bytes
}

async fn open(root: &Path, level: usize) -> Arc<LocalImmutableStore> {
    LocalImmutableStore::new(
        Some(root.to_path_buf()),
        ImmutableStoreSettings {
            initial_fan_out_level: level,
            // A delayed flush holds the store's groups until it has run
            flush_delay_seconds: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

/// Drop the store and wait until background work has released it: its index is then freed,
/// and the bytes held are those before it opened.
async fn close(store: Arc<LocalImmutableStore>, before: usize) {
    store.clone().flush(false).await.unwrap();
    drop(store);
    for _ in 0..1000 {
        if held() == before {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "{} bytes still held after closing the store",
        held() - before
    );
}

fn payload(content: usize) -> Bytes {
    Bytes::from(format!("index memory payload {content:08}").into_bytes())
}

/// Write `contents` distinct contents, each under `contexts` contexts. Entries of one content
/// share a hash and so a bucket, and lie next to each other in its sorted index.
async fn write(
    store: &Arc<LocalImmutableStore>,
    contents: usize,
    contexts: u8,
) -> Vec<(Address, usize)> {
    let mut written = Vec::with_capacity(contents * contexts as usize);
    for content in 0..contents {
        for context in 0..contexts {
            let (address, _) = lore_storage::write::write_content(
                store.clone() as Arc<dyn ImmutableStore>,
                partition(),
                Context::from([context; 16]),
                payload(content),
                WriteOptions::default(),
                None,
                None,
            )
            .await
            .unwrap();
            written.push((address, content));
        }
    }
    written
}

async fn read_all(store: &Arc<LocalImmutableStore>, written: &[(Address, usize)]) {
    for &(address, content) in written {
        let bytes = lore_storage::read::read(
            store.clone() as Arc<dyn ImmutableStore>,
            partition(),
            address,
            None,
            ReadOptions::default(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(bytes, payload(content), "{address}");
    }
}

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn dir(name: &str) -> Dir {
    let path = std::env::temp_dir().join(format!("{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    Dir(path)
}

/// Write, find, flush, reopen and find again; returns the index bytes held after writing and
/// after reopening with every bucket loaded.
async fn round_trip(root: &Path, level: usize, contents: usize, contexts: u8) -> (usize, usize) {
    let before = held();
    let store = open(root, level).await;
    let written = write(&store, contents, contexts).await;
    let after_write = held() - before;
    read_all(&store, &written).await;
    close(store, before).await;

    let store = open(root, level).await;
    read_all(&store, &written).await;
    let after_reopen = held() - before;
    close(store, before).await;
    (after_write, after_reopen)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_holds_entries_not_whole_chunks_per_sparse_bucket() {
    // Level 256: 65536 buckets, so nearly every entry gets a bucket of its own
    const SPARSE: usize = 1024;
    let sparse = dir("store_index_memory_sparse");
    let (after_write, after_reopen) = round_trip(&sparse.0, 256, SPARSE, 1).await;
    for (when, bytes) in [("write", after_write), ("reopen", after_reopen)] {
        assert!(
            bytes >= SPARSE * ENTRY_BYTES,
            "{when}: {bytes} bytes cannot hold {SPARSE} entries"
        );
        assert!(
            bytes <= SPARSE * 512,
            "{when}: {bytes} bytes for {SPARSE} entries in separate buckets, {} per entry",
            bytes / SPARSE
        );
    }

    // Level 1: 256 buckets of about 24 entries, runs of 3 entries with the same hash, past
    // several chunks of both the entries and the sorted index of every bucket
    let dense = dir("store_index_memory_dense");
    let (after_write, after_reopen) = round_trip(&dense.0, 1, 2048, 3).await;
    assert_eq!(after_write, after_reopen);
}
