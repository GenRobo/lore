// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

//! A fragment memory budget set below the size of one fragment.
//!
//! The budget is fixed once for a process, so this file is its own test binary, and every
//! test in it runs under the same budget of 2 KiB: below the minimum cost of a fragment and
//! far below a fragment of `FastCDC`'s ~128 KiB average size. Each write and read must still
//! complete and return the same bytes, because no request asks for more than the whole
//! budget; without that cap the first fragment would wait for ever.

use std::sync::Arc;
use std::sync::Once;
use std::time::Duration;

use bytes::Bytes;
use lore_storage::Address;
use lore_storage::Context;
use lore_storage::ImmutableStore;
use lore_storage::ImmutableStoreSettings;
use lore_storage::LocalImmutableStore;
use lore_storage::Partition;
use lore_storage::ReadOptions;
use lore_storage::WriteOptions;
use rand::RngCore;

const BUDGET_KIB: usize = 2;
const CONTENT_SIZE: usize = 4 * 1024 * 1024;
/// A stalled request never ends; a working one ends in well under a second.
const COMPLETES_WITHIN: Duration = Duration::from_secs(60);

fn set_budget() {
    static SET: Once = Once::new();
    SET.call_once(|| {
        assert!(
            lore_storage::set_fragment_budget_kib(BUDGET_KIB),
            "the budget is set before the first fragment"
        );
    });
    assert_eq!(lore_storage::fragment_budget_kib(), BUDGET_KIB);
    assert!(
        !lore_storage::set_fragment_budget_kib(1024),
        "the budget is fixed once set"
    );
}

async fn store() -> Arc<dyn ImmutableStore> {
    LocalImmutableStore::new(None, ImmutableStoreSettings::default())
        .await
        .expect("in-memory store")
}

fn content(seed: u8) -> Bytes {
    let mut content = vec![0u8; CONTENT_SIZE];
    rand::rng().fill_bytes(&mut content);
    content[0] = seed;
    Bytes::from(content)
}

async fn write(store: &Arc<dyn ImmutableStore>, partition: Partition, content: &Bytes) -> Address {
    let flags = WriteOptions {
        clone_buffer: true,
        ..Default::default()
    };
    let (address, fragment) = tokio::time::timeout(
        COMPLETES_WITHIN,
        lore_storage::write_content(
            store.clone(),
            partition,
            Context::from([0x5Au8; 16]),
            content.clone(),
            flags,
            None,
            None,
        ),
    )
    .await
    .expect("a write under a budget smaller than one fragment stalled")
    .expect("write");
    assert_eq!(fragment.size_content, CONTENT_SIZE as u64);
    address
}

#[tokio::test(flavor = "multi_thread")]
async fn write_and_buffered_read_complete_under_a_budget_below_one_fragment() {
    set_budget();
    let store = store().await;
    let partition = Partition::from([0x31u8; 16]);
    let content = content(1);
    let address = write(&store, partition, &content).await;

    let read = tokio::time::timeout(
        COMPLETES_WITHIN,
        lore_storage::read(
            store,
            partition,
            address,
            None,
            ReadOptions::default(),
            None,
        ),
    )
    .await
    .expect("a buffered read under a budget smaller than one fragment stalled")
    .expect("read");
    assert!(read == content, "the read returns the written bytes");
}

#[tokio::test(flavor = "multi_thread")]
async fn streamed_read_completes_under_a_budget_below_one_fragment() {
    set_budget();
    let store = store().await;
    let partition = Partition::from([0x32u8; 16]);
    let content = content(2);
    let address = write(&store, partition, &content).await;

    let (sender, mut receiver) = tokio::sync::mpsc::channel::<Bytes>(4);
    let collect = lore_base::lore_spawn!(async move {
        let mut streamed = Vec::with_capacity(CONTENT_SIZE);
        while let Some(chunk) = receiver.recv().await {
            streamed.extend_from_slice(&chunk);
        }
        streamed
    });
    let size = tokio::time::timeout(
        COMPLETES_WITHIN,
        lore_storage::read_stream(
            store,
            partition,
            address,
            ReadOptions::default(),
            sender,
            None,
        ),
    )
    .await
    .expect("a streamed read under a budget smaller than one fragment stalled")
    .expect("read stream");
    let streamed = collect.await.expect("collect");
    assert_eq!(size, CONTENT_SIZE as u64);
    assert!(streamed == content, "the stream returns the written bytes");
}
