// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![allow(clippy::disallowed_methods)] // The fixture copies immutable objects between two private stores.

use std::sync::Arc;

use lore_base::error::Disconnected;
use lore_base::error::NoRemote;
use lore_base::runtime::LORE_CONTEXT;
use lore_base::types::Address;
use lore_base::types::Context;
use lore_base::types::Hash;
use lore_revision::immutable::read;
use lore_revision::immutable::read_options_from_repository;
use lore_revision::instance::store_current_anchor;
use lore_revision::instance::store_current_anchor_branch;
use lore_revision::node::BLOCK_NODE_COUNT;
use lore_revision::node::Node;
use lore_revision::node::NodeBlock;
use lore_revision::node::NodeFlags;
use lore_revision::node::ROOT_NODE;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryFormat;
use lore_revision::repository::RepositoryWriteToken;
use lore_revision::state::State;
use lore_revision::state::StateError;
use lore_revision::state::collect_new_fragments;
use lore_revision::state::node_discard_patch;
use lore_storage::StoreMatch;
use lore_storage::hash::hash_string;
use lore_transport::ProtocolError;

include!("helper.rs");

async fn add(state: &State, repo: &Arc<RepositoryContext>, name: &str) -> Result<u32, StateError> {
    state
        .node_add(
            repo.clone(),
            ROOT_NODE,
            Node {
                name_hash: hash_string(name),
                flags: NodeFlags::File.as_u32() as u16,
                ..Node::default()
            },
            name,
        )
        .await
}

async fn copy_object(from: &RepositoryContext, to: &RepositoryContext, address: Address) {
    let (header, data) = from
        .immutable_store()
        .get(from.id, address, StoreMatch::MatchFull)
        .await
        .unwrap();
    to.immutable_store()
        .put(to.id, address, header, Some(data), false)
        .await
        .unwrap();
}

#[tokio::test]
async fn replace_with_absent_free_block_preserves_tree_and_successor() {
    let (origin_store, origin_mut, execution) = test_store_create().await.unwrap();
    let (clone_store, clone_mut, _) = test_store_create().await.unwrap();
    LORE_CONTEXT
        .scope(execution, async move {
            let path = generate_tempdir();
            let clone_path = generate_tempdir();
            let token = RepositoryWriteToken::acquire(path.path()).await;
            let clone_token = RepositoryWriteToken::acquire(clone_path.path()).await;
            let id = Context::from(uuid::Uuid::now_v7());
            let origin = Arc::new(
                RepositoryContext::new(
                    Some(path.to_path_buf()),
                    origin_store,
                    origin_mut,
                    id.into(),
                    Default::default(),
                    Err(ProtocolError::from(NoRemote)),
                    Arc::default(),
                    RepositoryFormat::Lore,
                )
                .with_write_token(token.share()),
            );
            let clone = |remote| {
                Arc::new(
                    RepositoryContext::new(
                        Some(clone_path.to_path_buf()),
                        clone_store.clone(),
                        clone_mut.clone(),
                        id.into(),
                        Default::default(),
                        Err(remote),
                        Arc::default(),
                        RepositoryFormat::Lore,
                    )
                    .with_write_token(clone_token.share()),
                )
            };
            let offline = clone(ProtocolError::from(NoRemote));
            // Fill two blocks (the root occupies the first slot). Free the whole second block.
            let state = State::new();
            let count = 2 * BLOCK_NODE_COUNT - 1;
            for i in 0..count {
                add(&state, &origin, &format!("old-{i}")).await.unwrap();
            }
            let before = state.serialize(origin.clone(), &token).await.unwrap();
            let removed = State::deserialize(origin.clone(), before).await.unwrap();
            for node in (BLOCK_NODE_COUNT..=count).rev() {
                node_discard_patch(removed.clone(), origin.clone(), node as u32, |_, _| {})
                    .await
                    .unwrap();
            }
            removed.set_parent_self(before);
            let base = removed.serialize(origin.clone(), &token).await.unwrap();
            let base_state = State::deserialize(origin.clone(), base).await.unwrap();
            let addresses = Address::zero_context_hash(
                base_state.tree(origin.clone()).await.unwrap().hash_node,
            );
            let hashes = read(
                origin.clone(),
                addresses,
                None,
                read_options_from_repository(&origin),
            )
            .await
            .unwrap();
            assert_eq!(hashes.len(), 2 * size_of::<Hash>());
            let freed = Address::zero_context_hash(Hash::from(&hashes[size_of::<Hash>()..]));
            // Start a second store with the reachable state only. Hold back the block-address
            // list initially to prove that its absence is not an optional free-block miss.
            for address in
                collect_new_fragments(origin.clone(), Arc::new(State::new()), base_state, false)
                    .await
                    .unwrap()
            {
                if address != freed && address != addresses {
                    copy_object(&origin, &offline, address).await;
                }
            }
            let state = State::deserialize(offline.clone(), base).await.unwrap();
            assert!(add(&state, &offline, "missing-list").await.is_err());
            copy_object(&origin, &offline, addresses).await;
            let failed = clone(ProtocolError::from(Disconnected));
            let state = State::deserialize(failed.clone(), base).await.unwrap();
            assert!(add(&state, &failed, "failed-remote").await.is_err());
            let state = State::deserialize(offline.clone(), base).await.unwrap();
            for i in 0..BLOCK_NODE_COUNT {
                let node = add(&state, &offline, &format!("new-{i}")).await.unwrap();
                assert_eq!(NodeBlock::index(node), 2);
            }
            state.set_parent_self(base);
            let head = state
                .serialize(offline.clone(), &clone_token)
                .await
                .unwrap();
            store_current_anchor(&offline, head).await.unwrap();
            store_current_anchor_branch(&offline, id).await.unwrap();
            lore_revision::repository::verify::verify(offline.clone(), None, false)
                .await
                .unwrap();
            let successor = State::deserialize(offline.clone(), head).await.unwrap();
            let mut expected: Vec<_> = (0..BLOCK_NODE_COUNT - 1)
                .map(|i| format!("old-{i}"))
                .chain((0..BLOCK_NODE_COUNT).map(|i| format!("new-{i}")))
                .collect();
            let mut actual = Vec::new();
            for node in successor
                .node_children(offline.clone(), ROOT_NODE)
                .await
                .unwrap()
            {
                actual.push(
                    successor
                        .node_name_clone(offline.clone(), node)
                        .await
                        .unwrap(),
                );
            }
            actual.sort();
            expected.sort();
            assert_eq!(actual, expected);
            // When the original block is available again, the successor can still reuse it.
            copy_object(&origin, &offline, freed).await;
            let node = add(&successor, &offline, "successor").await.unwrap();
            assert_eq!(NodeBlock::index(node), 1);
        })
        .await;
}
