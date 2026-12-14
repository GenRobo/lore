// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use bytes::BytesMut;
use lore_transport::StorageSession;
use memmap2::MmapMut;
use tokio::fs::File;
use tokio::io::AsyncSeekExt;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::channel;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;
use tokio_util::task::AbortOnDropHandle;

use crate::concurrency::FRAGMENT_MINIMUM_COST_KIB;
use crate::concurrency::fragment_budget_kib;
use crate::concurrency::fragment_limiter_owned;
use crate::concurrency::fragment_permit_count;
use crate::concurrency::permit_count_within_budget;
use crate::error::StorageError;
use crate::fragment_flags::FragmentFlags;
use crate::immutable_store::ImmutableStore;
use crate::options::ReadOptions;
use crate::read::load_fragment;
use crate::typed_bytes::TypedBytes;
use crate::types::Address;
use crate::types::Context;
use crate::types::Fragment;
use crate::types::FragmentReference;
use crate::types::Hash;
use crate::types::Partition;

/// Target for the streaming defragmentation pipeline.
#[derive(Clone)]
pub enum DefragmentSink {
    /// Write at offset to a memory-mapped file (unordered, concurrent writes).
    Mmap { mapping: Arc<WritableMapping> },
    /// Write at offset to a file via seek+write (unordered, mutex-serialized).
    File { file: Arc<Mutex<File>> },
    /// Stream buffers in content order to a caller-provided channel. The
    /// stream holds all slots of the channel but one, and the fragment budget
    /// for each buffer until the receiver takes it.
    Stream { sender: Sender<Bytes> },
}

/// A writable mapping of a file that the pipeline copies leaves into.
///
/// The sink and every copy into the mapping hold an `Arc` to it, so the file stays mapped
/// until the last copy has ended. A copy on a blocking thread cannot be stopped: when the
/// read that started it is dropped, the copy still ends on its own, and writes to a mapping
/// that is still there.
pub struct WritableMapping {
    ptr: *mut u8,
    len: usize,
    /// What keeps `ptr..ptr + len` mapped: the file's map, or a test's stand-in.
    _owner: Box<dyn Send + Sync>,
    /// Called on the copying thread before each copy, so a test can hold a copy that runs.
    #[cfg(test)]
    before_copy: Option<Box<dyn Fn() + Send + Sync>>,
}

// SAFETY: `ptr` points into the mapping that `_owner` keeps for as long as this value
// exists, and `MmapMut` is `Send` and `Sync`. The bytes are written only through
// `copy_to`, whose callers write disjoint ranges.
unsafe impl Send for WritableMapping {}
unsafe impl Sync for WritableMapping {}

impl WritableMapping {
    /// Take `mmap` as the mapping to copy into. It is unmapped when the last holder drops it.
    pub fn new(mut mmap: MmapMut) -> Self {
        let ptr = mmap.as_mut_ptr();
        let len = mmap.len();
        Self {
            ptr,
            len,
            _owner: Box::new(mmap),
            #[cfg(test)]
            before_copy: None,
        }
    }

    /// Copy `src` to `offset` in the mapping.
    ///
    /// # Safety
    ///
    /// `offset + src.len()` is at most the mapping's length, and no other copy writes any of
    /// these bytes at the same time.
    unsafe fn copy_to(&self, offset: usize, src: &[u8]) {
        debug_assert!(
            offset
                .checked_add(src.len())
                .is_some_and(|end| end <= self.len)
        );
        #[cfg(test)]
        if let Some(before_copy) = &self.before_copy {
            before_copy();
        }
        // SAFETY: the caller keeps the range inside the mapping and apart from other copies,
        // and `self` keeps the mapping.
        unsafe { std::ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.add(offset), src.len()) }
    }
}

/// Leaf fragment reference yielded by the tree walker to the fetch pool.
#[cfg_attr(test, derive(Debug))]
struct LeafReference {
    hash: Hash,
    offset_content: u64,
    expected_size: u64,
    context: Context,
}

/// A loaded leaf on its way from the unordered fetch pool to a file or mmap
/// sink.
///
/// `permit` is the leaf's share of the fragment budget, taken before the
/// load. The sink drops it only after the payload is in the file or the
/// mapping, so a payload that waits in a fetch task, in the data channel or
/// in the sink is counted in the budget. Dropping the message (for example
/// when a stage stops on an error or is cancelled) returns the share.
struct SinkWrite {
    offset: usize,
    payload: Bytes,
    permit: OwnedSemaphorePermit,
}

/// Channel capacity for leaf references from walker to fetch pool.
const PIPELINE_LEAF_CHANNEL_SIZE: usize = 512;

/// Channel capacity for fetched data from fetch pool to write sink. Every
/// entry holds its leaf's share of the fragment budget.
const PIPELINE_DATA_CHANNEL_SIZE: usize = 128;

/// Prefetch window for intermediate fragment loading at each tree level.
const PIPELINE_WALKER_LOOKAHEAD: usize = 8;

/// Maximum recursion depth when walking an intermediate fragment tree.
/// A legitimate tree for even petabyte-scale content only needs a handful of
/// levels (6553 refs per intermediate × 256 KiB leaves = 1.6 GiB per
/// intermediate; three levels already reach multi-petabyte). Bounding the
/// recursion prevents a hostile peer from forcing a large number of fragment
/// fetches on a deeply nested tree.
const MAX_FRAGMENT_TREE_DEPTH: usize = 8;

/// Walks the fragment tree depth-first with prefetch pipelining, yielding leaf
/// fragment references into the provided channel.
#[allow(clippy::too_many_arguments)]
async fn walk_fragment_tree(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    address: Address,
    fragment: Fragment,
    source_buffer: Bytes,
    leaf_tx: Sender<LeafReference>,
    options: ReadOptions,
    remote_session: Option<Arc<StorageSession>>,
) -> Result<(), StorageError> {
    debug_assert!(
        (fragment.flags & FragmentFlags::PayloadFragmented) == FragmentFlags::PayloadFragmented
    );

    let payload_size = fragment.size_payload as usize;
    if source_buffer.len() < payload_size {
        return Err(StorageError::internal("insufficient buffer"));
    }

    let source_buffer = source_buffer.to_aligned::<FragmentReference>();
    let fragment_list = source_buffer.as_type_slice::<FragmentReference>();
    let total_content_size = fragment.size_content as usize;

    walk_fragment_level(
        store,
        partition,
        address.context,
        fragment_list,
        total_content_size,
        &leaf_tx,
        options,
        remote_session,
        0,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn walk_fragment_level(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    fragment_list: &[FragmentReference],
    total_content_size: usize,
    leaf_tx: &Sender<LeafReference>,
    options: ReadOptions,
    remote_session: Option<Arc<StorageSession>>,
    depth: usize,
) -> Result<(), StorageError> {
    if depth > MAX_FRAGMENT_TREE_DEPTH {
        return Err(StorageError::internal(format!(
            "fragment tree recursion depth exceeded {MAX_FRAGMENT_TREE_DEPTH}"
        )));
    }

    if fragment_list.is_empty() {
        return Ok(());
    }

    let base_offset = fragment_list[0].offset_content;

    // Peek at the first entry to determine if this level is intermediate or leaf
    let first_address = Address {
        context,
        hash: fragment_list[0].hash,
    };
    let (first_frag, first_buf) = load_fragment(
        store.clone(),
        partition,
        first_address,
        options,
        remote_session.clone(),
    )
    .await?;

    if (first_frag.flags & FragmentFlags::PayloadFragmented) == FragmentFlags::PayloadFragmented {
        walk_intermediate_level(
            store,
            partition,
            context,
            fragment_list,
            first_frag,
            first_buf,
            leaf_tx,
            options,
            remote_session,
            depth,
        )
        .await
    } else {
        drop(first_buf);
        walk_leaf_level(
            fragment_list,
            total_content_size,
            base_offset,
            context,
            leaf_tx,
        )
        .await
    }
}

/// Yields all entries in a leaf-level fragment list as `LeafReference`.
///
/// Uses checked arithmetic on `offset_content` so a peer-supplied list with
/// non-increasing offsets, offsets outside the content window, or a total
/// span that overflows u64 fails with a clear error rather than producing a
/// wrapped `expected_size` that would blow up downstream permit accounting
/// or mmap writes.
async fn walk_leaf_level(
    fragment_list: &[FragmentReference],
    total_content_size: usize,
    base_offset: u64,
    context: Context,
    leaf_tx: &Sender<LeafReference>,
) -> Result<(), StorageError> {
    let content_end = base_offset
        .checked_add(total_content_size as u64)
        .ok_or_else(|| {
            StorageError::internal("fragment list base_offset + total_content_size overflows u64")
        })?;

    for (i, frag_ref) in fragment_list.iter().enumerate() {
        let next_offset = if i + 1 < fragment_list.len() {
            fragment_list[i + 1].offset_content
        } else {
            content_end
        };
        let expected_content_size = next_offset
            .checked_sub(frag_ref.offset_content)
            .ok_or_else(|| {
                StorageError::internal(
                    "fragment list offset_content is not strictly increasing inside content window",
                )
            })?;
        if expected_content_size > crate::FRAGMENT_SIZE_THRESHOLD as u64 {
            return Err(StorageError::internal(format!(
                "fragment list chunk size {expected_content_size} exceeds FRAGMENT_SIZE_THRESHOLD {}",
                crate::FRAGMENT_SIZE_THRESHOLD
            )));
        }
        if expected_content_size == 0 {
            return Err(StorageError::internal("fragment list chunk has zero size"));
        }

        let leaf = LeafReference {
            hash: frag_ref.hash,
            offset_content: frag_ref.offset_content,
            expected_size: expected_content_size,
            context,
        };
        if leaf_tx.send(leaf).await.is_err() {
            break;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn walk_intermediate_level(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    fragment_list: &[FragmentReference],
    first_frag: Fragment,
    first_buf: Bytes,
    leaf_tx: &Sender<LeafReference>,
    options: ReadOptions,
    remote_session: Option<Arc<StorageSession>>,
    depth: usize,
) -> Result<(), StorageError> {
    // Parse the already-loaded first entry
    let first_content_size = first_frag.size_content as usize;
    let first_payload_size = first_frag.size_payload as usize;
    if first_buf.len() < first_payload_size {
        return Err(StorageError::internal("insufficient buffer"));
    }
    let first_buffer = first_buf.to_aligned::<FragmentReference>();
    let first_list = first_buffer.as_type_slice::<FragmentReference>();

    if first_list.is_empty() {
        return Ok(());
    }

    // Determine sub-level type by peeking at the first child
    let peek_address = Address {
        context,
        hash: first_list[0].hash,
    };
    let (peek_frag, peek_buf) = load_fragment(
        store.clone(),
        partition,
        peek_address,
        options,
        remote_session.clone(),
    )
    .await?;
    let children_are_leaves =
        (peek_frag.flags & FragmentFlags::PayloadFragmented) != FragmentFlags::PayloadFragmented;
    drop(peek_buf);

    // Process first entry
    let first_base_offset = first_list[0].offset_content;
    let mut result = if children_are_leaves {
        walk_leaf_level(
            first_list,
            first_content_size,
            first_base_offset,
            context,
            leaf_tx,
        )
        .await
    } else {
        Box::pin(walk_fragment_level(
            store.clone(),
            partition,
            context,
            first_list,
            first_content_size,
            leaf_tx,
            options,
            remote_session.clone(),
            depth + 1,
        ))
        .await
    };

    if fragment_list.len() <= 1 || result.is_err() {
        return result;
    }

    // Prefetch remaining intermediate entries
    let (prefetch_tx, mut prefetch_rx) =
        channel::<JoinHandle<Result<(Fragment, Bytes), StorageError>>>(PIPELINE_WALKER_LOOKAHEAD);

    let launcher: JoinHandle<Result<(), StorageError>> = {
        let store = store.clone();
        let remote_session = remote_session.clone();
        let remaining: Vec<FragmentReference> = fragment_list[1..].to_vec();
        lore_base::lore_spawn!(async move {
            for frag_ref in &remaining {
                let subaddress = Address {
                    context,
                    hash: frag_ref.hash,
                };
                let store = store.clone();
                let remote_session = remote_session.clone();
                let handle: JoinHandle<Result<(Fragment, Bytes), StorageError>> =
                    lore_base::lore_spawn!(async move {
                        load_fragment(store, partition, subaddress, options, remote_session).await
                    });

                if prefetch_tx.send(handle).await.is_err() {
                    break;
                }
            }
            Ok(())
        })
    };

    while let Some(handle) = prefetch_rx.recv().await {
        let (sub_frag, sub_buf) = match handle
            .await
            .map_err(|e| StorageError::internal_with_context(e, "load task join"))
            .and_then(|r| r)
        {
            Ok(v) => v,
            Err(e) => {
                result = result.and(Err(e));
                continue;
            }
        };
        if result.is_err() {
            continue;
        }

        let sub_payload_size = sub_frag.size_payload as usize;
        if sub_buf.len() < sub_payload_size {
            result = result.and(Err(StorageError::internal("insufficient buffer")));
            continue;
        }

        let sub_buffer = sub_buf.to_aligned::<FragmentReference>();
        let sub_list = sub_buffer.as_type_slice::<FragmentReference>();
        let sub_content_size = sub_frag.size_content as usize;

        let subresult = if children_are_leaves {
            let sub_base_offset = if sub_list.is_empty() {
                0
            } else {
                sub_list[0].offset_content
            };
            walk_leaf_level(
                sub_list,
                sub_content_size,
                sub_base_offset,
                context,
                leaf_tx,
            )
            .await
        } else {
            Box::pin(walk_fragment_level(
                store.clone(),
                partition,
                context,
                sub_list,
                sub_content_size,
                leaf_tx,
                options,
                remote_session.clone(),
                depth + 1,
            ))
            .await
        };
        result = result.and(subresult);
    }

    result.and(
        launcher
            .await
            .map_err(|e| StorageError::internal_with_context(e, "stream queue join"))
            .and_then(|r| r),
    )
}

/// Unordered fetch pool for file/mmap targets.
///
/// Each leaf takes its share of the fragment budget before its load, and the
/// share goes with the payload to the sink in a [`SinkWrite`]. A loaded leaf
/// that waits to be sent, waits in the data channel, or is being written is
/// therefore inside the budget, and a sink slower than the store stops the
/// loads instead of letting the loaded payloads grow to the size of the file.
/// The sink never takes a share, so it always makes progress and returns the
/// shares that the next loads wait for.
async fn fetch_unordered(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    mut leaf_rx: Receiver<LeafReference>,
    data_tx: Sender<SinkWrite>,
    options: ReadOptions,
    remote_session: Option<Arc<StorageSession>>,
) -> Result<(), StorageError> {
    // Leaves must be decompressed here — their content is written at the
    // uncompressed `offset_content` position in the output buffer, and the
    // leaf contiguity check compares `buffer.len()` against that offset
    // delta. A non-decompressed leaf would produce size mismatches or
    // corrupt output. Only raw-load callers (reading a single fragment)
    // may ask for undecompressed payloads; defragmentation always needs
    // decompressed data.
    let options = options.with_decompress();
    let semaphore = fragment_limiter_owned();
    let mut tasks = JoinSet::new();
    let mut result = Ok(());

    while let Some(leaf) = leaf_rx.recv().await {
        // A closed data channel means that the sink has stopped (on an
        // error that it returns itself): loading more leaves is useless.
        if result.is_err() || data_tx.is_closed() {
            break;
        }

        // Wait for the leaf's share. Loads that end meanwhile are collected,
        // so a failed one ends the read without waiting for the sink to
        // return shares.
        let permit_count = fragment_permit_count(leaf.expected_size as usize);
        let acquire = semaphore.clone().acquire_many_owned(permit_count);
        tokio::pin!(acquire);
        let permit = loop {
            tokio::select! {
                biased;
                Some(join_result) = tasks.join_next(), if !tasks.is_empty() => {
                    result = result.and(
                        join_result
                            .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                            .and_then(|r| r),
                    );
                    if result.is_err() {
                        break None;
                    }
                }
                permit = &mut acquire => {
                    break Some(
                        permit.map_err(|e| StorageError::internal_with_context(e, "permit"))?,
                    );
                }
            }
        };
        let Some(permit) = permit else {
            break;
        };

        let tx = data_tx.clone();
        let offset = leaf.offset_content as usize;
        let subaddress = Address {
            context: leaf.context,
            hash: leaf.hash,
        };
        let store = store.clone();
        let remote_session = remote_session.clone();

        let expected_size = leaf.expected_size;
        lore_base::lore_spawn!(tasks, async move {
            let (loaded_fragment, buffer) =
                load_fragment(store, partition, subaddress, options, remote_session).await?;
            // Tier check: the parent list decided this reference was a leaf
            // by peeking at the first child. If a peer mixed an intermediate
            // fragment list into the same level, the "buffer" here is a list
            // of FragmentReferences, not content bytes — writing it at the
            // leaf's offset would silently corrupt the reassembled output.
            if loaded_fragment.flags & FragmentFlags::PayloadFragmented != 0 {
                return Err(StorageError::internal(
                    "expected leaf fragment but peer returned an intermediate fragment list",
                ));
            }
            // Contiguity check: the chunk's actual content size must exactly
            // match what the parent list's offset delta claims. A mismatch
            // means the reassembly would leave a gap or overlap; reject
            // rather than silently corrupt the output.
            if buffer.len() as u64 != expected_size {
                return Err(StorageError::internal(format!(
                    "leaf fragment content size {} does not match expected {expected_size}",
                    buffer.len()
                )));
            }
            // The permit moves with the payload; the sink returns it after
            // the write. A send that waits for room in the channel keeps it.
            tx.send(SinkWrite {
                offset,
                payload: buffer,
                permit,
            })
            .await
            .map_err(|_err| StorageError::internal("stream send failed"))
        });

        // Collect any completed tasks
        while let Some(join_result) = tasks.try_join_next() {
            result = result.and(
                join_result
                    .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                    .and_then(|r| r),
            );
        }
    }

    // Drain remaining tasks. Once the read has failed, stop the loads that are
    // still running or waiting to send, so that their shares and payloads
    // return now instead of after the sink.
    let mut aborted = false;
    loop {
        if result.is_err() && !aborted {
            tasks.abort_all();
            aborted = true;
        }
        let Some(join_result) = tasks.join_next().await else {
            break;
        };
        if matches!(&join_result, Err(e) if e.is_cancelled()) {
            continue;
        }
        result = result.and(
            join_result
                .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                .and_then(|r| r),
        );
    }

    result
}

/// Ordered fetch pool for streaming targets.
async fn fetch_ordered_and_stream(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    leaf_rx: Receiver<LeafReference>,
    sender: Sender<Bytes>,
    options: ReadOptions,
    remote_session: Option<Arc<StorageSession>>,
) -> Result<(), StorageError> {
    // See fetch_unordered: defragmentation leaves are always decompressed.
    let options = options.with_decompress();
    stream_in_order(
        fragment_limiter_owned(),
        fragment_budget_kib(),
        leaf_rx,
        sender,
        move |leaf: LeafReference| {
            let store = store.clone();
            let remote_session = remote_session.clone();
            async move {
                let subaddress = Address {
                    context: leaf.context,
                    hash: leaf.hash,
                };
                let (loaded_fragment, buffer) =
                    load_fragment(store, partition, subaddress, options, remote_session).await?;
                if loaded_fragment.flags & FragmentFlags::PayloadFragmented != 0 {
                    return Err(StorageError::internal(
                        "expected leaf fragment but peer returned an intermediate fragment list",
                    ));
                }
                if buffer.len() as u64 != leaf.expected_size {
                    return Err(StorageError::internal(format!(
                        "leaf fragment content size {} does not match expected {}",
                        buffer.len(),
                        leaf.expected_size
                    )));
                }
                Ok(buffer)
            }
        },
    )
    .await
}

/// A leaf of an ordered stream from the start of its fetch until the consumer
/// receives its buffer: the fetch, aborted if the stream stops first, and the
/// share of the fragment budget that its payload holds.
struct OrderedFetch {
    task: AbortOnDropHandle<Result<Bytes, StorageError>>,
    permit: OwnedSemaphorePermit,
}

/// Sends the payloads of the leaves from `leaf_rx` to `sender` in content
/// order, and fetches ahead with `load` within a budget of `budget_kib`
/// permits of `semaphore`.
///
/// Each leaf takes its share of the budget before its fetch starts, in content
/// order. The share stays with the payload while it is fetched, while it waits
/// for the leaves before it, and while it waits in `sender`'s channel. It is
/// returned when the consumer receives the buffer; from then on the buffer is
/// the consumer's. So the payload that the consumer has not received is at
/// most the budget, or one leaf when a single leaf is larger than the whole
/// budget (its request is capped at the whole budget).
///
/// To see when the consumer receives a buffer, the stream holds every slot of
/// `sender`'s channel but one: one buffer waits there at a time, and its slot
/// is free again once the consumer has taken it.
///
/// Shares are taken in content order, so the next buffer the consumer needs
/// has its share before any later leaf takes one: later fetches that hold the
/// rest of the budget cannot keep a slow first fetch from finishing.
///
/// When the receiver is dropped, or a fetch fails, the queued fetches and the
/// launcher are aborted and their shares returned. A failed fetch ends the
/// stream after the buffers before it, and its error is returned.
async fn stream_in_order<L, F>(
    semaphore: Arc<Semaphore>,
    budget_kib: usize,
    mut leaf_rx: Receiver<LeafReference>,
    sender: Sender<Bytes>,
    load: L,
) -> Result<(), StorageError>
where
    L: Fn(LeafReference) -> F + Send + 'static,
    F: Future<Output = Result<Bytes, StorageError>> + Send + 'static,
{
    let closed = || StorageError::internal("stream send failed");

    // Every queued fetch holds at least the minimum cost, or the whole budget
    // when the budget is below it, so the budget already bounds this queue.
    let max_tasks = (budget_kib / FRAGMENT_MINIMUM_COST_KIB as usize).max(1);
    let (fetch_queue_tx, mut fetch_queue_rx) = channel::<OrderedFetch>(max_tasks);

    // Launcher: take each leaf's share in content order, then start its fetch.
    let launcher = AbortOnDropHandle::new(lore_base::lore_spawn!(async move {
        while let Some(leaf) = leaf_rx.recv().await {
            let permit = semaphore
                .clone()
                .acquire_many_owned(permit_count_within_budget(
                    leaf.expected_size as usize,
                    budget_kib,
                ))
                .await
                .map_err(|e| StorageError::internal_with_context(e, "permit"))?;
            let task = AbortOnDropHandle::new(lore_base::lore_spawn!(load(leaf)));
            if fetch_queue_tx
                .send(OrderedFetch { task, permit })
                .await
                .is_err()
            {
                break;
            }
        }
        Ok::<(), StorageError>(())
    }));

    let _held_slots = match sender.max_capacity() - 1 {
        0 => None,
        slots => Some(sender.reserve_many(slots).await.map_err(|_err| closed())?),
    };

    // The share of the buffer that waits in the channel for the consumer.
    let mut sent_permit: Option<OwnedSemaphorePermit> = None;
    let result = loop {
        // The free slot: the consumer has taken the buffer sent before.
        let Ok(slot) = sender.reserve().await else {
            break Err(closed());
        };
        drop(sent_permit.take());

        let next = tokio::select! {
            () = sender.closed() => break Err(closed()),
            next = fetch_queue_rx.recv() => next,
        };
        let Some(mut fetch) = next else {
            break Ok(());
        };
        let loaded = tokio::select! {
            () = sender.closed() => break Err(closed()),
            joined = &mut fetch.task => joined
                .map_err(|e| StorageError::internal_with_context(e, "load task join"))
                .and_then(|r| r),
        };
        match loaded {
            Ok(buffer) => {
                slot.send(buffer);
                sent_permit = Some(fetch.permit);
            }
            Err(e) => break Err(e),
        }
    };

    let result = match result {
        Ok(()) => {
            drop(fetch_queue_rx);
            launcher
                .await
                .map_err(|e| StorageError::internal_with_context(e, "stream queue join"))
                .and_then(|r| r)
        }
        Err(e) => {
            // Abort the launcher before the queued fetches return their shares,
            // so that it does not start another fetch with them.
            drop(launcher);
            drop(fetch_queue_rx);
            Err(e)
        }
    };

    // The last buffer keeps its share until the consumer takes it, or drops
    // the receiver.
    if sent_permit.is_some() {
        let _ = sender.reserve().await;
    }
    result
}

/// Write sink for file/mmap targets.
async fn write_to_sink(
    sink: DefragmentSink,
    data_rx: Receiver<SinkWrite>,
) -> Result<(), StorageError> {
    match sink {
        DefragmentSink::Mmap { mapping } => write_to_sink_mmap(mapping, data_rx).await,
        DefragmentSink::File { file } => write_to_sink_file(file, data_rx).await,
        DefragmentSink::Stream { .. } => {
            debug_assert!(false, "write_to_sink called with Stream sink");
            Ok(())
        }
    }
}

/// Copy size above which the mmap `memcpy` is offloaded to a blocking thread.
/// A file-backed mmap faults each touched page in synchronously, so a large
/// copy can stall for milliseconds; below this size the `spawn_blocking` round
/// trip costs more than copying inline.
const MMAP_COPY_OFFLOAD_THRESHOLD: usize = 4 * 1024;

/// Drains [`SinkWrite`] messages from the fetch pool and copies each payload
/// to the corresponding mmap region. A message's budget share is returned
/// when its copy has finished.
///
/// The copy into a file-backed mmap is effectively an `fwrite`: each touched
/// page faults in synchronously, so on a cold mapping the `memcpy` can stall
/// for milliseconds. The drain loop and bounds check stay on the async worker
/// (cheap), but copies at or above [`MMAP_COPY_OFFLOAD_THRESHOLD`] are spawned
/// onto blocking threads via a `JoinSet`, so page-fault stalls never block a
/// runtime worker and independent copies overlap. Smaller copies run inline as
/// the `spawn_blocking` round trip would cost more than the copy. Completed
/// copies are reaped each iteration; the rest are joined after the channel
/// closes. A copy-task or bounds error breaks the drain loop and still joins
/// the spawned tasks before returning.
///
/// # Invariants relied on
///
/// - **Non-overlapping writes.** Messages are assumed to target disjoint
///   byte ranges. The fragment-list walker's strict-increasing offset check
///   plus the leaf contiguity check (actual leaf `size_content` equals the
///   offset delta) guarantee this for any well-formed fragment tree. This is
///   now load-bearing for *memory safety*: offloaded copies run concurrently,
///   so two copies into overlapping regions would be a data race. A future
///   producer that forwards into this channel without that validation must
///   re-establish disjointness.
/// - **Bounded offset.** The bounds check below is the last line of defence
///   against a compromised offset; do not remove it even if upstream
///   appears to already cap offsets.
/// - **Owned mapping.** Each offloaded copy holds its own `Arc` of the mapping.
///   A copy that has started on a blocking thread runs to its end even when
///   this task is aborted or its read is dropped, and the mapping must outlive
///   it.
async fn write_to_sink_mmap(
    mapping: Arc<WritableMapping>,
    mut data_rx: Receiver<SinkWrite>,
) -> Result<(), StorageError> {
    let mut tasks: JoinSet<()> = JoinSet::new();
    let mut result = Ok(());

    while let Some(SinkWrite {
        offset,
        payload,
        permit,
    }) = data_rx.recv().await
    {
        let len = payload.len();
        // Runtime bounds check: a compromised fragment list can feed an
        // out-of-range `offset` here. An OOB write would be memory-unsafe.
        let Some(end) = offset.checked_add(len) else {
            result = Err(StorageError::internal(
                "mmap write offset + data length overflows usize",
            ));
            break;
        };
        if end > mapping.len {
            result = Err(StorageError::internal(format!(
                "mmap write out of bounds: offset {offset} + {len} > {}",
                mapping.len
            )));
            break;
        }

        if len < MMAP_COPY_OFFLOAD_THRESHOLD {
            // SAFETY: `offset + len <= mapping.len` was just verified, and the
            // non-overlapping invariant above guarantees that the region does not
            // alias any concurrent copy's destination.
            unsafe { mapping.copy_to(offset, &payload) };
            drop(payload);
            drop(permit);
        } else {
            let mapping = mapping.clone();
            lore_base::lore_spawn_blocking!(tasks, move || {
                // SAFETY: as for the inline copy; the closure owns `mapping` until the
                // copy returns.
                unsafe { mapping.copy_to(offset, &payload) };
                drop(payload);
                drop(permit);
            });
        }

        // Reap copies that have already finished without blocking.
        while let Some(join_result) = tasks.try_join_next() {
            result = result.and(
                join_result.map_err(|e| StorageError::internal_with_context(e, "mmap copy task")),
            );
        }
        if result.is_err() {
            break;
        }
    }

    // Join any copies still in flight (also drains them after an early break).
    while let Some(join_result) = tasks.join_next().await {
        result = result
            .and(join_result.map_err(|e| StorageError::internal_with_context(e, "mmap copy task")));
    }

    result
}

/// Writes each [`SinkWrite`] at its offset with seek + write, and returns the
/// message's budget share when the write has finished. `tokio::fs::File`
/// copies the payload into its own buffer and writes it on a blocking thread
/// after `write_all` returns; `flush` waits for that write (and returns its
/// error), so the share is not returned while the bytes still wait in memory.
async fn write_to_sink_file(
    file: Arc<Mutex<File>>,
    mut data_rx: Receiver<SinkWrite>,
) -> Result<(), StorageError> {
    let mut retry = crate::retry(10, 10_000, 10);
    while let Some(SinkWrite {
        offset,
        payload,
        permit,
    }) = data_rx.recv().await
    {
        loop {
            let mut locked_file = file.lock().await;
            if let Err(err) = locked_file
                .seek(tokio::io::SeekFrom::Start(offset as u64))
                .await
            {
                if !retry.wait().await {
                    return Err(StorageError::internal_with_context(err, "write to file"));
                }
                continue;
            }
            if let Err(err) = locked_file.write_all(payload.as_ref()).await {
                if !retry.wait().await {
                    return Err(StorageError::internal_with_context(err, "write to file"));
                }
                continue;
            }
            if let Err(err) = locked_file.flush().await {
                if !retry.wait().await {
                    return Err(StorageError::internal_with_context(err, "write to file"));
                }
                continue;
            }
            break;
        }
        drop(payload);
        drop(permit);
    }
    Ok(())
}

/// Unified streaming defragmentation pipeline.
///
/// The walker and, for file and mmap sinks, the fetch pool and the writer are
/// aborted when the returned future is dropped, so a cancelled read stops
/// loading and returns the budget shares of the payloads it has not written.
/// A copy into the mapping that already runs on a blocking thread cannot be
/// aborted and finishes on its own.
#[allow(clippy::too_many_arguments)]
pub async fn defragment_pipeline(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    address: Address,
    fragment: Fragment,
    source_buffer: Bytes,
    sink: DefragmentSink,
    options: ReadOptions,
    remote_session: Option<Arc<StorageSession>>,
) -> Result<(), StorageError> {
    let (leaf_tx, leaf_rx) = channel::<LeafReference>(PIPELINE_LEAF_CHANNEL_SIZE);

    // Stage 1: Tree walker
    let store_walker = store.clone();
    let session_walker = remote_session.clone();
    let walker = AbortOnDropHandle::new(lore_base::lore_spawn!(walk_fragment_tree(
        store_walker,
        partition,
        address,
        fragment,
        source_buffer,
        leaf_tx,
        options,
        session_walker,
    )));

    if let DefragmentSink::Stream { sender } = sink {
        // Ordered fetch -> stream directly to caller's channel
        let store_fetch = store.clone();
        let session_fetch = remote_session.clone();
        let fetcher = lore_base::lore_spawn!(fetch_ordered_and_stream(
            store_fetch,
            partition,
            leaf_rx,
            sender,
            options,
            session_fetch,
        ));

        let (walk_result, fetch_result) = tokio::join!(walker, fetcher);
        walk_result
            .map_err(|e| StorageError::internal_with_context(e, "task failure"))
            .and_then(|r| r)
            .and(
                fetch_result
                    .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                    .and_then(|r| r),
            )
    } else {
        // Unordered fetch -> data channel -> write sink
        let (data_tx, data_rx) = channel::<SinkWrite>(PIPELINE_DATA_CHANNEL_SIZE);

        let store_fetch = store.clone();
        let session_fetch = remote_session.clone();
        let fetcher = AbortOnDropHandle::new(lore_base::lore_spawn!(fetch_unordered(
            store_fetch,
            partition,
            leaf_rx,
            data_tx,
            options,
            session_fetch,
        )));

        let writer = AbortOnDropHandle::new(lore_base::lore_spawn!(write_to_sink(sink, data_rx)));

        let (walk_result, fetch_result, write_result) = tokio::join!(walker, fetcher, writer);
        walk_result
            .map_err(|e| StorageError::internal_with_context(e, "task failure"))
            .and_then(|r| r)
            .and(
                fetch_result
                    .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                    .and_then(|r| r),
            )
            .and(
                write_result
                    .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                    .and_then(|r| r),
            )
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn read_defragment(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    address: Address,
    range: Range<usize>,
    fragment: Fragment,
    source_buffer: Bytes,
    mut target: BytesMut,
    options: ReadOptions,
    depth: usize,
    remote_session: Option<Arc<StorageSession>>,
) -> Result<(), StorageError> {
    debug_assert!(
        (fragment.flags & FragmentFlags::PayloadFragmented) == FragmentFlags::PayloadFragmented
    );

    if depth > 16 {
        return Err(StorageError::internal(
            "defragment recursion depth exceeded",
        ));
    }

    let payload_size = fragment.size_payload as usize;
    if source_buffer.len() < payload_size {
        return Err(StorageError::internal("insufficient buffer"));
    }

    let source_buffer = source_buffer.to_aligned::<FragmentReference>();
    let fragment_list = source_buffer.as_type_slice::<FragmentReference>();
    if fragment_list.is_empty() {
        return Err(StorageError::internal(format!(
            "Defragmenting malformed fragment list, size {} is too small",
            source_buffer.len()
        )));
    }

    // Make offset global and cap size
    let mut range = range;
    let offset = range
        .start
        .checked_add(fragment_list[0].offset_content as usize)
        .ok_or_else(|| StorageError::internal("fragment offset overflow"))?;
    if range.len() > target.len() {
        range.end = range.start + target.len();
    }

    // Find the first and last fragment that overlaps the requested range
    let mut fragment_begin = 0;
    let mut fragment_end = fragment_list.len();
    while (fragment_begin < (fragment_list.len() - 1))
        && (offset > fragment_list[fragment_begin + 1].offset_content as usize)
    {
        fragment_begin += 1;
    }
    while ((fragment_end - 1) > fragment_begin)
        && (fragment_list[fragment_end - 1].offset_content as usize > (offset + range.len()))
    {
        fragment_end -= 1;
    }

    let mut subreads = JoinSet::new();

    // Read the content for the range back to front
    let mut fragment_index = fragment_end;
    let mut target_end = range.len();
    let mut result = Ok(());
    while (target_end != 0) && (fragment_index > fragment_begin) {
        fragment_index -= 1;

        let fragment_offset = fragment_list[fragment_index].offset_content as usize;
        let end_offset = offset + target_end;
        if fragment_offset > end_offset {
            break;
        }
        let mut to_read = end_offset - fragment_offset;
        let local_offset = if to_read > target_end {
            to_read = target_end;
            offset.saturating_sub(fragment_offset)
        } else {
            0
        };
        target_end -= to_read;

        let subaddress = Address {
            context: address.context,
            hash: fragment_list[fragment_index].hash,
        };
        let split_point = target.len() - to_read;
        let subtarget = target.split_off(split_point);
        let subrange = local_offset..(local_offset + to_read);
        let store = store.clone();
        let remote_session = remote_session.clone();
        lore_base::lore_spawn!(
            subreads,
            read_defragment_subread(
                store,
                partition,
                subaddress,
                subrange,
                subtarget,
                options,
                depth + 1,
                remote_session,
            )
        );

        while let Some(subresult) = subreads.try_join_next() {
            result = result.and(
                subresult
                    .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                    .and_then(|r| r),
            );
        }
        if result.is_err() {
            break;
        }
    }

    drop(source_buffer);

    while let Some(subresult) = subreads.join_next().await {
        result = result.and(
            subresult
                .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                .and_then(|r| r),
        );
    }

    result
}

#[allow(clippy::too_many_arguments)]
fn read_defragment_subread(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    address: Address,
    range: Range<usize>,
    mut target: BytesMut,
    options: ReadOptions,
    depth: usize,
    remote_session: Option<Arc<StorageSession>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), StorageError>> + Send>> {
    Box::pin(async move {
        let (fragment, buffer) = load_fragment(
            store.clone(),
            partition,
            address,
            options,
            remote_session.clone(),
        )
        .await?;

        if (fragment.flags & FragmentFlags::PayloadFragmented) == FragmentFlags::PayloadFragmented {
            read_defragment(
                store,
                partition,
                address,
                range,
                fragment,
                buffer,
                target,
                options,
                depth,
                remote_session,
            )
            .await
        } else if buffer.len() < range.end {
            Err(StorageError::internal(format!(
                "unexpected size: buffer {} vs range end {}",
                buffer.len(),
                range.end
            )))
        } else {
            if target.len() < range.len() {
                return Err(StorageError::internal(format!(
                    "unexpected size: target {} vs range {}",
                    target.len(),
                    range.len()
                )));
            }
            target[..range.len()].copy_from_slice(&buffer.as_ref()[range]);
            Ok(())
        }
    })
}

pub async fn open_file_write(
    path: impl AsRef<Path>,
    size: usize,
) -> Result<tokio::fs::File, std::io::Error> {
    let file = tokio::fs::File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .await?;

    file.set_len(size as u64).await?;

    Ok(file)
}

pub async fn open_mmap_write(
    path: impl AsRef<Path>,
    size: usize,
) -> Result<(tokio::fs::File, MmapMut), std::io::Error> {
    let file = tokio::fs::File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .await?;

    file.set_len(size as u64).await?;

    // The file is written through the map. A block the filesystem cannot allocate at that
    // point is a SIGBUS, which ends the process with a core dump and no message. Reserved
    // here, a full disk is an error like any other.
    reserve_blocks(&file, size)?;

    let mmap = unsafe { MmapMut::map_mut(&file)? };

    Ok((file, mmap))
}

/// Have the filesystem allocate the blocks of the first `size` bytes of `file` now.
///
/// Fails when it cannot (`ENOSPC`, a quota). A filesystem that has no such call is left as it
/// is: a write through a map of that file can still find it full.
#[cfg(target_os = "linux")]
fn reserve_blocks(file: &tokio::fs::File, size: usize) -> Result<(), std::io::Error> {
    use std::os::fd::AsRawFd;

    if size == 0 {
        return Ok(());
    }
    loop {
        // Not posix_fallocate: where the filesystem cannot reserve, glibc emulates it with a
        // write to every block of the file
        let result = unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, size as libc::off_t) };
        if result == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::EINTR) => {}
            Some(libc::EOPNOTSUPP | libc::ENOSYS | libc::EINVAL) => return Ok(()),
            _ => return Err(error),
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn reserve_blocks(_file: &tokio::fs::File, _size: usize) -> Result<(), std::io::Error> {
    Ok(())
}

/// Whether a working-tree file is read only while no process holds it open for writing.
static EXCLUDE_WRITERS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// From here on, read a working-tree file only while no process holds it open for writing,
/// and keep it from being opened for writing until it is read. A process that serves a
/// workspace to other programs asks for this: what it hashes or stores of a file is then
/// what the file held at one moment, never part of a write. A file that is open for writing
/// fails to open, as it does for any reader that does not share it with writers.
///
/// Windows only: there the sharing mode of an open is enforced by the system.
pub fn exclude_writers() {
    EXCLUDE_WRITERS.store(true, std::sync::atomic::Ordering::Relaxed);
}

fn open_for_read(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::File::options();
    options
        .create(false)
        .truncate(false)
        .read(true)
        .write(false);
    #[cfg(target_family = "windows")]
    if EXCLUDE_WRITERS.load(std::sync::atomic::Ordering::Relaxed) {
        use std::os::windows::fs::OpenOptionsExt;

        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_DELETE;
        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
        options.share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE);
    }
    options.open(path)
}

/// Read a whole working-tree file into memory.
pub(crate) async fn read_file(path: &Path) -> std::io::Result<Vec<u8>> {
    if !EXCLUDE_WRITERS.load(std::sync::atomic::Ordering::Relaxed) {
        return tokio::fs::read(path).await;
    }
    let path = path.to_path_buf();
    lore_base::lore_spawn_blocking!(move || -> std::io::Result<Vec<u8>> {
        use std::io::Read;

        let mut data = Vec::new();
        open_for_read(&path)?.read_to_end(&mut data)?;
        Ok(data)
    })
    .await
    .map_err(std::io::Error::other)?
}

/// A working-tree file opened for reading: its content, read whole into a heap
/// buffer (a snapshot) if it is at most [`READ_WHOLE_THRESHOLD`] bytes, else the
/// open file and its size.
pub(crate) enum OpenedFile {
    Content(Bytes),
    Large { file: std::fs::File, size: usize },
}

/// Open `path` for reading on a blocking thread, and read it whole if it is at
/// most [`READ_WHOLE_THRESHOLD`] bytes. The size is queried from the open handle
/// to avoid a separate metadata syscall on the path.
pub(crate) async fn open_read(path: &Path) -> std::io::Result<OpenedFile> {
    let path = path.to_path_buf();
    lore_base::lore_spawn_blocking!(move || -> std::io::Result<OpenedFile> {
        use std::io::Read;

        let mut file = open_for_read(&path)?;

        let size = file.metadata()?.len();

        if size <= READ_WHOLE_THRESHOLD {
            let size = size as usize;
            let mut buf = BytesMut::with_capacity(size);
            // Safety: `with_capacity(size)` guarantees that the allocation holds
            // at least `size` bytes. The following `read_exact` initialises every
            // byte up to `size`, so no uninitialised memory is ever observed.
            unsafe { buf.set_len(size) };
            file.read_exact(&mut buf)?;
            Ok(OpenedFile::Content(buf.freeze()))
        } else {
            let size = usize::try_from(size).map_err(std::io::Error::other)?;
            Ok(OpenedFile::Large { file, size })
        }
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Files at or below this size are read whole into a heap buffer; larger ones
/// are read this many bytes at a time.
pub const READ_WHOLE_THRESHOLD: u64 = 4 * 1024 * 1024;

#[cfg(test)]
mod tests {
    use super::*;

    mod walk_leaf_level {
        use super::*;

        fn refs(offsets: &[u64]) -> Vec<FragmentReference> {
            offsets
                .iter()
                .map(|&o| FragmentReference {
                    hash: Hash::default(),
                    offset_content: o,
                })
                .collect()
        }

        /// Drive `walk_leaf_level` to completion and collect emitted leaves.
        async fn run(
            fragment_list: &[FragmentReference],
            total_content_size: usize,
            base_offset: u64,
        ) -> Result<Vec<LeafReference>, StorageError> {
            let (tx, mut rx) = channel::<LeafReference>(32);
            let context = Context::default();
            let walk_result =
                walk_leaf_level(fragment_list, total_content_size, base_offset, context, &tx).await;
            drop(tx);
            let mut leaves = Vec::new();
            while let Some(leaf) = rx.recv().await {
                leaves.push(leaf);
            }
            walk_result.map(|()| leaves)
        }

        #[tokio::test]
        async fn accepts_well_formed_list() {
            // Base 0, content 2000, refs at 0 / 500 / 1500.
            // Chunks: 500, 1000, 500 (final = 2000 - 1500).
            let list = refs(&[0, 500, 1500]);
            let leaves = run(&list, 2000, 0).await.expect("well-formed");
            assert_eq!(leaves.len(), 3);
            assert_eq!(leaves[0].expected_size, 500);
            assert_eq!(leaves[1].expected_size, 1000);
            assert_eq!(leaves[2].expected_size, 500);
        }

        #[tokio::test]
        async fn accepts_interior_list_with_nonzero_base_offset() {
            // Child list for a sublist that lives between absolute offsets
            // 10_000 and 12_000. Refs are in the absolute coordinate system.
            let list = refs(&[10_000, 10_500, 11_000]);
            let leaves = run(&list, 2000, 10_000).await.expect("interior ok");
            assert_eq!(leaves.len(), 3);
            assert_eq!(leaves[0].expected_size, 500);
            assert_eq!(leaves[1].expected_size, 500);
            assert_eq!(leaves[2].expected_size, 1000); // 10_000 + 2000 - 11_000
        }

        #[tokio::test]
        async fn rejects_non_increasing_offsets() {
            // Second offset equal to first — checked_sub gives zero after the
            // strict-increasing invariant would normally have rejected it;
            // here the zero-size branch catches it instead. Either way:
            // rejected.
            let list = refs(&[100, 100, 500]);
            run(&list, 1000, 0).await.expect_err("non-increasing");
        }

        #[tokio::test]
        async fn rejects_decreasing_offsets() {
            let list = refs(&[500, 100]);
            run(&list, 1000, 0).await.expect_err("decreasing");
        }

        #[tokio::test]
        async fn rejects_base_plus_content_overflow() {
            // base_offset near u64::MAX + a non-trivial content size wraps.
            let list = refs(&[u64::MAX - 10]);
            run(&list, 100, u64::MAX - 10)
                .await
                .expect_err("overflow on base+content");
        }

        #[tokio::test]
        async fn rejects_last_offset_at_or_past_content_end() {
            // base=0, content=1000, ref at 1000 → final chunk would be 0 bytes.
            let list = refs(&[0, 1000]);
            run(&list, 1000, 0).await.expect_err("last at end");
        }

        #[tokio::test]
        async fn rejects_chunk_exceeding_threshold() {
            // Two refs spanning 1 MiB of content inside a 2 MiB window — the
            // first chunk is 1 MiB, exceeding FRAGMENT_SIZE_THRESHOLD (256 KiB).
            // A hostile peer's intermediate list that somehow looks like a leaf
            // list with oversized chunks is rejected here.
            let span = crate::FRAGMENT_SIZE_THRESHOLD + 1;
            let list = refs(&[0, span as u64]);
            run(&list, span * 2, 0).await.expect_err("oversized chunk");
        }

        #[tokio::test]
        async fn accepts_single_ref_list() {
            // Single leaf with the whole content window. Not produced by the
            // engine (lists have ≥ 2 refs by construction), but walk_leaf_level
            // itself doesn't enforce that — the ≥ 2 check lives in
            // validate_fragment_list on the Put side.
            let list = refs(&[0]);
            let leaves = run(&list, 500, 0).await.expect("single ref ok");
            assert_eq!(leaves.len(), 1);
            assert_eq!(leaves[0].expected_size, 500);
        }
    }

    mod write_to_sink_mmap {
        //! Direct unit tests for the mmap write sink: its runtime bounds check, and how long
        //! its copies keep the mapping.
        //!
        //! In the full pipeline the leaf contiguity check in `fetch_unordered`
        //! filters out the inputs that would make this bound fire, so these
        //! tests exercise the sink in isolation — the bound is defense-in-depth
        //! against any future producer that bypasses earlier validation.
        use tokio::sync::Semaphore;
        use tokio::sync::oneshot;

        use super::*;

        /// A write whose budget share comes from a semaphore of its own.
        fn write(offset: usize, payload: Bytes) -> SinkWrite {
            SinkWrite {
                offset,
                payload,
                permit: Arc::new(Semaphore::new(1))
                    .try_acquire_owned()
                    .expect("permit"),
            }
        }

        /// Stands in for a file's map: owns the mapped memory and frees it when the last
        /// holder of the mapping drops it. It can report what the memory held at that moment.
        struct Backing {
            ptr: *mut u8,
            len: usize,
            report: Option<oneshot::Sender<Vec<u8>>>,
        }

        // SAFETY: `Backing` owns the memory at `ptr` and reads it only in `drop`.
        unsafe impl Send for Backing {}
        unsafe impl Sync for Backing {}

        impl Drop for Backing {
            fn drop(&mut self) {
                let memory = std::ptr::slice_from_raw_parts_mut(self.ptr, self.len);
                if let Some(report) = self.report.take() {
                    // SAFETY: the memory is still allocated, and no copy writes it: a copy
                    // holds the mapping, and this runs when its last holder drops it.
                    let _ = report.send(unsafe { &*memory }.to_vec());
                }
                // SAFETY: allocated by `mapping` with `Box::into_raw`, and freed only here.
                drop(unsafe { Box::from_raw(memory) });
            }
        }

        /// A mapping over `len` zeroed bytes of memory that it owns.
        fn mapping(
            len: usize,
            report: Option<oneshot::Sender<Vec<u8>>>,
            before_copy: Option<Box<dyn Fn() + Send + Sync>>,
        ) -> Arc<WritableMapping> {
            let ptr = Box::into_raw(vec![0u8; len].into_boxed_slice()).cast::<u8>();
            Arc::new(WritableMapping {
                ptr,
                len,
                _owner: Box::new(Backing { ptr, len, report }),
                before_copy,
            })
        }

        /// Each write's budget share returns only when its bytes are in the
        /// mapping, for a copy made inline and for one made on a blocking
        /// thread. The writer is still running when the share is checked.
        #[tokio::test(flavor = "multi_thread")]
        async fn returns_each_share_after_its_copy() {
            for len in [MMAP_COPY_OFFLOAD_THRESHOLD - 1, 64 * 1024] {
                let mapping = mapping(len * 2, None, None);
                let ptr = mapping.ptr;
                let semaphore = Arc::new(Semaphore::new(1));
                let (tx, rx) = channel::<SinkWrite>(4);
                tx.send(SinkWrite {
                    offset: len,
                    payload: Bytes::from(vec![0xCD; len]),
                    permit: semaphore.clone().try_acquire_owned().expect("permit"),
                })
                .await
                .expect("send");
                let writer =
                    lore_base::lore_spawn!(super::super::write_to_sink_mmap(mapping.clone(), rx));

                let returned = semaphore.acquire().await.expect("share returned");
                // SAFETY: `mapping` keeps the memory; the copy into `len..2 * len` is
                // the only write, and the writer waits for the next message.
                let written = unsafe { std::slice::from_raw_parts(ptr.add(len), len) };
                assert!(
                    written.iter().all(|&b| b == 0xCD),
                    "the share of a {len}-byte write returned before its copy"
                );
                drop(returned);

                drop(tx);
                writer.await.expect("join").expect("write");
                // SAFETY: `mapping` keeps the memory, and the sink has joined its copies.
                let buf = unsafe { std::slice::from_raw_parts(ptr, mapping.len) };
                assert!(buf[..len].iter().all(|&b| b == 0));
                assert!(buf[len..].iter().all(|&b| b == 0xCD));
            }
        }

        #[tokio::test]
        async fn accepts_in_bounds_write() {
            let mapping = mapping(100, None, None);
            let (tx, rx) = channel::<SinkWrite>(4);
            tx.send(write(10, Bytes::from(vec![0xAB; 20])))
                .await
                .expect("send");
            drop(tx);
            super::super::write_to_sink_mmap(mapping.clone(), rx)
                .await
                .expect("in-bounds write");
            // SAFETY: `mapping` keeps the memory, and the sink has joined its copies.
            let buf = unsafe { std::slice::from_raw_parts(mapping.ptr, mapping.len) };
            assert_eq!(&buf[10..30], &[0xAB; 20]);
        }

        #[tokio::test]
        async fn rejects_offset_plus_length_past_end() {
            let mapping = mapping(100, None, None);
            let (tx, rx) = channel::<SinkWrite>(4);
            tx.send(write(95, Bytes::from(vec![0u8; 10])))
                .await
                .expect("send"); // 95 + 10 = 105 > 100
            drop(tx);
            let err = super::super::write_to_sink_mmap(mapping, rx)
                .await
                .expect_err("OOB should be rejected");
            assert!(
                err.to_string().contains("out of bounds"),
                "unexpected error: {err}"
            );
        }

        #[tokio::test]
        async fn rejects_offset_at_exact_end_with_nonzero_length() {
            let mapping = mapping(100, None, None);
            let (tx, rx) = channel::<SinkWrite>(4);
            tx.send(write(100, Bytes::from(vec![0u8; 1])))
                .await
                .expect("send");
            drop(tx);
            super::super::write_to_sink_mmap(mapping, rx)
                .await
                .expect_err("offset==len with data should be rejected");
        }

        #[tokio::test]
        async fn rejects_arithmetic_overflow() {
            let mapping = mapping(100, None, None);
            let (tx, rx) = channel::<SinkWrite>(4);
            tx.send(write(usize::MAX - 5, Bytes::from(vec![0u8; 10])))
                .await
                .expect("send");
            drop(tx);
            let err = super::super::write_to_sink_mmap(mapping, rx)
                .await
                .expect_err("offset + len overflow rejected");
            assert!(
                err.to_string().contains("overflow"),
                "unexpected error: {err}"
            );
        }

        /// A copy that runs on a blocking thread when its read is dropped, and its writer
        /// aborted with it (as a dropped pipeline or a runtime shutting down does), keeps the
        /// mapping until the copy ends.
        #[tokio::test]
        async fn a_running_copy_keeps_the_mapping_until_it_ends() {
            const LEN: usize = 64 * 1024;
            const _: () = assert!(LEN >= MMAP_COPY_OFFLOAD_THRESHOLD);

            // The copy says that it runs, then waits for the test.
            let (entered_tx, entered_rx) = oneshot::channel::<()>();
            let entered_tx = std::sync::Mutex::new(Some(entered_tx));
            let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
            let resume_rx = std::sync::Mutex::new(resume_rx);
            let before_copy = move || {
                if let Some(entered) = entered_tx.lock().expect("lock").take() {
                    let _ = entered.send(());
                }
                // A test that fails drops `resume_tx`, and the copy then never runs.
                resume_rx
                    .lock()
                    .expect("lock")
                    .recv()
                    .expect("the test ended before the copy");
            };

            let (report_tx, mut report_rx) = oneshot::channel();
            let read = mapping(LEN, Some(report_tx), Some(Box::new(before_copy)));

            let (tx, rx) = channel::<SinkWrite>(1);
            let writer = lore_base::lore_spawn!(super::super::write_to_sink(
                DefragmentSink::Mmap {
                    mapping: read.clone()
                },
                rx
            ));
            tx.send(write(0, Bytes::from(vec![0xCD; LEN])))
                .await
                .expect("send");
            entered_rx.await.expect("the copy runs");

            // The read is dropped: its own reference goes, and its writer is aborted.
            drop(read);
            drop(tx);
            writer.abort();
            assert!(writer.await.expect_err("aborted").is_cancelled());
            assert!(
                matches!(
                    report_rx.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ),
                "the mapping was released while a copy into it ran"
            );

            resume_tx.send(()).expect("the copy waits");
            let held = report_rx
                .await
                .expect("the mapping is released when the copy ends");
            assert!(
                held.iter().all(|&byte| byte == 0xCD),
                "the mapping was released before the copy ended"
            );
        }
    }

    mod write_to_sink_file {
        use tokio::sync::Semaphore;

        use super::*;
        use crate::test_util::TempDir;

        /// Each write's budget share returns only when its bytes are in the
        /// file. `tokio::fs::File::write_all` hands the last part of a write
        /// to a blocking thread and returns before that part is written, so
        /// the share must wait for the flush. The writes are larger than
        /// tokio's 2 MiB file buffer, and the check reads their last bytes
        /// first.
        #[tokio::test(flavor = "multi_thread")]
        async fn returns_each_share_after_its_write() {
            let dir = TempDir::new("lore-storage-sink-file-");
            let path = dir.join("out.bin");
            let len = 8 * 1024 * 1024;
            let tail = 4096;
            let file = open_file_write(&path, 2 * len).await.expect("open");
            let file = Arc::new(Mutex::new(file));
            let check = std::fs::File::open(&path).expect("open for check");
            let semaphore = Arc::new(Semaphore::new(1));
            let (tx, rx) = channel::<SinkWrite>(4);
            let writer = lore_base::lore_spawn!(super::super::write_to_sink_file(file.clone(), rx));

            for (index, offset) in [len, 0].into_iter().enumerate() {
                let byte = 0xA0 + index as u8;
                tx.send(SinkWrite {
                    offset,
                    payload: Bytes::from(vec![byte; len]),
                    permit: semaphore.clone().acquire_owned().await.expect("permit"),
                })
                .await
                .expect("send");

                let returned = semaphore.acquire().await.expect("share returned");
                let mut last = vec![0u8; tail];
                read_at(&check, &mut last, (offset + len - tail) as u64);
                assert!(
                    last.iter().all(|&b| b == byte),
                    "the share of write {index} returned before its last bytes were in the file"
                );
                drop(returned);
            }

            drop(tx);
            writer.await.expect("join").expect("write");
            let content = std::fs::read(&path).expect("read output");
            assert!(content[..len].iter().all(|&b| b == 0xA1));
            assert!(content[len..].iter().all(|&b| b == 0xA0));
        }

        fn read_at(file: &std::fs::File, buf: &mut [u8], offset: u64) {
            #[cfg(unix)]
            std::os::unix::fs::FileExt::read_exact_at(file, buf, offset).expect("read");
            #[cfg(windows)]
            {
                let mut done = 0;
                while done < buf.len() {
                    let read = std::os::windows::fs::FileExt::seek_read(
                        file,
                        &mut buf[done..],
                        offset + done as u64,
                    )
                    .expect("read");
                    assert!(read > 0, "unexpected end of file");
                    done += read;
                }
            }
        }
    }

    mod defragment_integration {
        //! End-to-end integration tests that wire a `LocalImmutableStore` with
        //! crafted fragment data and drive the read/defragment pipeline,
        //! covering checks that are only reachable through the full pipeline.
        use std::path::PathBuf;
        use std::sync::Arc;

        use zerocopy::IntoBytes;

        use super::*;
        use crate::hash;
        use crate::local::immutable_store::ImmutableStoreSettings;
        use crate::local::immutable_store::LocalImmutableStore;
        use crate::options::ReadOptions;
        use crate::test_util::TempDir;

        async fn make_store() -> (TempDir, Arc<dyn ImmutableStore>) {
            let dir = TempDir::new("lore-storage-defrag-test-");
            let store = LocalImmutableStore::new(
                Some(PathBuf::from(dir.as_ref())),
                ImmutableStoreSettings::default(),
            )
            .await
            .expect("create test store");
            (dir, store)
        }

        async fn put_leaf(
            store: &Arc<dyn ImmutableStore>,
            partition: Partition,
            context: Context,
            payload: Vec<u8>,
        ) -> (Address, Fragment) {
            let h = hash::hash_slice(&payload);
            let address = Address { hash: h, context };
            let fragment = Fragment {
                flags: 0,
                size_payload: payload.len() as u32,
                size_content: payload.len() as u64,
            };
            store
                .clone()
                .put(
                    partition,
                    address,
                    fragment,
                    Some(Bytes::from(payload)),
                    false,
                )
                .await
                .expect("put leaf");
            (address, fragment)
        }

        async fn put_root_list(
            store: &Arc<dyn ImmutableStore>,
            partition: Partition,
            context: Context,
            refs: &[FragmentReference],
            size_content: u64,
        ) -> Address {
            let refs_payload = Bytes::copy_from_slice(refs.as_bytes());
            let root_hash = hash::hash_slice(refs_payload.as_ref());
            let root_address = Address {
                hash: root_hash,
                context,
            };
            let root_fragment = Fragment {
                flags: FragmentFlags::PayloadFragmented.bits(),
                size_payload: refs_payload.len() as u32,
                size_content,
            };
            store
                .clone()
                .put(
                    partition,
                    root_address,
                    root_fragment,
                    Some(refs_payload),
                    false,
                )
                .await
                .expect("put root list");
            root_address
        }

        /// Leaf A's offset delta claims 200 bytes but its actual payload is
        /// 100. The contiguity check at the fetch pool must reject this.
        /// Exercises the streaming defragment pipeline via `read_into_file`.
        #[tokio::test(flavor = "multi_thread")]
        async fn rejects_leaf_with_content_size_below_offset_delta() {
            let (dir, store) = make_store().await;
            let partition = Partition::from([0x01; 16]);
            let context = Context::from([0x01; 16]);

            let (leaf_a_addr, _) = put_leaf(&store, partition, context, vec![0xAA; 100]).await;
            let (leaf_b_addr, _) = put_leaf(&store, partition, context, vec![0xBB; 100]).await;

            // Root list: ref A at offset 0, ref B at offset 200.
            // Implies: leaf A = 200 bytes (actual 100), leaf B = 100 bytes
            // (actual 100, correct). size_content = 300 so last chunk = 100.
            let refs = [
                FragmentReference {
                    hash: leaf_a_addr.hash,
                    offset_content: 0,
                },
                FragmentReference {
                    hash: leaf_b_addr.hash,
                    offset_content: 200,
                },
            ];
            let root_address = put_root_list(&store, partition, context, &refs, 300).await;

            let out_path = dir.join("contiguity-fail.bin");
            let err = crate::read::read_into_file(
                store.clone(),
                partition,
                root_address,
                &out_path,
                ".tmp",
                ReadOptions::default().no_verify(),
                None,
            )
            .await
            .expect_err("should fail due to contiguity mismatch");

            assert!(
                err.to_string().contains("does not match expected"),
                "unexpected error: {err}"
            );
        }

        /// Happy path control: matching leaf sizes assemble cleanly.
        #[tokio::test(flavor = "multi_thread")]
        async fn accepts_well_formed_fragment_list() {
            let (dir, store) = make_store().await;
            let partition = Partition::from([0x02; 16]);
            let context = Context::from([0x02; 16]);

            let (leaf_a_addr, _) = put_leaf(&store, partition, context, vec![0xAA; 100]).await;
            let (leaf_b_addr, _) = put_leaf(&store, partition, context, vec![0xBB; 150]).await;

            let refs = [
                FragmentReference {
                    hash: leaf_a_addr.hash,
                    offset_content: 0,
                },
                FragmentReference {
                    hash: leaf_b_addr.hash,
                    offset_content: 100,
                },
            ];
            let root_address = put_root_list(&store, partition, context, &refs, 250).await;

            let out_path = dir.join("well-formed.bin");
            crate::read::read_into_file(
                store.clone(),
                partition,
                root_address,
                &out_path,
                ".tmp",
                ReadOptions::default().no_verify(),
                None,
            )
            .await
            .expect("well-formed read succeeds");

            let content = std::fs::read(&out_path).expect("read output file");
            assert_eq!(content.len(), 250);
            assert!(content[0..100].iter().all(|&b| b == 0xAA));
            assert!(content[100..250].iter().all(|&b| b == 0xBB));
        }

        /// Mixed-tier attack: a root list claims children are leaves (first
        /// ref points to a real leaf) but a later ref points to an
        /// intermediate fragment list. Without the `PayloadFragmented` check
        /// at the leaf fetch, the intermediate list's reference bytes would
        /// be written at the content offset, silently corrupting output.
        #[tokio::test(flavor = "multi_thread")]
        async fn rejects_intermediate_fragment_at_leaf_tier() {
            let (dir, store) = make_store().await;
            let partition = Partition::from([0x03; 16]);
            let context = Context::from([0x03; 16]);

            // Real leaf at offset 0, 100 bytes
            let (leaf_a_addr, _) = put_leaf(&store, partition, context, vec![0xAA; 100]).await;

            // Build a sub-list that also looks like a 100-byte leaf by its
            // size_content (so the contiguity check would pass), but has
            // PayloadFragmented set. The tier check must reject it.
            let (leaf_inner_addr, _) = put_leaf(&store, partition, context, vec![0xBB; 100]).await;
            let sub_refs = [
                FragmentReference {
                    hash: leaf_inner_addr.hash,
                    offset_content: 100,
                },
                FragmentReference {
                    hash: leaf_inner_addr.hash,
                    offset_content: 150,
                },
            ];
            let sub_payload = Bytes::copy_from_slice(sub_refs.as_bytes());
            let sub_hash = hash::hash_slice(sub_payload.as_ref());
            let sub_address = Address {
                hash: sub_hash,
                context,
            };
            let sub_fragment = Fragment {
                flags: FragmentFlags::PayloadFragmented.bits(),
                size_payload: sub_payload.len() as u32,
                size_content: 100, // matches the offset delta in the root list below
            };
            store
                .clone()
                .put(
                    partition,
                    sub_address,
                    sub_fragment,
                    Some(sub_payload),
                    false,
                )
                .await
                .expect("put sub list");

            // Root list: ref A at offset 0 (leaf), ref SUB at offset 100
            // (intermediate). First child is a leaf so walk_fragment_level
            // treats this as a leaf level.
            let refs = [
                FragmentReference {
                    hash: leaf_a_addr.hash,
                    offset_content: 0,
                },
                FragmentReference {
                    hash: sub_hash,
                    offset_content: 100,
                },
            ];
            let root_address = put_root_list(&store, partition, context, &refs, 200).await;

            let out_path = dir.join("mixed-tier.bin");
            let err = crate::read::read_into_file(
                store.clone(),
                partition,
                root_address,
                &out_path,
                ".tmp",
                ReadOptions::default().no_verify(),
                None,
            )
            .await
            .expect_err("should reject mixed-tier list");

            assert!(
                err.to_string().contains("intermediate fragment list"),
                "unexpected error: {err}"
            );
        }

        /// Recursion depth limit: a fragment tree deeper than
        /// `MAX_FRAGMENT_TREE_DEPTH` levels must be rejected. Build a chain
        /// of single-reference intermediate lists; each level adds one to
        /// the depth counter.
        #[tokio::test(flavor = "multi_thread")]
        async fn rejects_tree_exceeding_recursion_depth() {
            let (dir, store) = make_store().await;
            let partition = Partition::from([0x04; 16]);
            let context = Context::from([0x04; 16]);

            // Bottom leaf (depth = 0 of the actual data)
            let (leaf_addr, _) = put_leaf(&store, partition, context, vec![0xCC; 64]).await;

            // Build a chain of intermediate lists wrapping the leaf.
            // Each intermediate holds two references to the same hash so
            // the walker sees a valid list structure at every level.
            //
            // walk_intermediate_level peeks two levels ahead to distinguish
            // leaf from intermediate children, so N wrapping levels reach
            // max walk_fragment_level depth N-2. We need depth > 8 to fire
            // MAX_FRAGMENT_TREE_DEPTH, so at least 11 wraps.
            let mut current_hash = leaf_addr.hash;
            for _ in 0..12 {
                let refs = [
                    FragmentReference {
                        hash: current_hash,
                        offset_content: 0,
                    },
                    FragmentReference {
                        hash: current_hash,
                        offset_content: 32,
                    },
                ];
                let payload = Bytes::copy_from_slice(refs.as_bytes());
                let h = hash::hash_slice(payload.as_ref());
                let addr = Address { hash: h, context };
                let frag = Fragment {
                    flags: FragmentFlags::PayloadFragmented.bits(),
                    size_payload: payload.len() as u32,
                    size_content: 64,
                };
                store
                    .clone()
                    .put(partition, addr, frag, Some(payload), false)
                    .await
                    .expect("put intermediate");
                current_hash = h;
            }
            let root_address = Address {
                hash: current_hash,
                context,
            };

            let out_path = dir.join("deep-tree.bin");
            let err = crate::read::read_into_file(
                store.clone(),
                partition,
                root_address,
                &out_path,
                ".tmp",
                ReadOptions::default().no_verify(),
                None,
            )
            .await
            .expect_err("should reject tree exceeding recursion depth");

            assert!(
                err.to_string().contains("recursion depth exceeded"),
                "unexpected error: {err}"
            );
        }
    }

    mod stream_in_order {
        //! The ordered stream's budget, order, cancellation and errors, with
        //! scripted fetches and a budget of the test's own.
        use std::collections::HashMap;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        use tokio::sync::watch;
        use tokio::time::timeout;

        use super::*;

        const KIB: usize = 1024;
        /// A working stream ends in milliseconds; a stalled one never does.
        const WITHIN: Duration = Duration::from_secs(30);

        /// What a scripted fetch does.
        #[derive(Clone, Copy)]
        enum Fetch {
            /// Returns its payload at once.
            Now,
            /// Returns its payload after this long.
            After(Duration),
            /// Returns its payload when the test opens the gate.
            Gated,
            /// Never returns.
            Never,
            /// Fails.
            Fail,
        }

        /// The payload that the consumer has not received, counted from the
        /// start of each fetch, and the fetches that run or were abandoned.
        #[derive(Default)]
        struct Ledger {
            unreceived: AtomicUsize,
            peak: AtomicUsize,
            started: AtomicUsize,
            returned: AtomicUsize,
            running: AtomicUsize,
            abandoned: AtomicUsize,
        }

        /// One running fetch; counts as abandoned if dropped before it returns.
        struct Running {
            ledger: Arc<Ledger>,
            returned: bool,
        }

        impl Running {
            fn start(ledger: &Arc<Ledger>, size: usize) -> Self {
                ledger.started.fetch_add(1, Ordering::SeqCst);
                ledger.running.fetch_add(1, Ordering::SeqCst);
                let unreceived = ledger.unreceived.fetch_add(size, Ordering::SeqCst) + size;
                ledger.peak.fetch_max(unreceived, Ordering::SeqCst);
                Self {
                    ledger: ledger.clone(),
                    returned: false,
                }
            }

            fn returned(mut self) {
                self.returned = true;
                self.ledger.returned.fetch_add(1, Ordering::SeqCst);
            }
        }

        impl Drop for Running {
            fn drop(&mut self) {
                self.ledger.running.fetch_sub(1, Ordering::SeqCst);
                if !self.returned {
                    self.ledger.abandoned.fetch_add(1, Ordering::SeqCst);
                }
            }
        }

        struct Stream {
            budget_kib: usize,
            semaphore: Arc<Semaphore>,
            ledger: Arc<Ledger>,
            gate: watch::Sender<bool>,
            receiver: Option<Receiver<Bytes>>,
            task: JoinHandle<Result<(), StorageError>>,
        }

        /// Streams leaves of `sizes` under a budget of `budget_kib` permits to
        /// a channel of `capacity` slots; leaf `i`'s fetch does `script(i)`,
        /// and its payload is `size` bytes of the value `i`.
        fn stream(
            budget_kib: usize,
            sizes: &[usize],
            capacity: usize,
            script: impl Fn(usize) -> Fetch + Send + Sync + 'static,
        ) -> Stream {
            let semaphore = Arc::new(Semaphore::new(budget_kib));
            let ledger = Arc::new(Ledger::default());
            let gate = watch::Sender::new(false);
            let mut offset = 0;
            let mut index_of = HashMap::new();
            let leaves: Vec<LeafReference> = sizes
                .iter()
                .enumerate()
                .map(|(index, &size)| {
                    index_of.insert(offset as u64, index);
                    let leaf = LeafReference {
                        hash: Hash::default(),
                        offset_content: offset as u64,
                        expected_size: size as u64,
                        context: Context::default(),
                    };
                    offset += size;
                    leaf
                })
                .collect();

            let (leaf_tx, leaf_rx) = channel::<LeafReference>(PIPELINE_LEAF_CHANNEL_SIZE);
            lore_base::lore_spawn!(async move {
                for leaf in leaves {
                    if leaf_tx.send(leaf).await.is_err() {
                        break;
                    }
                }
            });

            let load = {
                let ledger = ledger.clone();
                let gate = gate.subscribe();
                move |leaf: LeafReference| {
                    let index = index_of[&leaf.offset_content];
                    let size = leaf.expected_size as usize;
                    let fetch = script(index);
                    let ledger = ledger.clone();
                    let mut gate = gate.clone();
                    async move {
                        let running = Running::start(&ledger, size);
                        match fetch {
                            Fetch::Now => {}
                            Fetch::After(delay) => tokio::time::sleep(delay).await,
                            Fetch::Gated => {
                                let _ = gate.wait_for(|open| *open).await;
                            }
                            Fetch::Never => std::future::pending::<()>().await,
                            Fetch::Fail => {
                                ledger.unreceived.fetch_sub(size, Ordering::SeqCst);
                                running.returned();
                                return Err(StorageError::internal("scripted fetch failure"));
                            }
                        }
                        running.returned();
                        Ok(Bytes::from(vec![index as u8; size]))
                    }
                }
            };

            let (sender, receiver) = channel::<Bytes>(capacity);
            let task = lore_base::lore_spawn!(stream_in_order(
                semaphore.clone(),
                budget_kib,
                leaf_rx,
                sender,
                load
            ));
            Stream {
                budget_kib,
                semaphore,
                ledger,
                gate,
                receiver: Some(receiver),
                task,
            }
        }

        impl Stream {
            /// Receives the next buffer, which must be leaf `index` of `size`
            /// bytes. The consumer owns it from here on.
            async fn take(&mut self, index: usize, size: usize) {
                let receiver = self.receiver.as_mut().expect("receiver");
                let buffer = timeout(WITHIN, receiver.recv())
                    .await
                    .unwrap_or_else(|_| panic!("leaf {index} never arrived"))
                    .unwrap_or_else(|| panic!("the stream ended before leaf {index}"));
                assert_eq!(buffer.len(), size, "size of leaf {index}");
                assert!(
                    buffer.iter().all(|&byte| byte == index as u8),
                    "content of leaf {index}"
                );
                self.ledger.unreceived.fetch_sub(size, Ordering::SeqCst);
            }

            /// Expects the end of the stream, and returns the stream's result.
            async fn end(&mut self) -> Result<(), StorageError> {
                let receiver = self.receiver.as_mut().expect("receiver");
                let next = timeout(WITHIN, receiver.recv())
                    .await
                    .expect("the stream never ended");
                assert!(next.is_none(), "a buffer after the last leaf");
                timeout(WITHIN, &mut self.task)
                    .await
                    .expect("the stream task never ended")
                    .expect("stream task")
            }

            /// Waits until `done` holds for the ledger.
            async fn until(&self, what: &str, done: impl Fn(&Ledger) -> bool) {
                timeout(WITHIN, async {
                    while !done(&self.ledger) {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("never: {what}"));
            }

            /// Waits until every fetch has stopped and the whole budget is free.
            async fn settled(&self) {
                self.until("every fetch stopped and the budget returned", |ledger| {
                    ledger.running.load(Ordering::SeqCst) == 0
                        && self.semaphore.available_permits() == self.budget_kib
                })
                .await;
            }

            fn peak(&self) -> usize {
                self.ledger.peak.load(Ordering::SeqCst)
            }

            fn started(&self) -> usize {
                self.ledger.started.load(Ordering::SeqCst)
            }
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_slow_consumer_holds_the_stream_to_the_budget() {
            // Room for four leaves, and a channel that could hold sixteen.
            const LEAF: usize = 8 * KIB;
            let budget = 4 * LEAF;
            let sizes = vec![LEAF; 64];
            let mut stream = stream(budget / KIB, &sizes, 16, |_| Fetch::Now);
            for (index, &size) in sizes.iter().enumerate() {
                stream.take(index, size).await;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            stream.end().await.expect("stream");
            stream.settled().await;
            // The payload not yet received is within the budget; the one more
            // leaf is the buffer the consumer has just received and not yet
            // counted.
            assert!(
                stream.peak() <= budget + LEAF,
                "{} bytes not received, budget {budget}",
                stream.peak()
            );
            assert!(
                stream.peak() >= budget,
                "the stream fetched only {} bytes ahead, budget {budget}",
                stream.peak()
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn dropping_a_stalled_receiver_returns_the_budget_and_stops_the_fetches() {
            // Room for six leaves. Leaves 0 to 3 return, the later ones never.
            const LEAF: usize = 8 * KIB;
            let sizes = vec![LEAF; 64];
            let mut stream = stream(6 * LEAF / KIB, &sizes, 16, |index| {
                if index < 4 { Fetch::Now } else { Fetch::Never }
            });
            stream.take(0, LEAF).await;
            // Leaf 0's share went to leaf 6; leaves 1 to 6 now hold the budget.
            stream
                .until("leaves 1 to 6 started", |ledger| {
                    ledger.started.load(Ordering::SeqCst) == 7
                })
                .await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(stream.started(), 7, "a fetch started beyond the budget");
            assert_eq!(stream.semaphore.available_permits(), 0);

            drop(stream.receiver.take());
            let result = timeout(WITHIN, &mut stream.task)
                .await
                .expect("the stream did not end when its receiver was dropped")
                .expect("stream task");
            assert!(
                result.is_err(),
                "a dropped receiver ends the stream with an error"
            );
            stream.settled().await;
            assert_eq!(
                stream.ledger.abandoned.load(Ordering::SeqCst),
                3,
                "the fetches of leaves 4 to 6 are abandoned"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(
                stream.started(),
                7,
                "a fetch started after the stream ended"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_slow_first_fetch_finishes_while_later_ones_hold_the_budget() {
            // Room for four leaves; leaf 0 returns only when the gate opens.
            const LEAF: usize = 8 * KIB;
            let budget = 4 * LEAF;
            let sizes = vec![LEAF; 32];
            let mut stream = stream(budget / KIB, &sizes, 16, |index| {
                if index == 0 { Fetch::Gated } else { Fetch::Now }
            });
            stream
                .until("leaves 1 to 3 returned while leaf 0 waits", |ledger| {
                    ledger.returned.load(Ordering::SeqCst) == 3
                })
                .await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(stream.started(), 4, "a fetch started beyond the budget");
            assert_eq!(stream.semaphore.available_permits(), 0);

            stream.gate.send_replace(true);
            for (index, &size) in sizes.iter().enumerate() {
                stream.take(index, size).await;
            }
            stream.end().await.expect("stream");
            stream.settled().await;
            assert!(stream.peak() <= budget + LEAF);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn fetches_that_finish_out_of_order_are_sent_in_order() {
            // Every leaf fits; leaf i returns after (24 - i) ms, the last first.
            let sizes: Vec<usize> = (0..24).map(|index| KIB + 37 * index).collect();
            let mut stream = stream(1024, &sizes, 4, |index| {
                Fetch::After(Duration::from_millis(24 - index as u64))
            });
            for (index, &size) in sizes.iter().enumerate() {
                stream.take(index, size).await;
            }
            stream.end().await.expect("stream");
            stream.settled().await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_budget_below_one_leaf_streams_one_leaf_at_a_time() {
            // A budget of 1 KiB and leaves of the largest fragment size: each
            // leaf's request is capped at the whole budget.
            const LEAF: usize = crate::FRAGMENT_SIZE_THRESHOLD;
            let sizes = vec![LEAF; 8];
            let mut stream = stream(1, &sizes, 1, |_| Fetch::Now);
            for (index, &size) in sizes.iter().enumerate() {
                stream.take(index, size).await;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            stream.end().await.expect("stream");
            stream.settled().await;
            // One leaf not received, and the one the consumer has just received.
            assert!(stream.peak() <= 2 * LEAF, "{} bytes", stream.peak());
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_failed_fetch_ends_the_stream_after_the_leaves_before_it() {
            // Leaf 3 fails; the leaves after 4 never return.
            const LEAF: usize = 8 * KIB;
            let sizes = vec![LEAF; 32];
            let mut stream = stream(8 * LEAF / KIB, &sizes, 16, |index| match index {
                3 => Fetch::Fail,
                0..=4 => Fetch::Now,
                _ => Fetch::Never,
            });
            for index in 0..3 {
                stream.take(index, LEAF).await;
            }
            let error = stream.end().await.expect_err("the failure is returned");
            assert!(
                error.to_string().contains("scripted fetch failure"),
                "unexpected error: {error}"
            );
            stream.settled().await;
            assert!(stream.ledger.abandoned.load(Ordering::SeqCst) > 0);
        }
    }
}
