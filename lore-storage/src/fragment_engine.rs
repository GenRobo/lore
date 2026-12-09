// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::cmp::min;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use bytes::BytesMut;
use lore_transport::StorageSession;
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinError;
use tokio::task::JoinSet;
use zerocopy::IntoBytes;

use crate::compress::FRAGMENT_SIZE_THRESHOLD;
use crate::concurrency::FRAGMENT_SIZE_EXPECTED;
use crate::concurrency::FRAGMENT_SIZE_MINIMUM;
use crate::concurrency::acquire_fragment_memory_permit;
use crate::error::StorageError;
use crate::fragment_flags::FragmentFlags;
use crate::hash;
use crate::immutable_store::ImmutableStore;
use crate::options::WriteOptions;
use crate::typed_bytes::TypedBytes;
use crate::types::Address;
use crate::types::Context;
use crate::types::Fragment;
use crate::types::FragmentReference;
use crate::types::Partition;
use crate::write::store_fragment;
use crate::write_tracker::WriteTracker;

/// The content-defined chunker of `source`, with the chunk sizes of every
/// content-defined cut.
fn content_defined_chunker(source: &[u8]) -> fastcdc::v2020::FastCDC<'_> {
    fastcdc::v2020::FastCDC::with_level(
        source,
        FRAGMENT_SIZE_MINIMUM as u32,
        FRAGMENT_SIZE_EXPECTED as u32,
        FRAGMENT_SIZE_THRESHOLD as u32,
        fastcdc::v2020::Normalization::Level1,
    )
}

/// Figure out where to cut `buffer` into chunks, all in one go.
async fn chunk_boundaries(
    buffer: Bytes,
    fixed_size_chunk: usize,
) -> Result<Vec<(usize, usize)>, StorageError> {
    let size = buffer.len();
    if fixed_size_chunk > 0 {
        let step = fixed_size_chunk;
        Ok((0..size)
            .step_by(step)
            .map(|offset| (offset, (offset + step).min(size)))
            .collect())
    } else {
        // SAFETY: The chunker borrows `buffer` via a forged `'static` slice (see
        // `extend_lifetime`). The compute-pool task is detached and is not
        // cancelled if this future is dropped at the `rx.await` below, so
        // we must keep the buffer allocation alive for the whole task.
        // `Bytes::clone` bumps the refcount with a stable data pointer,
        // guaranteeing the slice stays valid until the task finishes.
        let chunker = content_defined_chunker(unsafe { extend_lifetime(buffer.as_ref()) });
        let buffer_guard = buffer.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        lore_base::runtime::compute_pool().spawn(move || {
            let _ = tx.send(
                chunker
                    .map(|c| (c.offset, c.offset + c.length))
                    .collect::<Vec<_>>(),
            );
            drop(buffer_guard);
        });
        let boundaries = rx
            .await
            .map_err(|e| StorageError::internal_with_context(e, "chunker task failed"))?;
        Ok(boundaries)
    }
}

/// A file read one window at a time and cut into the chunks that
/// [`chunk_boundaries`] cuts from the whole file at once.
///
/// A cut depends only on the bytes from the chunk's start to the largest chunk
/// size past it, or to the end of the file if that is nearer. So a cut in the
/// window is the cut in the whole file when the window holds the largest chunk
/// past the chunk's start, or ends where the file ends. The bytes after the
/// last such cut stay in the window for the next read.
struct ChunkWindow<R> {
    file: R,
    buffer: Box<[u8]>,
    /// Start in `buffer` of the first byte not yet taken.
    start: usize,
    /// End in `buffer` of the bytes read.
    end: usize,
    /// Bytes of the file not yet read.
    unread: usize,
    fixed_size_chunk: usize,
}

impl<R: Read> ChunkWindow<R> {
    /// A window of `window_size` bytes, or of the largest chunk if that is
    /// larger, over the `size` bytes of `file`.
    fn new(file: R, size: usize, window_size: usize, fixed_size_chunk: usize) -> Self {
        let window_size = window_size
            .max(FRAGMENT_SIZE_THRESHOLD)
            .max(fixed_size_chunk)
            .min(size);
        Self {
            file,
            buffer: vec![0; window_size].into_boxed_slice(),
            start: 0,
            end: 0,
            unread: size,
            fixed_size_chunk,
        }
    }

    /// Fill the window from the file, and return the sizes of the chunks the
    /// window now holds whole, in file order. Take each with [`Self::take`].
    ///
    /// Fails if the file ends before its size.
    fn read_cuts(&mut self) -> std::io::Result<Vec<usize>> {
        self.buffer.copy_within(self.start..self.end, 0);
        self.end -= self.start;
        self.start = 0;
        while self.end < self.buffer.len() && self.unread > 0 {
            let read_size = (self.buffer.len() - self.end).min(self.unread);
            match self
                .file
                .read(&mut self.buffer[self.end..self.end + read_size])
            {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!("the file ended {} bytes before its size", self.unread),
                    ));
                }
                Ok(count) => {
                    self.end += count;
                    self.unread -= count;
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }

        let window = &self.buffer[..self.end];
        let at_end = self.unread == 0;
        let largest_chunk = if self.fixed_size_chunk > 0 {
            self.fixed_size_chunk
        } else {
            FRAGMENT_SIZE_THRESHOLD
        };
        let whole = |offset: usize| at_end || offset + largest_chunk <= window.len();
        Ok(if self.fixed_size_chunk > 0 {
            (0..window.len())
                .step_by(self.fixed_size_chunk)
                .take_while(|&offset| whole(offset))
                .map(|offset| self.fixed_size_chunk.min(window.len() - offset))
                .collect()
        } else {
            content_defined_chunker(window)
                .take_while(|chunk| whole(chunk.offset))
                .map(|chunk| chunk.length)
                .collect()
        })
    }

    /// Take the next `size` bytes of the window, a size [`Self::read_cuts`] returned.
    fn take(&mut self, size: usize) -> &[u8] {
        let chunk = &self.buffer[self.start..self.start + size];
        self.start += size;
        chunk
    }
}

/// Stores the chunks of one content as they are cut, each in a task of its own,
/// and writes the fragment list that names them.
struct ChunkWriter {
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    flags: WriteOptions,
    hash_only: bool,
    remote_session: Option<Arc<StorageSession>>,
    tracker: Option<Arc<WriteTracker>>,
    tasks: JoinSet<Result<(usize, usize, Address), StorageError>>,
    /// The fragment list, one reference for each chunk spawned.
    list: BytesMut,
    failure: Option<StorageError>,
}

impl ChunkWriter {
    #[allow(clippy::too_many_arguments)]
    fn new(
        store: Arc<dyn ImmutableStore>,
        partition: Partition,
        context: Context,
        flags: WriteOptions,
        hash_only: bool,
        remote_session: Option<Arc<StorageSession>>,
        tracker: Option<Arc<WriteTracker>>,
        chunk_count: usize,
    ) -> Self {
        Self {
            store,
            partition,
            context,
            flags,
            hash_only,
            remote_session,
            tracker,
            tasks: JoinSet::new(),
            list: BytesMut::with_capacity(chunk_count * size_of::<FragmentReference>()),
            failure: None,
        }
    }

    fn fragment(&self, chunk_size: usize) -> Fragment {
        Fragment {
            flags: self.flags.into(),
            size_payload: chunk_size as u32,
            size_content: chunk_size as u64,
        }
    }

    /// Store the content's only chunk as its single fragment, with no list.
    async fn write_single(
        self,
        chunk_buffer: Bytes,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Result<(Address, Fragment), StorageError> {
        let fragment = self.fragment(chunk_buffer.len());
        let chunk_buffer = if self.flags.clone_buffer {
            Bytes::copy_from_slice(chunk_buffer.as_ref())
        } else {
            chunk_buffer
        };
        let hash = hash::hash_slice(chunk_buffer.as_ref());
        let result = store_fragment(
            self.store,
            self.partition,
            Address {
                context: self.context,
                hash,
            },
            fragment,
            chunk_buffer,
            self.flags.local_cache_priority,
            self.remote_session,
            self.tracker,
            permit,
        )
        .await?;
        Ok((result.address, result.fragment))
    }

    /// Store the chunk at `chunk_offset` in a task that owns `permit`, its share
    /// of the memory budget.
    fn spawn(
        &mut self,
        chunk_offset: usize,
        chunk_buffer: Bytes,
        permit: Option<OwnedSemaphorePermit>,
    ) {
        let chunk_index = self.list.len() / size_of::<FragmentReference>();
        self.list
            .extend_from_slice(FragmentReference::default().as_bytes());
        let fragment = self.fragment(chunk_buffer.len());
        let store = self.store.clone();
        let partition = self.partition;
        let context = self.context;
        let flags = self.flags;
        let hash_only = self.hash_only;
        let session = self.remote_session.clone();
        let task_tracker = self.tracker.clone();
        let tasks = &mut self.tasks;
        lore_base::lore_spawn!(tasks, async move {
            let chunk_buffer = if flags.clone_buffer {
                Bytes::copy_from_slice(chunk_buffer.as_ref())
            } else {
                chunk_buffer
            };
            let hash = hash::hash_slice(chunk_buffer.as_ref());
            let chunk_address = if hash_only {
                drop(permit);
                Address { context, hash }
            } else {
                let result = store_fragment(
                    store,
                    partition,
                    Address { context, hash },
                    fragment,
                    chunk_buffer,
                    flags.local_cache_priority,
                    session,
                    task_tracker,
                    permit,
                )
                .await?;
                result.address
            };
            Ok((chunk_index, chunk_offset, chunk_address))
        });

        // Join the chunks that are done, so that a finished task does not keep
        // its memory until the whole content is written.
        while let Some(result) = self.tasks.try_join_next() {
            self.record(result);
        }
    }

    fn record(&mut self, result: Result<Result<(usize, usize, Address), StorageError>, JoinError>) {
        match result
            .map_err(|e| StorageError::internal_with_context(e, "task failure"))
            .and_then(|r| r)
        {
            Ok((chunk_index, chunk_content_offset, chunk_address)) => {
                let reference = FragmentReference {
                    hash: chunk_address.hash,
                    offset_content: chunk_content_offset as u64,
                };
                let start = chunk_index * size_of::<FragmentReference>();
                self.list[start..start + size_of::<FragmentReference>()]
                    .copy_from_slice(reference.as_bytes());
            }
            Err(err) => {
                self.failure.get_or_insert(err);
            }
        }
    }

    /// Wait for every chunk, then write the fragment list of the `size` bytes
    /// of content.
    async fn finish(mut self, size: usize) -> Result<(Address, Fragment), StorageError> {
        while let Some(result) = self.tasks.join_next().await {
            self.record(result);
        }

        if let Some(err) = self.failure {
            return Err(err);
        }

        // This never needs to be cloned, it's a unique immutable buffer
        let mut flags = self.flags;
        flags.clone_buffer = false;

        write_fragmentlist(
            self.store,
            self.partition,
            self.context,
            self.list.freeze(),
            size,
            flags,
            self.hash_only,
            self.remote_session,
            self.tracker,
        )
        .await
    }
}

/// Cuts `buffer` into chunks and stores each one via [`store_fragment`].
///
/// Uses `FastCDC` (content-defined chunking) when `flags.fixed_size_chunk` is 0,
/// or fixed-size chunking when it is >0. Each chunk is hashed, stored as a
/// content-addressed fragment in the immutable `store`, and assembled into a
/// fragment list (Merklized). Returns the root address and fragment.
///
/// When the entire buffer fits in a single chunk, the single-fragment fast path
/// is used and no fragment list is created. In `hash_only` mode, fragments are
/// not actually stored — only their hashes are computed.
#[allow(clippy::too_many_arguments)]
pub async fn write_fragmented(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    buffer: Bytes,
    flags: WriteOptions,
    hash_only: bool,
    remote_session: Option<Arc<StorageSession>>,
    tracker: Option<Arc<WriteTracker>>,
) -> Result<(Address, Fragment), StorageError> {
    let size = buffer.len();

    lore_base::lore_trace!(
        "Write and fragment buffer to immutable store: {size} bytes representing {size} bytes (flags {flags:?})",
    );

    let chunk_boundaries = chunk_boundaries(buffer.clone(), flags.fixed_size_chunk).await?;
    let mut writer = ChunkWriter::new(
        store,
        partition,
        context,
        flags,
        hash_only,
        remote_session,
        tracker,
        chunk_boundaries.len(),
    );
    for (chunk_offset, chunk_end) in chunk_boundaries {
        let chunk_size = chunk_end - chunk_offset;
        // Reserve the chunk's share of the memory budget before its task exists.
        // A chunk is then copied only once it is admitted, and this loop waits
        // while the budget is in use, so the budget bounds both the copies and
        // the number of live chunk tasks.
        let permit = acquire_fragment_memory_permit(chunk_size).await;
        let chunk_buffer = buffer.slice(chunk_offset..chunk_end);
        if chunk_size == size {
            // Everything was put in a single fragment.
            return writer.write_single(chunk_buffer, permit).await;
        }
        writer.spawn(chunk_offset, chunk_buffer, permit);
    }
    writer.finish(size).await
}

/// Reads the `size` bytes of `file` a window of `window_size` bytes at a time,
/// and stores them as [`write_fragmented`] stores the same bytes in one buffer:
/// the same chunks, fragments and root address. In `hash_only` mode the chunks
/// are only hashed, as in [`write_fragmented`].
///
/// Only the window and the chunks the memory budget admits are in memory at
/// once. Each chunk is copied out of the window into a buffer of its own once
/// its share of the budget is reserved, and the next window is read once every
/// chunk of this one is. Fails if the file cannot be read or ends before `size`
/// bytes; `path` names it in the error.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_fragmented_file<R: Read + Send + 'static>(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    file: R,
    path: &Path,
    size: usize,
    window_size: usize,
    flags: WriteOptions,
    hash_only: bool,
    remote_session: Option<Arc<StorageSession>>,
    tracker: Option<Arc<WriteTracker>>,
) -> Result<(Address, Fragment), StorageError> {
    lore_base::lore_trace!(
        "Write and fragment file to immutable store: {} {size} bytes in windows of {window_size} bytes (flags {flags:?})",
        path.display()
    );

    // Each chunk is a copy of its own already.
    let mut flags = flags;
    flags.clone_buffer = false;
    let mut writer = ChunkWriter::new(
        store,
        partition,
        context,
        flags,
        hash_only,
        remote_session,
        tracker,
        size.div_ceil(FRAGMENT_SIZE_EXPECTED),
    );
    let mut window = ChunkWindow::new(file, size, window_size, flags.fixed_size_chunk);
    let mut chunk_offset = 0;
    while chunk_offset < size {
        let (read_window, cuts) = lore_base::lore_spawn_blocking!(move || {
            let cuts = window.read_cuts();
            (window, cuts)
        })
        .await
        .map_err(|e| StorageError::internal_with_context(e, "file read task"))?;
        window = read_window;
        let cuts = cuts.map_err(|e| {
            StorageError::internal_with_context(e, &format!("read file: {}", path.display()))
        })?;
        for chunk_size in cuts {
            // Reserve the chunk's share of the memory budget before the copy,
            // as `write_fragmented` does.
            let permit = acquire_fragment_memory_permit(chunk_size).await;
            let chunk_buffer = Bytes::copy_from_slice(window.take(chunk_size));
            if chunk_size == size {
                return writer.write_single(chunk_buffer, permit).await;
            }
            writer.spawn(chunk_offset, chunk_buffer, permit);
            chunk_offset += chunk_size;
        }
    }
    writer.finish(size).await
}

/// Helper function to write a list of fragment references
#[allow(clippy::too_many_arguments)]
async fn write_fragmentlist_impl(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    buffer: Bytes,
    content_size: usize,
    flags: WriteOptions,
    hash_only: bool,
    remote_session: Option<Arc<StorageSession>>,
    tracker: Option<Arc<crate::write_tracker::WriteTracker>>,
) -> Result<(Address, Fragment), StorageError> {
    let size = buffer.len();

    if size <= FRAGMENT_SIZE_THRESHOLD {
        let hash = hash::hash_slice(buffer.as_ref());
        let fragment = Fragment {
            flags: flags.as_u32() | FragmentFlags::PayloadFragmented,
            size_payload: size as u32,
            size_content: content_size as u64,
        };
        if hash_only {
            Ok((Address { context, hash }, fragment))
        } else {
            let permit = crate::concurrency::acquire_fragment_memory_permit(buffer.len()).await;
            let result = store_fragment(
                store,
                partition,
                Address { context, hash },
                fragment,
                buffer,
                true, /* Fragment lists have local priority */
                remote_session,
                tracker,
                permit,
            )
            .await?;
            Ok((result.address, result.fragment))
        }
    } else {
        // Fixed size chunking for fragment list
        let mut tasks = JoinSet::<Result<(usize, usize, Address), StorageError>>::new();
        let mut chunk_index = 0usize;
        let mut chunk_offset = 0;
        let mut chunk_content_offset = 0;

        let max_fragment_ref_count =
            FRAGMENT_SIZE_THRESHOLD / std::mem::size_of::<FragmentReference>();
        let max_chunk_size = std::mem::size_of::<FragmentReference>() * max_fragment_ref_count;

        let buffer = buffer.to_aligned::<FragmentReference>();
        let fragment_references = buffer.as_type_slice::<FragmentReference>();

        while chunk_offset < size {
            let chunk_size = min(size - chunk_offset, max_chunk_size);
            let chunk_buffer = buffer.slice(chunk_offset..(chunk_offset + chunk_size));

            let chunk_fragment_ref_index = chunk_offset / std::mem::size_of::<FragmentReference>();
            let next_fragment_ref_index =
                chunk_fragment_ref_index + (chunk_size / std::mem::size_of::<FragmentReference>());

            let chunk_content_size = if chunk_offset + chunk_size < size {
                fragment_references[next_fragment_ref_index].offset_content as usize
            } else {
                content_size
            } - fragment_references[chunk_fragment_ref_index]
                .offset_content as usize;

            let fragment = Fragment {
                flags: flags.as_u32() | FragmentFlags::PayloadFragmented,
                size_payload: chunk_size as u32,
                size_content: chunk_content_size as u64,
            };

            let store = store.clone();
            let session = remote_session.clone();
            let task_tracker = tracker.clone();
            lore_base::lore_spawn!(tasks, async move {
                let hash = hash::hash_slice(chunk_buffer.as_ref());
                let chunk_address = if hash_only {
                    Address { context, hash }
                } else {
                    let permit =
                        crate::concurrency::acquire_fragment_memory_permit(chunk_buffer.len())
                            .await;
                    let result = store_fragment(
                        store,
                        partition,
                        Address { context, hash },
                        fragment,
                        chunk_buffer,
                        flags.local_cache_priority,
                        session,
                        task_tracker,
                        permit,
                    )
                    .await?;
                    result.address
                };
                Ok((chunk_index, chunk_content_offset, chunk_address))
            });

            chunk_content_offset += chunk_content_size;
            chunk_offset += chunk_size;
            chunk_index += 1;
        }
        drop(buffer);

        let mut list_buffer =
            BytesMut::with_capacity(tasks.len() * std::mem::size_of::<FragmentReference>());
        let list = unsafe {
            std::slice::from_raw_parts_mut(
                list_buffer.as_mut_ptr().cast::<FragmentReference>(),
                tasks.len(),
            )
        };

        let mut failure = None;
        while let Some(result) = tasks.join_next().await {
            match result
                .map_err(|e| StorageError::internal_with_context(e, "task failure"))
                .and_then(|r| r)
            {
                Ok((chunk_index, chunk_content_offset, chunk_address)) => {
                    list[chunk_index].hash = chunk_address.hash;
                    list[chunk_index].offset_content = chunk_content_offset as u64;
                }
                Err(err) => {
                    failure = failure.or(Some(err));
                }
            }
        }

        if let Some(err) = failure {
            return Err(err);
        }

        unsafe {
            list_buffer.set_len(list_buffer.capacity());
        }
        let buffer = list_buffer.freeze();

        write_fragmentlist(
            store,
            partition,
            context,
            buffer,
            content_size,
            flags,
            hash_only,
            remote_session,
            tracker,
        )
        .await
    }
}

/// Helper function to enforce compiler breaking the async recursion chain
/// and pinning the future on heap allocation.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub fn write_fragmentlist(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    buffer: Bytes,
    content_size: usize,
    flags: WriteOptions,
    hash_only: bool,
    remote_session: Option<Arc<StorageSession>>,
    tracker: Option<Arc<crate::write_tracker::WriteTracker>>,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<(Address, Fragment), StorageError>> + Send>,
> {
    Box::pin(write_fragmentlist_impl(
        store,
        partition,
        context,
        buffer,
        content_size,
        flags,
        hash_only,
        remote_session,
        tracker,
    ))
}

/// Unsafe extension of lifetime. Caller must guarantee the reference outlives
/// all uses. Used for `FastCDC`'s borrow of the buffer slice.
pub(crate) unsafe fn extend_lifetime<T>(data: &T) -> &'static T
where
    T: ?Sized,
{
    unsafe { &*(data as *const T) }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    /// Make a buffer of random bytes so chunking has to actually cut it.
    fn mixed_pattern_buffer(size: usize) -> Bytes {
        use rand::Rng;
        let mut data = vec![0u8; size];
        rand::rng().fill(&mut data[..]);
        Bytes::from(data)
    }

    #[tokio::test]
    async fn fastcdc_batch_handles_buffer_smaller_than_min_chunk() {
        // Tiny buffer — should be one chunk covering the whole thing.
        let buffer = mixed_pattern_buffer(1024);
        let actual = chunk_boundaries(buffer.clone(), 0)
            .await
            .expect("chunking succeeds");
        assert_eq!(actual, vec![(0, buffer.len())]);
    }

    #[tokio::test]
    async fn fastcdc_batch_handles_empty_buffer() {
        let buffer = Bytes::new();
        let actual = chunk_boundaries(buffer, 0)
            .await
            .expect("chunking succeeds");
        assert!(actual.is_empty());
    }

    #[tokio::test]
    async fn fastcdc_batch_handles_pathological_all_zero_buffer() {
        // All-zero input — the rolling hash never matches, but the split should still be clean.
        let buffer = Bytes::from(vec![0u8; 512 * 1024]);
        let actual = chunk_boundaries(buffer.clone(), 0)
            .await
            .expect("chunking succeeds");
        let reconstructed_size: usize = actual.iter().map(|(s, e)| e - s).sum();
        assert_eq!(reconstructed_size, buffer.len());
        assert!(actual.iter().all(|&(s, e)| s < e));
        assert_eq!(actual.first().copied(), Some((0, actual[0].1)));
        assert_eq!(actual.last().unwrap().1, buffer.len());
    }

    #[tokio::test]
    async fn fixed_size_chunking_covers_whole_buffer() {
        let buffer = mixed_pattern_buffer(10 * 1024 + 17);
        let step = 1024;
        let actual = chunk_boundaries(buffer.clone(), step)
            .await
            .expect("chunking succeeds");

        let expected: Vec<(usize, usize)> = (0..buffer.len())
            .step_by(step)
            .map(|o| (o, (o + step).min(buffer.len())))
            .collect();
        assert_eq!(actual, expected);

        let reconstructed_size: usize = actual.iter().map(|(s, e)| e - s).sum();
        assert_eq!(reconstructed_size, buffer.len());
    }

    #[tokio::test]
    async fn fixed_size_chunking_handles_buffer_smaller_than_step() {
        let buffer = Bytes::from(vec![1u8; 100]);
        let actual = chunk_boundaries(buffer.clone(), 1024)
            .await
            .expect("chunking succeeds");
        assert_eq!(actual, vec![(0, buffer.len())]);
    }

    // -----------------------------------------------------------------------
    // A file read a window at a time is cut and stored as the whole buffer is

    const MIN: usize = FRAGMENT_SIZE_MINIMUM;
    const AVG: usize = FRAGMENT_SIZE_EXPECTED;
    const MAX: usize = FRAGMENT_SIZE_THRESHOLD;
    /// A window of the largest chunk, windows that end inside a chunk, and the
    /// window `write_from_file` reads.
    const WINDOWS: [usize; 5] = [MAX, MAX + 1, 2 * MAX - 1, 3 * MAX + 7, 4 << 20];

    /// Bytes that do not repeat, from a seeded xorshift so a failure reproduces.
    fn random_bytes(size: usize, seed: u64) -> Vec<u8> {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut data = Vec::with_capacity(size + 8);
        while data.len() < size {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            data.extend_from_slice(&state.to_le_bytes());
        }
        data.truncate(size);
        data
    }

    /// Contents that cut in different ways: incompressible bytes, which cut
    /// where their content says, of sizes around the chunk sizes; zeros, which
    /// never match and cut at the largest chunk; and one block repeated, whose
    /// repeats span the windows.
    fn contents() -> Vec<(String, Bytes)> {
        let sizes = [
            0,
            1,
            MIN - 1,
            MIN,
            MIN + 1,
            AVG - 1,
            AVG,
            AVG + 1,
            MAX - 1,
            MAX,
            MAX + 1,
            2 * MAX,
            3 * MAX + 1,
            4 * MAX,
            5 * MAX - 1,
            (5 << 20) + 123,
        ];
        let mut contents: Vec<(String, Bytes)> = sizes
            .into_iter()
            .map(|size| {
                (
                    format!("{size} random bytes"),
                    Bytes::from(random_bytes(size, size as u64)),
                )
            })
            .collect();
        for size in [4 * MAX, 4 * MAX + 1] {
            contents.push((format!("{size} zeros"), Bytes::from(vec![0; size])));
        }
        let block = random_bytes((100 << 10) + 7, 7);
        contents.push(("a repeated block".into(), Bytes::from(block.repeat(30))));
        contents
    }

    /// A reader that returns a varying, seeded count of bytes from each read, so
    /// that the reads end anywhere.
    struct ShortReads<R> {
        inner: R,
        state: u64,
    }

    impl<R> ShortReads<R> {
        fn new(inner: R) -> Self {
            Self {
                inner,
                state: 0x2545_f491_4f6c_dd1d,
            }
        }
    }

    impl<R: Read> Read for ShortReads<R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.state ^= self.state << 13;
            self.state ^= self.state >> 7;
            self.state ^= self.state << 17;
            let limit = 1 + (self.state % 70_000) as usize;
            let limit = limit.min(buf.len());
            self.inner.read(&mut buf[..limit])
        }
    }

    /// The chunks a window over `file` cuts from `content`, checking that each
    /// holds the bytes of `content` at its place.
    fn window_cuts(
        file: impl Read,
        content: &[u8],
        window_size: usize,
        fixed_size_chunk: usize,
    ) -> Vec<(usize, usize)> {
        let mut window = ChunkWindow::new(file, content.len(), window_size, fixed_size_chunk);
        let mut cuts = Vec::new();
        let mut offset = 0;
        while offset < content.len() {
            let sizes = window.read_cuts().expect("read the window");
            assert!(!sizes.is_empty(), "every read completes a chunk");
            for size in sizes {
                assert_eq!(
                    window.take(size),
                    &content[offset..offset + size],
                    "the bytes of the chunk at {offset}"
                );
                cuts.push((offset, offset + size));
                offset += size;
            }
        }
        cuts
    }

    #[tokio::test]
    async fn window_cuts_are_the_cuts_of_the_whole_buffer() {
        let mut contents = contents();
        // Files that end exactly at the end of a window, and just around it.
        for window in &WINDOWS[..4] {
            for size in [2 * window - 1, 2 * window, 2 * window + 1] {
                let content = Bytes::from(random_bytes(size, size as u64));
                contents.push((format!("{size} random bytes"), content));
            }
        }
        for (name, content) in contents {
            for fixed_size_chunk in [0, 100_000] {
                let expected = chunk_boundaries(content.clone(), fixed_size_chunk)
                    .await
                    .expect("chunking succeeds");
                for window in WINDOWS {
                    let case = format!("{name}, window {window}, fixed {fixed_size_chunk}");
                    let whole_reads =
                        window_cuts(content.as_ref(), &content, window, fixed_size_chunk);
                    assert_eq!(whole_reads, expected, "{case}, whole reads");
                    let short_reads = window_cuts(
                        ShortReads::new(content.as_ref()),
                        &content,
                        window,
                        fixed_size_chunk,
                    );
                    assert_eq!(short_reads, expected, "{case}, short reads");
                }
            }
        }
    }

    #[test]
    fn window_fails_when_the_file_ends_before_its_size() {
        let content = random_bytes(2 * MAX, 2);
        let mut window = ChunkWindow::new(&content[..], 3 * MAX, MAX, 0);
        for _ in 0..content.len() {
            match window.read_cuts() {
                Ok(sizes) => {
                    for size in sizes {
                        window.take(size);
                    }
                }
                Err(err) => {
                    assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
                    return;
                }
            }
        }
        panic!("a file shorter than its size was read without an error");
    }

    async fn new_store(dir: &crate::test_util::TempDir, name: &str) -> Arc<dyn ImmutableStore> {
        crate::local::immutable_store::LocalImmutableStore::new(
            Some(dir.as_ref().join(name)),
            crate::local::immutable_store::ImmutableStoreSettings::default(),
        )
        .await
        .expect("create store")
    }

    #[tokio::test]
    async fn file_written_a_window_at_a_time_has_the_address_of_the_whole_buffer() {
        let dir = crate::test_util::TempDir::new("lore-storage-window-");
        let buffer_store = new_store(&dir, "buffer").await;
        let file_store = new_store(&dir, "file").await;
        let partition = Partition::from([0x31; 16]);
        let context = Context::from([0x32; 16]);
        let path = dir.as_ref().join("content");

        for (name, content) in contents() {
            if content.is_empty() {
                continue;
            }
            std::fs::write(&path, &content).expect("write the file");
            let expected = write_fragmented(
                buffer_store.clone(),
                partition,
                context,
                content.clone(),
                WriteOptions::default(),
                false,
                None,
                None,
            )
            .await
            .expect("write the buffer");

            for window in [MAX, 3 * MAX + 7] {
                for short_reads in [false, true] {
                    let file = std::fs::File::open(&path).expect("open the file");
                    let file: Box<dyn Read + Send> = if short_reads {
                        Box::new(ShortReads::new(file))
                    } else {
                        Box::new(file)
                    };
                    let (address, fragment) = write_fragmented_file(
                        file_store.clone(),
                        partition,
                        context,
                        file,
                        &path,
                        content.len(),
                        window,
                        WriteOptions::default(),
                        false,
                        None,
                        None,
                    )
                    .await
                    .expect("write the file");
                    let case = format!("{name}, window {window}, short reads {short_reads}");
                    assert_eq!(address, expected.0, "{case}");
                    assert_eq!(fragment.size_content, expected.1.size_content, "{case}");
                    assert_eq!(
                        fragment.flags & FragmentFlags::PayloadFragmented,
                        expected.1.flags & FragmentFlags::PayloadFragmented,
                        "{case}"
                    );
                }
            }
        }
    }
}
