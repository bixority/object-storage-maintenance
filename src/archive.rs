use crate::storage;
use async_compression::{Level, tokio::write::XzEncoder};
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::{Stream, StreamExt, TryStreamExt, future::ready, stream};
use object_store::{GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt};
use object_store::{buffered::BufWriter, path::Path};
use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};
use std::{io, mem, pin::pin, sync::Arc, time::Duration};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::{task::yield_now, time::timeout};
use url::Url;

/// The archive keeps the order of the listing.
const PARALLEL_DOWNLOADS: usize = 64;
/// Larger objects are read in chunks of this size, so at most 16 MiB wait for the compression.
/// It has to be a multiple of the block size.
const CHUNK_SIZE: usize = 256 * 1024;
/// Of a tar file
const BLOCK_SIZE: usize = 512;
/// Each upload holds one part in memory. Two are as fast as the compression needs them.
const PARALLEL_UPLOADS: usize = 2;
/// Bulk requests for up to 1000 objects, where the storage has them
const PARALLEL_DELETIONS: usize = 8;
/// For the storage to cancel an unfinished upload
const GRACE_PERIOD: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Cannot open the store: {0}")]
    Open(object_store::Error),

    #[error("--src and --dst are the same place")]
    SamePlace,

    #[error(
        "The archive {0} already exists, nothing was deleted. \
         Move it to another place, or use another --cutoff or --dst"
    )]
    Exists(Path),

    #[error("Archiving failed, nothing was deleted: {0}")]
    Archive(io::Error),

    #[error("The archive is complete, but not all originals were deleted: {0}")]
    Delete(io::Error),
}

/// The objects in the archive, as they were listed. Takes 8 bytes for each, not its whole path.
#[derive(Default)]
struct Archived {
    versions: HashSet<u64>,
    hasher: RandomState,
}

impl Archived {
    fn insert(&mut self, object: &ObjectMeta) {
        self.versions.insert(self.version(object));
    }

    fn contains(&self, object: &ObjectMeta) -> bool {
        self.versions.contains(&self.version(object))
    }

    fn version(&self, object: &ObjectMeta) -> u64 {
        let time = object.last_modified;
        self.hasher
            .hash_one((&object.location, time, object.size, &object.e_tag))
    }
}

/// Packs the objects of `src` that are older than `cutoff` into one tar.xz object in `dst`, and
/// deletes them. Stops when `interrupt` is ready.
pub async fn archive(
    src: &Url,
    dst: &Url,
    cutoff: Option<DateTime<Utc>>,
    buffer: usize,
    level: Level,
    interrupt: impl Future<Output = ()>,
) -> Result<(), Error> {
    let (src_store, prefix) = storage::open(src).map_err(Error::Open)?;
    let (dst_store, dst_path) = storage::open(dst).map_err(Error::Open)?;
    let same_store = src_store.to_string() == dst_store.to_string();
    let same_store = same_store && src.authority() == dst.authority();
    if same_store && prefix == dst_path {
        return Err(Error::SamePlace);
    }

    println!("Archiving from {src} to {dst}");

    let cutoff = cutoff.unwrap_or_else(|| Utc::now() - TimeDelta::seconds(1));
    let name = format!("archive_{}.tar.xz", cutoff.format("%Y%m%d_%H%M%S"));
    let path = dst_path.clone().join(name);
    // Earlier archives stay where they are when `dst` is a directory in `src`.
    let dst_in_src = same_store && dst_path.prefix_matches(&prefix);
    let objects = src_store.list(Some(&prefix)).try_filter(|object| {
        let in_dst = dst_in_src && object.location.prefix_matches(&dst_path);
        ready(object.last_modified < cutoff && !in_dst)
    });

    let mut sink = BufWriter::with_capacity(Arc::clone(&dst_store), path.clone(), buffer)
        .with_max_concurrency(PARALLEL_UPLOADS);
    let mut interrupt = pin!(interrupt);
    let result = {
        let mut xz = XzEncoder::with_quality(&mut sink, level);
        let packing = async {
            check_is_free(&dst_store, &path).await?;
            let packed = pack(&src_store, objects, &mut xz).await;
            let archived = packed.map_err(Error::Archive)?;
            // Without a shutdown nothing is uploaded.
            if !archived.versions.is_empty() {
                // Again, for another run that has started at the same time.
                check_is_free(&dst_store, &path).await?;
                xz.shutdown().await.map_err(Error::Archive)?;
            }
            Ok(archived)
        };
        tokio::select! {
            biased;
            () = &mut interrupt => Err(Error::Archive(interrupted())),
            result = packing => result,
        }
    };
    let archived = match result {
        Ok(archived) => archived,
        Err(error) => {
            // The uploaded parts would stay in the storage, invisible but not for free.
            if !matches!(timeout(GRACE_PERIOD, sink.abort()).await, Ok(Ok(()))) {
                eprintln!(
                    "The upload was not cancelled, the storage may have the archive or its parts"
                );
            }
            return Err(error);
        }
    };
    if archived.versions.is_empty() {
        println!("There is nothing to archive");
        return Ok(());
    }
    println!("Created {path} with {} objects", archived.versions.len());

    tokio::select! {
        biased;
        () = interrupt => Err(interrupted()),
        result = delete(&src_store, &prefix, &archived) => result.map_err(io::Error::from),
    }
    .map_err(Error::Delete)
}

fn interrupted() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "interrupted")
}

/// The storage would replace an archive without a word, and its originals are deleted already.
async fn check_is_free(store: &dyn ObjectStore, path: &Path) -> Result<(), Error> {
    match store.head(path).await {
        Ok(_) => Err(Error::Exists(path.clone())),
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(Error::Archive(error.into())),
    }
}

/// Writes a tar file with all `objects`, except those that are not in the store as they were
/// listed.
async fn pack(
    store: &dyn ObjectStore,
    objects: impl Stream<Item = object_store::Result<ObjectMeta>>,
    tar: &mut (impl AsyncWrite + Unpin),
) -> io::Result<Archived> {
    let mut chunks =
        pin!(
            objects
                .map_ok(|object| {
                    let object = Arc::new(object);
                    let starts = (0..object.size.max(1)).step_by(CHUNK_SIZE);
                    stream::iter(starts.map(move |start| {
                        Ok::<_, object_store::Error>((Arc::clone(&object), start))
                    }))
                })
                .try_flatten()
                .map_ok(|(object, start)| async move {
                    let content = read(store, &object, start).await;
                    Ok((object, start, content))
                })
                .try_buffered(PARALLEL_DOWNLOADS)
        );
    let mut archived = Archived::default();
    let mut skip = false;

    // Nothing here flushes the compression: that would make an archive of small objects several
    // times as large, and liblzma fails if the upload lets a flush wait.
    while let Some((object, start, content)) = chunks.try_next().await? {
        let path = &object.location;
        if start == 0 {
            skip = matches!(content, Ok(None));
            if skip {
                println!("Skipping {path}, it is not the object that was listed");
            } else {
                println!("Archiving {path}");
                tar.write_all(&header(&object)?).await?;
                archived.insert(&object);
            }
        }
        if skip {
            continue;
        }

        let content = content?
            .ok_or_else(|| io::Error::other(format!("{path} changed while it was read")))?;
        tar.write_all(&content).await?;
        let padding = content.len().next_multiple_of(BLOCK_SIZE) - content.len();
        tar.write_all(&[0; BLOCK_SIZE][..padding]).await?;
        // The compression never waits, so an interrupt would go unnoticed.
        yield_now().await;
    }

    // Two empty blocks end a tar file.
    tar.write_all(&[0; 2 * BLOCK_SIZE]).await?;
    Ok(archived)
}

/// Reads one chunk. `None` means that the object is not the listed one: it was changed or deleted
/// since then, or it is the marker of a folder, whose key ends in a slash that `Path` leaves out.
async fn read(
    store: &dyn ObjectStore,
    object: &ObjectMeta,
    start: u64,
) -> object_store::Result<Option<bytes::Bytes>> {
    let end = object.size.min(start + CHUNK_SIZE as u64);
    let is_part = end - start < object.size;
    let options = GetOptions::new().with_range(is_part.then_some(start..end));

    match store.get_opts(&object.location, options).await {
        Ok(result) if is_same(&result.meta, object) => result.bytes().await.map(Some),
        Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Compares the answer to a download with the listing.
fn is_same(answer: &ObjectMeta, listed: &ObjectMeta) -> bool {
    let is_same_version = match (&answer.e_tag, &listed.e_tag) {
        // Azure lists it without the quotes.
        (Some(answer), Some(listed)) => answer.trim_matches('"') == listed.trim_matches('"'),
        // Only a listing has fractions of a second.
        _ => answer.last_modified.timestamp() == listed.last_modified.timestamp(),
    };
    is_same_version && answer.size == listed.size
}

/// The blocks before the content of an object. A path over 100 bytes takes more than one.
fn header(object: &ObjectMeta) -> io::Result<Vec<u8>> {
    let mut header = tar::Header::new_gnu();
    header.set_size(object.size);
    header.set_mode(0o644);
    // Times before 1970 have no place in this format.
    header.set_mtime(u64::try_from(object.last_modified.timestamp()).unwrap_or(0));

    let mut blocks = tar::Builder::new(Vec::new());
    blocks.append_data(&mut header, object.location.as_ref(), io::empty())?;
    Ok(mem::take(blocks.get_mut()))
}

/// Deletes the archived objects. Those that were changed since they were listed stay: their new
/// content is not in the archive.
async fn delete(
    store: &dyn ObjectStore,
    prefix: &Path,
    archived: &Archived,
) -> object_store::Result<()> {
    // Page by page, because the next one can take a while: the shorter the time between listing
    // and deletion, the less can change in it.
    let mut results = store
        .list(Some(prefix))
        .ready_chunks(1000)
        .map(|page| {
            let unchanged: Vec<_> = page
                .into_iter()
                .filter(|object| !matches!(object, Ok(object) if !archived.contains(object)))
                .map(|object| object.map(|object| object.location))
                .collect();
            store.delete_stream(stream::iter(unchanged).boxed())
        })
        .flatten_unordered(PARALLEL_DELETIONS);
    let mut deleted = 0;
    let mut first_error = None;

    // One object that can not be deleted does not keep the others.
    while let Some(result) = results.next().await {
        match result {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => deleted += 1,
            Err(error) => first_error = first_error.or(Some(error)),
        }
    }

    println!("Deleted {deleted} of {} objects", archived.versions.len());
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests;
