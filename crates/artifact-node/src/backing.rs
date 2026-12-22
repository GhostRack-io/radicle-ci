//! The backing tier: an S3 bucket or an SFTP server's directory,
//! behind one [`ObjectStore`]. A CID's copy lives under
//! `<prefix>/v1/<cid>/`: `bao` for a blob; `hashseq`, `meta` and
//! `blobs/<blake3-hex>.bao` for each member of a collection. A `bao` object
//! is the blob's pre-order BAO encoding at the local store's chunk groups
//! (16 KiB): its size, then parents and content. Nothing is
//! shared across CIDs, so deleting one never touches another. `done` is
//! written last and holds the CID's content bytes in decimal; a copy
//! without it is never read, and a delete takes it first. A copy of an
//! older layout (`data`, a marker in `done`) is never read.
//!
//! Reads stream each object into the local store's BAO import, which
//! verifies every chunk group against the CID's BLAKE3 tree before it
//! keeps it: readers can serve it while the rest arrives, and bytes that
//! do not match are never kept. Nothing is staged on the local disk.
//!
//! A collection's members are written and read [`COPIES`] at a time: an SFTP
//! store takes seconds per `fsync`, and one member at a time made a copy of
//! many small files take minutes.
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use ghostrack_artifact_cid::parse_meta;
use ghostrack_artifact_wire::{Kind, parse_cid};
use iroh_blobs::api::TempTag;
use iroh_blobs::api::blobs::{Blobs, EncodedItem};
use iroh_blobs::api::proto::BlobStatus;
use iroh_blobs::protocol::ChunkRanges;
use iroh_blobs::util::{AsyncReadRecvStream, AsyncReadRecvStreamExtra};
use iroh_blobs::{Hash, HashAndFormat};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};
use uuid::Uuid;

use super::local::Local;
use super::s3::{Reader, S3, S3Error, Source};

/// The most members of a collection.
pub const MAX_MEMBERS: usize = 256;
/// The store calls one copy makes at once, writes and reads alike. An SFTP
/// store has four channels, and its [`Lane::Bulk`] transfers take at most
/// three of them (`sftp.rs`), so a reader's calls always find one.
pub const COPIES: usize = 3;
/// The most bytes of a collection's metadata blob read back.
const MAX_META: u64 = 16 << 20;
/// The local store's chunk group, which a `bao` object is encoded at.
const CHUNK_GROUP: u64 = 16 * 1024;
/// The pipe between a streamed object and the BAO import.
const PIPE: usize = 256 * 1024;

/// The bytes of a blob's `bao` object: the size, a parent per chunk group
/// past the first, and the content.
pub fn bao_bytes(size: u64) -> u64 {
    let groups = size.div_ceil(CHUNK_GROUP).max(1);
    8 + 64 * (groups - 1) + size
}

/// Why a backing store call failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BackingError {
    #[error("the object does not exist")]
    NotFound,
    /// The store has no room: the queue releases the oldest copies, unless
    /// the store's room is shared ([`ObjectStore::room_is_shared`]).
    #[error("the store has no room")]
    Full,
    #[error("the store is unavailable")]
    Unavailable,
}

impl From<S3Error> for BackingError {
    fn from(error: S3Error) -> Self {
        match error {
            S3Error::NotFound => Self::NotFound,
            S3Error::Full => Self::Full,
            S3Error::Unavailable => Self::Unavailable,
        }
    }
}

/// Whether a reader waits on a read. A transfer holds its store channel
/// to its end, minutes for a large member, so a store with few channels
/// (SFTP) caps writes and [`Lane::Bulk`] reads together and keeps a channel
/// for the rest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    /// What a reader's fill waits on: `meta`, a blob, or the member the
    /// reader asked for. The calls that take no lane (`done`, `hashseq`,
    /// heads, deletes, lists) are small and count as a reader's too.
    Reader,
    /// A member no reader asked for, read beside the others.
    Bulk,
}

/// What a backing store does with objects.
pub trait ObjectStore: Send + Sync {
    /// PUT the `length` bytes `source` reads; it may be opened more than
    /// once. Every write is [`Lane::Bulk`]: no reader waits on it.
    fn put_reader<'a>(
        &'a self,
        key: &'a str,
        length: u64,
        source: Source<'a>,
    ) -> BoxFuture<'a, Result<(), BackingError>>;
    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
    ) -> BoxFuture<'a, Result<(), BackingError>>;
    /// Stream the object at `key`, at most `limit` bytes, into `output`.
    /// Returns its length.
    fn get_into<'a>(
        &'a self,
        key: &'a str,
        limit: u64,
        lane: Lane,
        output: &'a mut (dyn AsyncWrite + Send + Unpin),
    ) -> BoxFuture<'a, Result<u64, BackingError>>;
    fn get_bytes<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Vec<u8>, BackingError>>;
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<u64>, BackingError>>;
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), BackingError>>;
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, BackingError>>;
    /// Remove what this node's interrupted writes left under a copy's
    /// prefix, before it writes the copy again. Nothing to do on S3, whose
    /// PUTs leave nothing behind.
    fn remove_leftovers<'a>(&'a self, _prefix: &'a str) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(async { Ok(()) })
    }
    /// Remove a deleted copy's emptied directories. Nothing to do on S3,
    /// which has none.
    fn remove_directories<'a>(
        &'a self,
        _prefix: &'a str,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(async { Ok(()) })
    }
    /// Whether the store's room is shared with writers other than its
    /// nodes, as an SFTP server's filesystem is. Its `Full` then waits:
    /// releasing the node's copies would not make room others took.
    fn room_is_shared(&self) -> bool {
        false
    }
}

impl ObjectStore for S3 {
    fn put_reader<'a>(
        &'a self,
        key: &'a str,
        length: u64,
        source: Source<'a>,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(async move { Ok(S3::put_reader(self, key, length, source).await?) })
    }

    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(async move { Ok(S3::put_bytes(self, key, bytes).await?) })
    }

    /// S3 has no channels to keep: every lane is the same.
    fn get_into<'a>(
        &'a self,
        key: &'a str,
        limit: u64,
        _lane: Lane,
        output: &'a mut (dyn AsyncWrite + Send + Unpin),
    ) -> BoxFuture<'a, Result<u64, BackingError>> {
        Box::pin(async move { Ok(S3::get_into(self, key, limit, output).await?) })
    }

    fn get_bytes<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Vec<u8>, BackingError>> {
        Box::pin(async move { Ok(S3::get_bytes(self, key).await?) })
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<u64>, BackingError>> {
        Box::pin(async move { Ok(S3::head(self, key).await?) })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(async move { Ok(S3::delete(self, key).await?) })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, BackingError>> {
        Box::pin(async move { Ok(S3::list(self, prefix).await?) })
    }
}

/// Why reading a copy back failed.
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    #[error(transparent)]
    Store(#[from] BackingError),
    /// The copy's bytes are not the CID's.
    #[error("the backing copy does not match its CID")]
    Corrupt,
    #[error(transparent)]
    Local(#[from] anyhow::Error),
}

/// A copy read back into the local store: its root kept by a temporary
/// tag, and the disk it takes there.
pub struct Restored {
    pub tag: TempTag,
    pub bytes: u64,
    pub disk_bytes: u64,
}

/// The node's backing store.
pub struct Backing {
    pub store_id: Uuid,
    pub store: Arc<dyn ObjectStore>,
    prefix: String,
    /// The most content this node keeps there.
    pub limit: Option<u64>,
}

fn hash_hex(hash: &[u8; 32]) -> String {
    ghostrack_s3_signing::hex(hash)
}

/// A member's key below its copy.
fn member_key(hash: &[u8; 32]) -> String {
    format!("blobs/{}.bao", hash_hex(hash))
}

/// The content bytes a `done` object holds, or none for anything else.
fn done_bytes(done: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(done).ok()?.strip_suffix('\n')?;
    if text.is_empty() || text.len() > 20 || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// Run the transfers of `work`, at most [`COPIES`] at once. After the
/// first failure no further one starts, and those in flight finish: no
/// request is dropped halfway. The answers of those that succeeded, and
/// every failure. Each future is boxed: it does nothing until it is run.
async fn bounded<T, E>(work: Vec<BoxFuture<'_, Result<T, E>>>) -> (Vec<T>, Vec<E>) {
    let mut waiting = work.into_iter();
    let mut running = FuturesUnordered::new();
    let (mut answers, mut failures) = (Vec::new(), Vec::new());
    loop {
        while failures.is_empty() && running.len() < COPIES {
            let Some(next) = waiting.next() else {
                break;
            };
            running.push(next);
        }
        match running.next().await {
            Some(Ok(answer)) => answers.push(answer),
            Some(Err(failure)) => failures.push(failure),
            None => return (answers, failures),
        }
    }
}

/// The failure a copy ends with: `Full` when any call saw it, so the queue
/// handles a full store as such, else the first.
fn first_failure(failures: Vec<BackingError>) -> Result<(), BackingError> {
    if failures.contains(&BackingError::Full) {
        return Err(BackingError::Full);
    }
    failures.into_iter().next().map_or(Ok(()), Err)
}

/// The failure a read ends with, as [`first_failure`] picks it.
fn first_read_failure(failures: Vec<ReadError>) -> Result<(), ReadError> {
    if failures
        .iter()
        .any(|failure| matches!(failure, ReadError::Store(BackingError::Full)))
    {
        return Err(ReadError::Store(BackingError::Full));
    }
    failures.into_iter().next().map_or(Ok(()), Err)
}

/// The size an imported `bao` object must have.
#[derive(Clone, Copy)]
enum Size<'a> {
    /// Exactly this many content bytes.
    Exact(u64),
    /// A member of a collection whose hash it names `count` times: its
    /// size, `count` times over, comes out of the bytes `remaining` of the
    /// collection's `done`, shared by the imports in flight. The object is
    /// read up to `done`'s whole bytes, so a member that does not fit is
    /// refused at its size header, whatever the others took meanwhile.
    Budget {
        remaining: &'a AtomicU64,
        count: u64,
        done: u64,
    },
}

impl Size<'_> {
    /// The most content bytes the object may hold.
    fn most(self) -> u64 {
        match self {
            Self::Exact(bytes) | Self::Budget { done: bytes, .. } => bytes,
        }
    }

    /// Whether an object of `size` content bytes is allowed: taken out of
    /// the shared budget, which never goes below zero.
    fn take(self, size: u64) -> bool {
        match self {
            Self::Exact(bytes) => size == bytes,
            Self::Budget {
                remaining, count, ..
            } => remaining
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(size.checked_mul(count)?)
                })
                .is_ok(),
        }
    }
}

/// A reader of a blob's `bao` object, encoded from the local store as it
/// is read. A failure ends it early, which the store's length check sees.
fn bao_reader(blobs: Blobs, hash: Hash) -> Reader {
    let (mut writer, reader) = tokio::io::duplex(PIPE);
    tokio::spawn(async move {
        let mut items = blobs.export_bao(hash, ChunkRanges::all()).stream();
        while let Some(item) = items.next().await {
            let written = match item {
                EncodedItem::Size(size) => writer.write_all(&size.to_le_bytes()).await,
                EncodedItem::Parent(parent) => {
                    let mut pair = [0_u8; 64];
                    pair[..32].copy_from_slice(parent.pair.0.as_bytes());
                    pair[32..].copy_from_slice(parent.pair.1.as_bytes());
                    writer.write_all(&pair).await
                }
                EncodedItem::Leaf(leaf) => writer.write_all(&leaf.data).await,
                EncodedItem::Done => break,
                EncodedItem::Error(_) => return,
            };
            if written.is_err() {
                return;
            }
        }
        let _ = writer.shutdown().await;
    });
    Box::new(reader)
}

/// The import's side of a streamed object: notes whether it reached the
/// end, which tells a short object from one whose bytes did not verify.
struct CopyReader<R> {
    inner: R,
    ended: Arc<AtomicBool>,
}

impl<R: AsyncRead + Unpin> AsyncRead for CopyReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        match &polled {
            Poll::Ready(Ok(())) if buf.filled().len() == before && buf.remaining() > 0 => {
                self.ended.store(true, Ordering::SeqCst);
            }
            Poll::Ready(Err(_)) => self.ended.store(true, Ordering::SeqCst),
            _ => {}
        }
        polled
    }
}

impl<R: AsyncRead + Unpin + Send> AsyncReadRecvStreamExtra for CopyReader<R> {
    fn inner(&mut self) -> &mut (impl AsyncRead + Unpin + Send) {
        self
    }

    fn stop(&mut self, _code: iroh::endpoint::VarInt) -> std::io::Result<()> {
        Ok(())
    }

    fn id(&self) -> u64 {
        0
    }
}

impl Backing {
    pub fn new(
        store_id: Uuid,
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        limit: Option<u64>,
    ) -> Self {
        Self {
            store_id,
            store,
            prefix: prefix.trim_matches('/').to_owned(),
            limit,
        }
    }

    /// The key prefix of a CID's copy, ending in `/`.
    pub fn copy_prefix(&self, cid: &str) -> String {
        if self.prefix.is_empty() {
            format!("v1/{cid}/")
        } else {
            format!("{}/v1/{cid}/", self.prefix)
        }
    }

    fn key(&self, cid: &str, rest: &str) -> String {
        format!("{}{rest}", self.copy_prefix(cid))
    }

    /// The content bytes of a complete copy: `done` holds them and the
    /// copy's root objects exist. A collection's member blobs are not
    /// listed: `done` is written after every object, so its presence is
    /// the guarantee, and [`Self::read_copy`] fails on a missing member.
    /// `done` and the roots are asked at once, at most three calls.
    async fn done(&self, cid: &str) -> Result<Option<u64>, BackingError> {
        let Some((kind, _)) = parse_cid(cid) else {
            return Ok(None);
        };
        let roots: &[&str] = match kind {
            Kind::Blob => &["bao"],
            Kind::Collection => &["hashseq", "meta"],
        };
        let done_key = self.key(cid, "done");
        let root_keys: Vec<String> = roots.iter().map(|root| self.key(cid, root)).collect();
        let (done, heads) = tokio::join!(
            self.store.get_bytes(&done_key),
            futures_util::future::join_all(root_keys.iter().map(|key| self.store.head(key)))
        );
        let bytes = match done {
            Ok(done) => match done_bytes(&done) {
                Some(bytes) => bytes,
                None => return Ok(None),
            },
            Err(BackingError::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        for head in heads {
            if head?.is_none() {
                return Ok(None);
            }
        }
        Ok(Some(bytes))
    }

    /// Whether a complete copy is there ([`Self::copy_bytes`]).
    ///
    /// # Errors
    /// The store does not answer.
    pub async fn has_copy(&self, cid: &str) -> Result<bool, BackingError> {
        Ok(self.done(cid).await?.is_some())
    }

    /// Write the local copy of `cid` to the store, `done` last. Each blob
    /// streams from the local store, which holds the entry for the write:
    /// nothing is staged on the local disk. A collection's distinct
    /// members go [`COPIES`] at a time; after a failure the ones in flight
    /// finish and stay (their keys name their content, so the next try
    /// finds them), and no `done` is written.
    ///
    /// # Errors
    /// The local copy cannot be read, or the store refuses (`Full`) or does
    /// not answer.
    pub async fn write_copy(&self, local: &Local, cid: &str) -> Result<(), BackingError> {
        let (kind, digest) = parse_cid(cid).ok_or(BackingError::Unavailable)?;
        self.store.remove_leftovers(&self.copy_prefix(cid)).await?;
        let _reading = local
            .read(cid)
            .await
            .ok()
            .flatten()
            .ok_or(BackingError::Unavailable)?;
        let bytes = match kind {
            Kind::Blob => {
                self.put_blob(local, &self.key(cid, "bao"), Hash::from_bytes(digest))
                    .await?
            }
            Kind::Collection => {
                let store = local.store.as_ref();
                let hashseq = store
                    .blobs()
                    .get_bytes(Hash::from_bytes(digest))
                    .await
                    .map_err(|_| BackingError::Unavailable)?;
                let hashes = members(&hashseq).ok_or(BackingError::Unavailable)?;
                let (meta_hash, files) = hashes.split_first().ok_or(BackingError::Unavailable)?;
                let meta = store
                    .blobs()
                    .get_bytes(Hash::from_bytes(*meta_hash))
                    .await
                    .map_err(|_| BackingError::Unavailable)?;
                // A collection may hold two files of one content: each
                // hash is written once, and each file counts in the total.
                let mut distinct: Vec<[u8; 32]> = Vec::with_capacity(files.len());
                for hash in files {
                    if !distinct.contains(hash) {
                        distinct.push(*hash);
                    }
                }
                let puts = distinct
                    .into_iter()
                    .map(|hash| -> BoxFuture<'_, Result<_, BackingError>> {
                        Box::pin(async move {
                            let key = self.key(cid, &member_key(&hash));
                            let size = self.put_blob(local, &key, Hash::from_bytes(hash)).await?;
                            Ok((hash, size))
                        })
                    })
                    .collect();
                let (sizes, failures) = bounded(puts).await;
                first_failure(failures)?;
                let sizes: HashMap<[u8; 32], u64> = sizes.into_iter().collect();
                let total = files
                    .iter()
                    .map(|hash| sizes.get(hash).copied().unwrap_or(0))
                    .sum::<u64>();
                self.store.put_bytes(&self.key(cid, "meta"), meta).await?;
                self.store
                    .put_bytes(&self.key(cid, "hashseq"), hashseq)
                    .await?;
                total
            }
        };
        self.store
            .put_bytes(&self.key(cid, "done"), Bytes::from(format!("{bytes}\n")))
            .await
    }

    /// PUT a complete local blob's `bao` object at `key`, encoded from the
    /// local store as it streams. Returns the blob's content bytes.
    async fn put_blob(&self, local: &Local, key: &str, hash: Hash) -> Result<u64, BackingError> {
        let blobs = local.store.blobs().clone();
        let Ok(BlobStatus::Complete { size }) = blobs.status(hash).await else {
            return Err(BackingError::Unavailable);
        };
        let source = move || -> Reader { bao_reader(blobs.clone(), hash) };
        self.store.put_reader(key, bao_bytes(size), &source).await?;
        Ok(size)
    }

    /// The content bytes of a complete copy, as its `done` says, or none
    /// without one.
    ///
    /// # Errors
    /// The store does not answer.
    pub async fn copy_bytes(&self, cid: &str) -> Result<Option<u64>, ReadError> {
        Ok(self.done(cid).await?)
    }

    /// Stream the `bao` object at `key` into the local store's import of
    /// `hash`: each chunk group is kept once it verifies, so readers can
    /// serve it while the rest arrives. The object's size header must be
    /// what `size` allows, checked before any content is imported.
    async fn import(
        &self,
        local: &Local,
        key: &str,
        hash: Hash,
        size: Size<'_>,
        lane: Lane,
    ) -> Result<(), ReadError> {
        let (writer, reader) = tokio::io::duplex(PIPE);
        let limit = bao_bytes(size.most());
        let store = Arc::clone(&self.store);
        let get = async move {
            let mut writer = writer;
            let got = store.get_into(key, limit, lane, &mut writer).await;
            let _ = writer.shutdown().await;
            got
        };
        let ended = Arc::new(AtomicBool::new(false));
        let import = {
            let ended = Arc::clone(&ended);
            async move {
                let mut reader = CopyReader {
                    inner: reader,
                    ended,
                };
                let mut header = [0_u8; 8];
                if reader.read_exact(&mut header).await.is_err() {
                    return Err(None);
                }
                if !size.take(u64::from_le_bytes(header)) {
                    return Err(Some(ReadError::Corrupt));
                }
                let stream = AsyncReadRecvStream::new(CopyReader {
                    inner: std::io::Cursor::new(header).chain(reader),
                    ended: Arc::new(AtomicBool::new(false)),
                });
                local
                    .store
                    .blobs()
                    .import_bao_reader(hash, ChunkRanges::all(), stream)
                    .await
                    .map(|_| ())
                    .map_err(|_| None)
            }
        };
        let (got, imported) = tokio::join!(get, import);
        match imported {
            Ok(()) => {}
            Err(Some(error)) => return Err(error),
            // A short object is the store's failure when its read failed;
            // bytes that did not verify are a corrupt copy.
            Err(None) => {
                return Err(match got {
                    Err(error) if ended.load(Ordering::SeqCst) => ReadError::Store(error),
                    _ => ReadError::Corrupt,
                });
            }
        }
        match local.store.blobs().status(hash).await {
            Ok(BlobStatus::Complete { .. }) => Ok(()),
            _ => Err(ReadError::Corrupt),
        }
    }

    /// Read a complete copy back into the local store, verified, streaming:
    /// a blob's `bao`; a collection's `hashseq` and `meta`, then `first`'s
    /// member alone when it names one, then the other distinct members
    /// [`COPIES`] at a time, as [`Lane::Bulk`]. None when there is no
    /// complete copy (a partial one is never read). What verified before a
    /// failure stays for the caller's temporary tag to keep; after a
    /// failure the imports in flight finish and no other starts.
    ///
    /// # Errors
    /// The store does not answer, the bytes are not the CID's or not the
    /// size `done` says, or the local store fails.
    pub async fn read_copy(
        &self,
        local: &Local,
        cid: &str,
        max_bytes: u64,
        first: Option<&str>,
    ) -> Result<Option<Restored>, ReadError> {
        let (kind, digest) = parse_cid(cid).ok_or(ReadError::Corrupt)?;
        let Some(bytes) = self.done(cid).await? else {
            return Ok(None);
        };
        if bytes > max_bytes {
            return Err(ReadError::Store(BackingError::Unavailable));
        }
        let store = local.store.as_ref();
        let root = Hash::from_bytes(digest);
        match kind {
            Kind::Blob => {
                let tag = store
                    .tags()
                    .temp_tag(HashAndFormat::raw(root))
                    .await
                    .map_err(|error| ReadError::Local(anyhow::anyhow!("hold: {error}")))?;
                self.import(
                    local,
                    &self.key(cid, "bao"),
                    root,
                    Size::Exact(bytes),
                    Lane::Reader,
                )
                .await?;
                Ok(Some(Restored {
                    tag,
                    bytes,
                    disk_bytes: super::local::blob_disk_bytes(bytes),
                }))
            }
            Kind::Collection => {
                let hashseq = self.store.get_bytes(&self.key(cid, "hashseq")).await?;
                if blake3::hash(&hashseq).as_bytes() != &digest {
                    return Err(ReadError::Corrupt);
                }
                let hashes = members(&hashseq).ok_or(ReadError::Corrupt)?;
                let (meta_hash, files) = hashes.split_first().ok_or(ReadError::Corrupt)?;
                if files.len() > MAX_MEMBERS {
                    return Err(ReadError::Corrupt);
                }
                let mut meta = Vec::new();
                self.store
                    .get_into(&self.key(cid, "meta"), MAX_META, Lane::Reader, &mut meta)
                    .await?;
                if blake3::hash(&meta).as_bytes() != meta_hash {
                    return Err(ReadError::Corrupt);
                }
                let names = parse_meta(&meta).ok_or(ReadError::Corrupt)?;
                if names.len() != files.len() {
                    return Err(ReadError::Corrupt);
                }
                // The root first: its temporary tag keeps every member the
                // HashSeq names from the garbage collector.
                let tag = store
                    .tags()
                    .temp_tag(HashAndFormat::hash_seq(root))
                    .await
                    .map_err(|error| ReadError::Local(anyhow::anyhow!("hold: {error}")))?;
                let disk_bytes = (meta.len() + hashseq.len()) as u64;
                let meta_hash = Hash::from_bytes(*meta_hash);
                for (blob, want) in [(Bytes::from(hashseq), root), (Bytes::from(meta), meta_hash)] {
                    let added =
                        store.add_bytes(blob).temp_tag().await.map_err(|error| {
                            ReadError::Local(anyhow::anyhow!("import: {error}"))
                        })?;
                    if added.hash() != want {
                        return Err(ReadError::Corrupt);
                    }
                }
                // Each distinct member once, `first`'s first, with the
                // number of files that name it.
                let mut counts: HashMap<[u8; 32], u64> = HashMap::new();
                for hash in files {
                    *counts.entry(*hash).or_default() += 1;
                }
                let wanted = first
                    .and_then(|name| names.iter().position(|named| named == name))
                    .map(|index| files[index]);
                let mut order: Vec<[u8; 32]> = Vec::with_capacity(counts.len());
                for hash in wanted.iter().chain(files) {
                    if !order.contains(hash) {
                        order.push(*hash);
                    }
                }
                // Every member's size, times its count, comes out of one
                // budget of `done`'s bytes: a bad `done` never has more
                // than it says imported, whatever runs at once.
                let remaining = AtomicU64::new(bytes);
                let member = |hash: [u8; 32], lane| -> BoxFuture<'_, Result<_, ReadError>> {
                    let size = Size::Budget {
                        remaining: &remaining,
                        count: counts.get(&hash).copied().unwrap_or(1),
                        done: bytes,
                    };
                    Box::pin(async move {
                        let size = self.read_member(local, cid, hash, size, lane).await?;
                        Ok((hash, size))
                    })
                };
                let mut sizes: HashMap<[u8; 32], u64> = HashMap::with_capacity(order.len());
                let rest = match wanted {
                    // The member a reader waits on comes alone, soonest,
                    // on a channel no bulk transfer holds.
                    Some(_) => {
                        let (hash, size) = member(order[0], Lane::Reader).await?;
                        sizes.insert(hash, size);
                        &order[1..]
                    }
                    None => &order[..],
                };
                let rest = rest.iter().map(|hash| member(*hash, Lane::Bulk)).collect();
                let (read, failures) = bounded(rest).await;
                first_read_failure(failures)?;
                sizes.extend(read);
                let mut total = 0_u64;
                let mut disk = disk_bytes;
                for hash in files {
                    let size = sizes.get(hash).copied().ok_or(ReadError::Corrupt)?;
                    total = total.saturating_add(size);
                    disk = disk.saturating_add(super::local::blob_disk_bytes(size));
                }
                if total != bytes {
                    return Err(ReadError::Corrupt);
                }
                Ok(Some(Restored {
                    tag,
                    bytes,
                    disk_bytes: disk,
                }))
            }
        }
    }

    /// Read one member of a collection into the local store, unless
    /// another CID brought it already, and take its size out of the
    /// budget either way. Returns its content bytes.
    async fn read_member(
        &self,
        local: &Local,
        cid: &str,
        member: [u8; 32],
        size: Size<'_>,
        lane: Lane,
    ) -> Result<u64, ReadError> {
        let hash = Hash::from_bytes(member);
        let blobs = local.store.blobs();
        if let Ok(BlobStatus::Complete { size: present }) = blobs.status(hash).await {
            return if size.take(present) {
                Ok(present)
            } else {
                Err(ReadError::Corrupt)
            };
        }
        let key = self.key(cid, &member_key(&member));
        self.import(local, &key, hash, size, lane).await?;
        match blobs.status(hash).await {
            Ok(BlobStatus::Complete { size }) => Ok(size),
            _ => Err(ReadError::Corrupt),
        }
    }

    /// Delete a CID's copy: `done` first, then the rest [`COPIES`] at a
    /// time, then its directories.
    ///
    /// # Errors
    /// The store does not answer.
    pub async fn delete_copy(&self, cid: &str) -> Result<(), BackingError> {
        self.store.delete(&self.key(cid, "done")).await?;
        let prefix = self.copy_prefix(cid);
        let keys = self.store.list(&prefix).await?;
        let deletes = keys
            .iter()
            .filter(|key| key.starts_with(&prefix))
            .map(|key| self.store.delete(key))
            .collect();
        let (_, failures) = bounded(deletes).await;
        first_failure(failures)?;
        self.store.remove_directories(&prefix).await
    }
}

/// The hashes of a `HashSeq` blob.
fn members(hashseq: &[u8]) -> Option<Vec<[u8; 32]>> {
    if !hashseq.len().is_multiple_of(32) || hashseq.len() > 32 * (MAX_MEMBERS + 1) {
        return None;
    }
    Some(
        hashseq
            .chunks_exact(32)
            .map(|chunk| chunk.try_into().unwrap_or([0; 32]))
            .collect(),
    )
}
