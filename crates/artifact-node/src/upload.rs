//! `PUT /v1/uploads/{cid}` with `Authorization: Grant …`.
//!
//! A blob's body is its bytes; a collection's is a POSIX tar of the
//! directory: regular files and directories only, named as the canonical
//! walk names them, at most 256 files, and no more than the grant's
//! bytes plus 512 per entry plus 1 KiB. The body is staged under
//! `root/staging` (counted against the local limit while it lasts) and
//! synced every [`STAGE_SYNC`] bytes, its size and CID checked as it
//! arrives. On its last byte the staging directory moves to
//! `root/imports/<cid>` and a `staged` row is committed, and
//! the answer is 201: the platform's HTTP proxy cuts a connection that is
//! silent for 10 s, so nothing after the last byte may take time that
//! grows with the artifact. The answer says where the CID is served.
//!
//! The [`importer`] then imports each staged upload into the store, oldest
//! first, and installs it: the upload's record, its completion for the
//! backend, its hold and the holding report all come with the install, so
//! the backend learns of the upload only once the CID is in the store. A
//! staged upload survives a stop; the next start imports it. Meanwhile the
//! same grant's upload again is answered 201 again, another grant's is 503
//! `busy`, and a download is 503 `filling`.
use std::collections::{HashMap, HashSet};
use std::io::{self, Read, Write as _};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use chrono::Utc;
use futures_util::StreamExt as _;
use ghostrack_artifact_cid::{Collection, valid_member_name};
use ghostrack_artifact_wire::grants::{self, Grant};
use ghostrack_artifact_wire::{Failure, Kind, parse_cid};
use ghostrack_artifact_wire::{key_bytes, key_hex};
use iroh_blobs::api::TempTag;
use iroh_blobs::api::blobs::{AddPathOptions, ImportMode};
use iroh_blobs::{BlobFormat, Hash};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt as _;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use super::Node;
use super::backing::MAX_MEMBERS;
use super::local::{Commit, Entry, Full, Replayed, Staged, blob_disk_bytes};

/// The longest a body may send nothing.
pub(crate) const BODY_IDLE: Duration = Duration::from_mins(1);
/// A staged file is synced after each this many bytes written, so the
/// last sync after the body's end flushes at most this much.
pub const STAGE_SYNC: u64 = 64 << 20;
/// The first wait before a failed import is tried again; it doubles up to
/// [`IMPORT_RETRY_MAX`].
pub const IMPORT_RETRY: Duration = Duration::from_mins(1);
const IMPORT_RETRY_MAX: Duration = Duration::from_hours(1);
/// An import's failure is logged at most this often per CID.
const IMPORT_WARN_EVERY: Duration = Duration::from_hours(1);
/// A staged blob's file in its directory.
const BLOB_FILE: &str = "blob";
/// A tar block.
const BLOCK: u64 = 512;
/// The end of an archive: two zero blocks.
const END_OVERHEAD: u64 = 2 * BLOCK;
/// A tar record, which writers may pad an archive's end to.
const RECORD: u64 = 20 * BLOCK;
/// The most entries of a collection's tar: files and directories.
const MAX_ENTRIES: usize = 2 * MAX_MEMBERS + 1;
/// The most bytes of a member's name.
const MAX_NAME: usize = 4096;
/// The most tar overhead one entry may bring.
const MAX_ENTRY_OVERHEAD: u64 = 4 * BLOCK + MAX_NAME as u64;
/// What a collection's metadata and `HashSeq` may take beyond its members.
const COLLECTION_OVERHEAD: u64 = 4 << 20;

/// When a staged file is due its next sync: after each [`STAGE_SYNC`]
/// bytes written.
#[derive(Debug, Default)]
pub struct StageSync {
    unsynced: u64,
}

impl StageSync {
    /// `bytes` more were written: whether to sync now.
    pub fn wrote(&mut self, bytes: u64) -> bool {
        self.unsynced = self.unsynced.saturating_add(bytes);
        if self.unsynced >= STAGE_SYNC {
            self.unsynced = 0;
            true
        } else {
            false
        }
    }
}

/// A staged collection's member: the file named by its index under the
/// upload's directory, its name, BLAKE3 digest (hex) and length.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct StagedMember {
    pub name: String,
    pub index: usize,
    pub digest: String,
    pub bytes: u64,
}

/// The answer to an upload.
#[derive(Debug, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Uploaded {
    pub cid: String,
    pub node: String,
    pub radiroh: Option<String>,
}

pub(crate) fn refusal(status: StatusCode, code: &str) -> Response {
    (
        status,
        Json(Failure {
            code: code.to_owned(),
        }),
    )
        .into_response()
}

/// Why an upload is refused.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    CidMismatch,
    WrongSize,
    TooLarge,
    Entry(&'static str),
    TooManyFiles,
    Full,
    Failed,
}

impl Refused {
    fn response(&self) -> Response {
        match self {
            Self::CidMismatch => refusal(StatusCode::UNPROCESSABLE_ENTITY, "cid_mismatch"),
            Self::WrongSize => refusal(StatusCode::UNPROCESSABLE_ENTITY, "wrong_size"),
            Self::TooLarge => refusal(StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
            Self::Entry(code) => refusal(StatusCode::UNPROCESSABLE_ENTITY, code),
            Self::TooManyFiles => refusal(StatusCode::UNPROCESSABLE_ENTITY, "too_many_files"),
            Self::Full => refusal(StatusCode::INSUFFICIENT_STORAGE, "insufficient_storage"),
            Self::Failed => refusal(StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
        }
    }
}

impl From<anyhow::Error> for Refused {
    fn from(error: anyhow::Error) -> Self {
        if error.downcast_ref::<Full>().is_some() {
            return Self::Full;
        }
        tracing::warn!(error = %format!("{error:#}"), "an artifact upload failed");
        Self::Failed
    }
}

/// The grant of a request, verified offline with the cached keys.
fn grant_of(node: &Node, headers: &HeaderMap) -> Result<Grant, Box<Response>> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(grants::from_authorization)
        .filter(|_| values.next().is_none())
        .ok_or_else(|| Box::new(refusal(StatusCode::UNAUTHORIZED, "grant_required")))?;
    grants::verify(value, |key_id| node.keys.get(key_id), Utc::now())
        .map_err(|error| Box::new(refusal(StatusCode::UNAUTHORIZED, error.code())))
}

/// `PUT /v1/uploads/{cid}`.
#[allow(
    clippy::too_many_lines,
    reason = "each way an upload is answered, in its order"
)]
pub async fn upload(
    State(node): State<Arc<Node>>,
    Path(cid): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let Some((kind, digest)) = parse_cid(&cid) else {
        return refusal(StatusCode::BAD_REQUEST, "invalid_cid");
    };
    let grant = match grant_of(&node, &headers) {
        Ok(grant) => grant,
        Err(response) => return *response,
    };
    let Some(artifact) = grant.artifact(&cid).cloned() else {
        return refusal(StatusCode::FORBIDDEN, "cid_not_granted");
    };
    if artifact.bytes > node.limits.max_object_bytes {
        return refusal(StatusCode::PAYLOAD_TOO_LARGE, "too_large");
    }
    let bound = match kind {
        Kind::Blob => artifact.bytes,
        Kind::Collection => tar_bound(artifact.bytes),
    };
    // A staged upload of the CID: the same grant's again is a
    // retry after a lost answer, another grant's waits for the import.
    match node.local.catalog.staged_by(&cid) {
        Ok(Some(owner)) if owner == grant.grant_id => {
            let Ok(_permit) = Arc::clone(&node.uploads).try_acquire_owned() else {
                return refusal(StatusCode::SERVICE_UNAVAILABLE, "busy");
            };
            drain(body, bound).await;
            return created(&node, &cid);
        }
        Ok(Some(_)) => return refusal(StatusCode::SERVICE_UNAVAILABLE, "busy"),
        Ok(None) => {}
        Err(error) => return Refused::from(error).response(),
    }
    // A grant brings a CID once. While the node still has it, the same
    // upload again is a retry after a lost answer and is answered again.
    let replayed = match node.local.catalog.uploaded(grant.grant_id, &cid) {
        Ok(replayed) => replayed,
        Err(error) => return Refused::from(error).response(),
    };
    if replayed {
        match node.local.is_local(&cid) {
            Ok(true) => {}
            Ok(false) => return refusal(StatusCode::CONFLICT, "grant_replayed"),
            Err(error) => return Refused::from(error).response(),
        }
    }
    let Ok(_permit) = Arc::clone(&node.uploads).try_acquire_owned() else {
        return refusal(StatusCode::SERVICE_UNAVAILABLE, "busy");
    };
    // A CID the node has: the grant's upload is recorded, the body read
    // and dropped up to its bound, never stored twice.
    match node.local.catalog.entry(&cid) {
        Ok(Some(entry)) if entry.local => {
            drain(body, bound).await;
            if replayed {
                return created(&node, &cid);
            }
            return match node.local.record_upload(&entry.cid, grant.grant_id).await {
                Ok(true) => {
                    node.queue_wake.notify_one();
                    created(&node, &cid)
                }
                // Deleted or evicted while the body was read: the retry
                // stores it.
                Ok(false) => refusal(StatusCode::SERVICE_UNAVAILABLE, "busy"),
                Err(error) if error.downcast_ref::<Replayed>().is_some() => {
                    refusal(StatusCode::CONFLICT, "grant_replayed")
                }
                Err(error) => Refused::from(error).response(),
            };
        }
        Ok(_) if replayed => return refusal(StatusCode::CONFLICT, "grant_replayed"),
        Ok(_) => {}
        Err(error) => return Refused::from(error).response(),
    }
    let staged = match kind {
        Kind::Blob => stage_blob(&node, body, artifact.bytes, digest).await,
        Kind::Collection => stage_collection(&node, body, artifact.bytes, digest).await,
    };
    let (dir, members, reservation) = match staged {
        Ok(staged) => staged,
        Err(refused) => return refused.response(),
    };
    let staged = Staged {
        cid: cid.clone(),
        kind,
        bytes: artifact.bytes,
        disk_bytes: reservation.bytes(),
        grant_id: grant.grant_id,
        members,
        staged_at: Utc::now(),
    };
    let committed = node.local.commit_staged(&staged, dir).await;
    // Only now: the row counts the room from its commit on.
    drop(reservation);
    match committed {
        Ok(Commit::Staged) => {
            node.import_wake.notify_one();
            tracing::info!(%cid, grant = %grant.grant_id, bytes = artifact.bytes, "artifact uploaded");
            created(&node, &cid)
        }
        // Another upload of the CID was staged meanwhile: this one's copy
        // is dropped and nothing is recorded.
        Ok(Commit::StagedBy(owner)) if owner == grant.grant_id => created(&node, &cid),
        Ok(Commit::StagedBy(_)) => refusal(StatusCode::SERVICE_UNAVAILABLE, "busy"),
        Ok(Commit::Recorded) => match node.local.is_local(&cid) {
            Ok(true) => created(&node, &cid),
            Ok(false) => refusal(StatusCode::CONFLICT, "grant_replayed"),
            Err(error) => Refused::from(error).response(),
        },
        Err(error) => Refused::from(error).response(),
    }
}

fn created(node: &Node, cid: &str) -> Response {
    (
        StatusCode::CREATED,
        Json(Uploaded {
            cid: cid.to_owned(),
            node: node.name.clone(),
            radiroh: node.radiroh(),
        }),
    )
        .into_response()
}

/// The most bytes a collection's tar of `bytes` may take before its
/// entries are known.
fn tar_bound(bytes: u64) -> u64 {
    bytes
        .saturating_add(MAX_ENTRY_OVERHEAD * MAX_ENTRIES as u64)
        .saturating_add(END_OVERHEAD + RECORD)
}

/// The body's next chunk; a body that sends nothing for a minute fails,
/// so a stalled client does not hold an upload slot.
async fn next_chunk(stream: &mut axum::body::BodyDataStream) -> Option<Result<Bytes, axum::Error>> {
    match tokio::time::timeout(BODY_IDLE, stream.next()).await {
        Ok(chunk) => chunk,
        Err(_) => Some(Err(axum::Error::new(io::Error::from(
            io::ErrorKind::TimedOut,
        )))),
    }
}

/// Read and drop at most `bound` bytes of the body.
async fn drain(body: Body, bound: u64) {
    let mut stream = body.into_data_stream();
    let mut read = 0_u64;
    while read <= bound {
        match next_chunk(&mut stream).await {
            Some(Ok(chunk)) => read += chunk.len() as u64,
            _ => return,
        }
    }
}

/// What staging made: its directory, a collection's members as JSON, and
/// the room it reserved.
type StagedFiles = (tempfile::TempDir, Option<String>, super::local::Reservation);

fn failed(error: impl Into<anyhow::Error>) -> Refused {
    Refused::from(error.into())
}

/// Stage a blob's body, synced as it arrives, and check its size and CID.
async fn stage_blob(
    node: &Node,
    body: Body,
    bytes: u64,
    digest: [u8; 32],
) -> Result<StagedFiles, Refused> {
    let reservation = node
        .local
        .reserve(bytes.saturating_add(blob_disk_bytes(bytes)))
        .await?;
    let staging = node.local.staging_dir()?;
    let mut file = tokio::fs::File::create(staging.path().join(BLOB_FILE))
        .await
        .map_err(failed)?;
    let mut hasher = blake3::Hasher::new();
    let mut length = 0_u64;
    let mut sync = StageSync::default();
    let mut stream = body.into_data_stream();
    while let Some(chunk) = next_chunk(&mut stream).await {
        let chunk = chunk.map_err(|_| Refused::WrongSize)?;
        length += chunk.len() as u64;
        if length > bytes {
            return Err(Refused::WrongSize);
        }
        hasher.update(&chunk);
        file.write_all(&chunk).await.map_err(failed)?;
        if sync.wrote(chunk.len() as u64) {
            file.sync_data().await.map_err(failed)?;
        }
    }
    if length != bytes {
        return Err(Refused::WrongSize);
    }
    if hasher.finalize().as_bytes() != &digest {
        return Err(Refused::CidMismatch);
    }
    file.sync_all().await.map_err(failed)?;
    drop(file);
    sync_staged(&staging).await?;
    Ok((staging, None, reservation))
}

/// Make the staging directory's entries durable.
async fn sync_staged(staging: &tempfile::TempDir) -> Result<(), Refused> {
    let path = staging.path().to_path_buf();
    tokio::task::spawn_blocking(move || std::fs::File::open(path)?.sync_all())
        .await
        .map_err(|_| Refused::Failed)?
        .map_err(failed)
}

/// A member staged from a tar: its name, staged file, digest and length.
#[derive(Debug)]
pub struct Member {
    pub name: String,
    pub path: PathBuf,
    pub digest: [u8; 32],
    pub bytes: u64,
}

/// A blocking reader over the body's chunks, counting what it read.
struct ChannelReader {
    chunks: mpsc::Receiver<Result<Bytes, io::Error>>,
    current: Bytes,
    read: u64,
    bound: u64,
}

impl Read for ChannelReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        while self.current.is_empty() {
            match self.chunks.blocking_recv() {
                Some(Ok(chunk)) => self.current = chunk,
                Some(Err(error)) => return Err(error),
                None => return Ok(0),
            }
        }
        let count = buffer.len().min(self.current.len());
        buffer[..count].copy_from_slice(&self.current[..count]);
        self.current = self.current.slice(count..);
        self.read += count as u64;
        if self.read > self.bound {
            return Err(io::Error::other("too_large"));
        }
        Ok(count)
    }
}

/// The tar overhead allowed for an entry named `name` of `size` bytes: its
/// header and the padding of its data to 512 bytes, and room for a long
/// name's or PAX extension's header.
fn entry_overhead(name: &str, size: u64) -> u64 {
    let pad = |bytes: u64| bytes.div_ceil(BLOCK) * BLOCK;
    BLOCK + (pad(size) - size) + 2 * BLOCK + pad(name.len() as u64 + 1)
}

/// Parse a collection's tar from `reader` into files under `dir`, named
/// by their index: the names never become paths. Each file is synced
/// every [`STAGE_SYNC`] bytes and at its end. Checks the entries and the
/// files' total against `bytes`. Returns the members and the tar overhead
/// their entries allow.
///
/// # Errors
/// The refusal's reason.
pub fn parse_tar(
    reader: impl Read,
    dir: &std::path::Path,
    bytes: u64,
) -> Result<(Vec<Member>, u64), Refused> {
    let mut archive = tar::Archive::new(reader);
    let mut members = Vec::new();
    let mut names = HashSet::new();
    let mut entries = 0_usize;
    let mut total = 0_u64;
    let mut allowed = END_OVERHEAD;
    let read_error = |error: io::Error| {
        if error.to_string().contains("too_large") {
            Refused::TooLarge
        } else {
            Refused::Entry("invalid_tar")
        }
    };
    for entry in archive.entries().map_err(read_error)? {
        let mut entry = entry.map_err(read_error)?;
        entries += 1;
        if entries > MAX_ENTRIES {
            return Err(Refused::TooManyFiles);
        }
        let kind = entry.header().entry_type();
        let path = entry.path_bytes().into_owned();
        if path.len() > MAX_NAME {
            return Err(Refused::Entry("invalid_name"));
        }
        let name = String::from_utf8(path).map_err(|_| Refused::Entry("invalid_name"))?;
        if kind.is_dir() {
            let name = name.strip_suffix('/').unwrap_or(&name);
            if !valid_member_name(name) {
                return Err(Refused::Entry("invalid_name"));
            }
            allowed += entry_overhead(name, 0);
            continue;
        }
        if !(kind.is_file() || kind.is_contiguous()) {
            return Err(Refused::Entry("unsupported_entry"));
        }
        if !valid_member_name(&name) {
            return Err(Refused::Entry("invalid_name"));
        }
        if members.len() >= MAX_MEMBERS {
            return Err(Refused::TooManyFiles);
        }
        if !names.insert(name.clone()) {
            return Err(Refused::Entry("duplicate_name"));
        }
        let size = entry
            .header()
            .size()
            .map_err(|_| Refused::Entry("invalid_tar"))?;
        total = total.saturating_add(size);
        if total > bytes {
            return Err(Refused::WrongSize);
        }
        allowed += entry_overhead(&name, size);
        let path = dir.join(members.len().to_string());
        let mut file = std::fs::File::create(&path).map_err(|_| Refused::Failed)?;
        let mut hasher = blake3::Hasher::new();
        let mut buffer = vec![0_u8; 64 * 1024];
        let mut length = 0_u64;
        let mut sync = StageSync::default();
        loop {
            let read = entry.read(&mut buffer).map_err(read_error)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            file.write_all(&buffer[..read])
                .map_err(|_| Refused::Failed)?;
            length += read as u64;
            if sync.wrote(read as u64) {
                file.sync_data().map_err(|_| Refused::Failed)?;
            }
        }
        if length != size {
            return Err(Refused::Entry("invalid_tar"));
        }
        file.sync_all().map_err(|_| Refused::Failed)?;
        members.push(Member {
            name,
            path,
            digest: *hasher.finalize().as_bytes(),
            bytes: size,
        });
    }
    if total != bytes {
        return Err(Refused::WrongSize);
    }
    // After the archive's end only zeros may follow, up to a tar record.
    let mut reader = archive.into_inner();
    let mut rest = [0_u8; 4096];
    let mut trailing = 0_u64;
    loop {
        let read = reader.read(&mut rest).map_err(read_error)?;
        if read == 0 {
            break;
        }
        trailing += read as u64;
        if trailing > RECORD || rest[..read].iter().any(|byte| *byte != 0) {
            return Err(Refused::TooLarge);
        }
    }
    // No name may be a directory of another: the walk never makes that, and
    // no directory tree has it. Each of a name's directories
    // is looked up, as `a.b` may sort between `a` and `a/b`.
    for member in &members {
        let name = member.name.as_str();
        if name
            .match_indices('/')
            .any(|(at, _)| names.contains(&name[..at]))
        {
            return Err(Refused::Entry("invalid_name"));
        }
    }
    Ok((members, allowed + RECORD))
}

/// Stage a collection's tar, synced as it arrives, and check it and its
/// CID, computed from its members' digests.
async fn stage_collection(
    node: &Node,
    body: Body,
    bytes: u64,
    digest: [u8; 32],
) -> Result<StagedFiles, Refused> {
    let reservation = node
        .local
        .reserve(
            bytes
                .saturating_add(blob_disk_bytes(bytes))
                .saturating_add(COLLECTION_OVERHEAD),
        )
        .await?;
    let staging = node.local.staging_dir()?;
    let (sender, chunks) = mpsc::channel(16);
    let hard_bound = tar_bound(bytes);
    let forward = tokio::spawn(async move {
        let mut stream = body.into_data_stream();
        while let Some(chunk) = next_chunk(&mut stream).await {
            let chunk = chunk.map_err(io::Error::other);
            let failed = chunk.is_err();
            if sender.send(chunk).await.is_err() || failed {
                return;
            }
        }
    });
    let dir = staging.path().to_path_buf();
    let parsed = tokio::task::spawn_blocking(move || {
        let mut reader = ChannelReader {
            chunks,
            current: Bytes::new(),
            read: 0,
            bound: hard_bound,
        };
        let members = parse_tar(&mut reader, &dir, bytes)?;
        Ok::<_, Refused>((members, reader.read))
    })
    .await
    .map_err(|_| Refused::Failed)?;
    forward.abort();
    let ((members, allowed), read) = parsed?;
    // The body by the entries it had: their headers and padding, and the
    // archive's end.
    if read > bytes.saturating_add(allowed) {
        return Err(Refused::TooLarge);
    }
    let collection = Collection::new(
        members
            .iter()
            .map(|member| (member.name.clone(), member.digest))
            .collect(),
    );
    if collection.root() != digest {
        return Err(Refused::CidMismatch);
    }
    // The import stores it in iroh-blobs' encoding: a root that differs
    // fails the upload now, never after a 201 whose import would drop it.
    let stored = iroh_root(&collection);
    #[cfg(test)]
    let stored = if node
        .iroh_encoding_differs
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        [0; 32]
    } else {
        stored
    };
    if stored != digest {
        tracing::error!(cid = %collection.cid(), "a collection's iroh-blobs root differs from its computed CID");
        return Err(Refused::Failed);
    }
    let staged: Vec<StagedMember> = members
        .iter()
        .enumerate()
        .map(|(index, member)| StagedMember {
            name: member.name.clone(),
            index,
            digest: key_hex(&member.digest),
            bytes: member.bytes,
        })
        .collect();
    let members = serde_json::to_string(&staged).map_err(failed)?;
    sync_staged(&staging).await?;
    Ok((staging, Some(members), reservation))
}

/// `collection` as iroh-blobs keeps it.
fn iroh_collection(collection: &Collection) -> iroh_blobs::format::collection::Collection {
    collection
        .members()
        .iter()
        .map(|(name, digest)| (name.clone(), Hash::from_bytes(*digest)))
        .collect()
}

/// The root iroh-blobs stores `collection` under: the hash of the
/// `HashSeq` its `store` writes, encoded in memory.
pub(super) fn iroh_root(collection: &Collection) -> [u8; 32] {
    let hash_seq = iroh_collection(collection)
        .to_blobs()
        .next_back()
        .unwrap_or_default();
    *blake3::hash(&hash_seq).as_bytes()
}

/// Why a staged upload was not installed.
#[derive(Debug)]
enum ImportError {
    /// A store or disk failure: tried again later.
    Failed(anyhow::Error),
    /// Its files do not match its CID, which the upload checked: they
    /// were corrupted, and the upload is dropped.
    Corrupt(String),
}

/// Import a file into the store, copied.
async fn add_file(node: &Node, path: PathBuf) -> Result<TempTag, ImportError> {
    node.local
        .store
        .add_path_with_opts(AddPathOptions {
            path,
            format: BlobFormat::Raw,
            mode: ImportMode::Copy,
        })
        .temp_tag()
        .await
        .map_err(|error| ImportError::Failed(anyhow::anyhow!("import: {error}")))
}

/// Import a staged upload into the store and install it: its entry, the
/// grant's record and completion, its hold, its `staged` row gone.
async fn import_staged(node: &Node, row: &Staged) -> Result<(), ImportError> {
    #[cfg(test)]
    if node
        .failing_imports
        .fetch_update(
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
            |left| left.checked_sub(1),
        )
        .is_ok()
    {
        return Err(ImportError::Failed(anyhow::anyhow!(
            "an injected store error"
        )));
    }
    let corrupt = |why: &str| ImportError::Corrupt(why.to_owned());
    let Some((kind, digest)) = parse_cid(&row.cid) else {
        return Err(corrupt("the CID does not parse"));
    };
    // What the import leaves without a tag, unless installed, is collected.
    let leftovers = node.local.leftovers();
    let dir = node.local.import_dir(&row.cid);
    let mut tags = Vec::new();
    // The blobs the import wrote, to be made durable before the install.
    let mut written = Vec::new();
    let (root, disk_bytes) = match kind {
        Kind::Blob => {
            let tag = add_file(node, dir.join(BLOB_FILE)).await?;
            if tag.hash().as_bytes() != &digest {
                return Err(corrupt("the blob's hash differs from its CID"));
            }
            written.push(tag.hash());
            (tag, blob_disk_bytes(row.bytes))
        }
        Kind::Collection => {
            let members: Vec<StagedMember> = row
                .members
                .as_deref()
                .and_then(|members| serde_json::from_str(members).ok())
                .ok_or_else(|| corrupt("the collection's member list does not parse"))?;
            let mut digests = Vec::with_capacity(members.len());
            let mut disk = 0_u64;
            for member in &members {
                let expected = key_bytes(&member.digest)
                    .ok_or_else(|| corrupt("a member's digest does not parse"))?;
                let tag = add_file(node, dir.join(member.index.to_string())).await?;
                if tag.hash().as_bytes() != &expected {
                    return Err(corrupt("a member's hash differs from its digest"));
                }
                disk = disk.saturating_add(blob_disk_bytes(member.bytes));
                digests.push((member.name.clone(), expected));
                written.push(tag.hash());
                tags.push(tag);
            }
            let collection = Collection::new(digests);
            if collection.root() != digest {
                return Err(corrupt("the collection's root differs from its CID"));
            }
            let root = iroh_collection(&collection)
                .store(&node.local.store)
                .await
                .map_err(|error| {
                    ImportError::Failed(anyhow::anyhow!("store the collection: {error}"))
                })?;
            if root.hash().as_bytes() != &digest {
                // Our encoding and iroh-blobs' disagree, which the upload
                // checked: never install it.
                return Err(corrupt(
                    "the collection's iroh-blobs root differs from its computed CID",
                ));
            }
            written.push(Hash::new(collection.meta()));
            written.push(root.hash());
            let disk = disk
                .saturating_add(collection.meta().len() as u64)
                .saturating_add(collection.hash_seq().len() as u64);
            (root, disk)
        }
    };
    // iroh-blobs never syncs what it imports, and the install removes the
    // staged copy and queues the completion: the store's files are made
    // durable first.
    node.local
        .make_durable(written)
        .await
        .map_err(ImportError::Failed)?;
    let entry = Entry {
        cid: row.cid.clone(),
        kind,
        bytes: row.bytes,
        disk_bytes,
        stored_at: Utc::now(),
        local: true,
        backing: None,
        persist_pending: node.backing.is_some(),
        backing_stored_at: None,
    };
    node.local
        .install_staged(&entry, row.grant_id, node.backing.is_some())
        .await
        .map_err(ImportError::Failed)?;
    drop((root, tags));
    leftovers.installed();
    Ok(())
}

/// A failed import's next try, and its last warning.
struct Retry {
    at: Instant,
    delay: Duration,
    warned: Option<Instant>,
}

/// The importer: one task, which imports the staged uploads
/// one at a time, oldest first. It starts on those a stop left, and is
/// woken by each upload staged. A failed import is tried again after
/// [`IMPORT_RETRY`], doubling to an hour; files that do not match their
/// CID are dropped. On a stop it finishes no import: the row stays for
/// the next start.
pub async fn importer(node: Arc<Node>, mut stopped: watch::Receiver<bool>) {
    let mut retries: HashMap<String, Retry> = HashMap::new();
    loop {
        if *stopped.borrow() {
            return;
        }
        let rows = match node.local.catalog.staged() {
            Ok(rows) => rows,
            Err(error) => {
                node.warn_hourly(
                    "staged_unreadable",
                    &format!("the staged uploads could not be read: {error:#}"),
                );
                tokio::select! {
                    () = tokio::time::sleep(node.import_retry) => {}
                    () = super::queue::until(&mut stopped) => return,
                }
                continue;
            }
        };
        let now = Instant::now();
        let present: HashSet<&str> = rows.iter().map(|row| row.cid.as_str()).collect();
        retries.retain(|cid, _| present.contains(cid.as_str()));
        let due = rows
            .iter()
            .find(|row| retries.get(&row.cid).is_none_or(|retry| retry.at <= now));
        let Some(row) = due else {
            let next = retries.values().map(|retry| retry.at).min();
            tokio::select! {
                () = node.import_wake.notified() => {}
                () = async {
                    match next {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {}
                () = super::queue::until(&mut stopped) => return,
            }
            continue;
        };
        let outcome = tokio::select! {
            outcome = import_staged(&node, row) => outcome,
            () = super::queue::until(&mut stopped) => return,
        };
        match outcome {
            Ok(()) => {
                retries.remove(&row.cid);
                node.queue_wake.notify_one();
                tracing::info!(cid = %row.cid, grant = %row.grant_id, bytes = row.bytes, "artifact imported");
            }
            Err(ImportError::Corrupt(why)) => {
                retries.remove(&row.cid);
                tracing::error!(cid = %row.cid, grant = %row.grant_id, "a staged upload is corrupt and is dropped: {why}");
                if let Err(error) = node.local.drop_staged(&row.cid).await {
                    tracing::warn!(cid = %row.cid, error = %format!("{error:#}"), "a corrupt staged upload could not be dropped");
                }
            }
            Err(ImportError::Failed(error)) => {
                let now = Instant::now();
                let retry = retries.entry(row.cid.clone()).or_insert(Retry {
                    at: now,
                    delay: Duration::ZERO,
                    warned: None,
                });
                retry.delay = if retry.delay.is_zero() {
                    node.import_retry
                } else {
                    (retry.delay * 2).min(IMPORT_RETRY_MAX)
                };
                retry.at = now + retry.delay;
                if retry
                    .warned
                    .is_none_or(|warned| now.duration_since(warned) >= IMPORT_WARN_EVERY)
                {
                    retry.warned = Some(now);
                    tracing::warn!(cid = %row.cid, error = %format!("{error:#}"), retry_in = ?retry.delay, "a staged upload could not be imported; trying again");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{STAGE_SYNC, StageSync};

    #[test]
    fn a_staged_file_is_synced_after_every_64_mib() {
        let mut sync = StageSync::default();
        assert!(!sync.wrote(STAGE_SYNC - 1));
        assert!(sync.wrote(1));
        // The count starts again after a sync.
        assert!(!sync.wrote(STAGE_SYNC / 2));
        assert!(!sync.wrote(STAGE_SYNC / 2 - 1));
        assert!(sync.wrote(1));
        // A write larger than the step syncs once.
        assert!(sync.wrote(3 * STAGE_SYNC));
        assert!(!sync.wrote(0));
        assert!(!sync.wrote(STAGE_SYNC - 1));
        assert!(sync.wrote(STAGE_SYNC));
        assert_eq!(STAGE_SYNC, 64 << 20);
    }
}
