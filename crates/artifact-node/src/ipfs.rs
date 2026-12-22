//! The IPFS index: each local entry as a `UnixFS` DAG of the `unixfs-v1-2025`
//! profile ([`ghostrack_unixfs`]), so that [`super::bitswap`] can serve its
//! blocks. A raw leaf is never copied: its row names the iroh blob and the
//! range that hold it. Interior, directory and shard nodes are kept in the
//! catalog.
//!
//! One task indexes the entries one at a time, oldest first, after their
//! install, on no answer path. It holds a reader of the entry while it
//! reads, so the entry is not evicted under it, and one of the readers'
//! permits per read of at most 1 MiB. The index's bytes count in the
//! tier's limit: they are reserved before the write and added to the
//! entry's `disk_bytes` with it. That room never comes from a held upload,
//! which may be the only copy: with none other to evict, indexing waits.
//! An entry whose content makes no `UnixFS` DAG is marked and not tried
//! again while it is local.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use futures_util::StreamExt as _;
use ghostrack_artifact_wire::{Kind, parse_cid};
use ghostrack_unixfs::{Cid, Dir, DirEntry, DirError, Directory, File, FileBuilder, leaf_cid};
use iroh_blobs::Hash;
use iroh_blobs::api::proto::{BlobStatus, ExportRangesItem};
use tokio::sync::watch;
use tokio::time::Instant;

use super::Node;
use super::local::{Entry, Evict, Full, IndexRow};

/// What each row of the index counts beyond its node's bytes.
pub const ROW_BYTES: u64 = 96;
/// The first wait before a failed index is tried again; it doubles up to
/// [`INDEX_RETRY_MAX`].
pub const INDEX_RETRY: Duration = Duration::from_mins(1);
const INDEX_RETRY_MAX: Duration = Duration::from_hours(1);
/// A failure is logged at most this often per CID.
const INDEX_WARN_EVERY: Duration = Duration::from_hours(1);

/// A collection whose names make no directory tree: two of one name, or
/// a name that is also a directory. Its content never changes, so it is
/// not tried again.
#[derive(Debug, thiserror::Error)]
#[error("the collection's names make no directory tree: {0}")]
pub struct Unindexable(pub DirError);

/// An entry's index: its root and its rows.
#[derive(Debug)]
pub struct Index {
    pub root: Cid,
    pub rows: Vec<IndexRow>,
}

impl Index {
    /// The disk the index counts: its nodes' bytes and [`ROW_BYTES`] a row.
    pub fn disk_bytes(&self) -> u64 {
        self.rows.iter().fold(0, |total, row| {
            total
                .saturating_add(row.node.as_ref().map_or(0, |node| node.len() as u64))
                .saturating_add(ROW_BYTES)
        })
    }

    fn add_file(&mut self, hash: Hash, file: &File) {
        for leaf in &file.leaves {
            self.rows.push(IndexRow {
                block: leaf.cid.to_bytes().to_vec(),
                hash: Some(hash.as_bytes().to_vec()),
                offset: Some(leaf.offset),
                length: Some(leaf.len),
                node: None,
            });
        }
        self.add_blocks(&file.blocks);
    }

    fn add_blocks(&mut self, blocks: &[ghostrack_unixfs::Block]) {
        for block in blocks {
            self.rows.push(IndexRow {
                block: block.cid.to_bytes().to_vec(),
                hash: None,
                offset: None,
                length: None,
                node: Some(block.bytes.clone()),
            });
        }
    }
}

/// Read `len` bytes at `offset` of a complete blob, verified by the store.
pub(super) async fn read_range(node: &Node, hash: Hash, offset: u64, len: u64) -> Result<Vec<u8>> {
    let mut data = Vec::with_capacity(usize::try_from(len).unwrap_or_default());
    let mut items = node
        .local
        .store
        .blobs()
        .export_ranges(hash, offset..offset + len)
        .stream();
    while let Some(item) = items.next().await {
        match item {
            ExportRangesItem::Size(_) => {}
            ExportRangesItem::Data(leaf) => {
                if leaf.offset != offset + data.len() as u64 {
                    bail!("a read of {hash} skipped bytes at {}", leaf.offset);
                }
                data.extend_from_slice(&leaf.data);
            }
            ExportRangesItem::Error(error) => bail!("read {hash}: {error}"),
        }
    }
    if data.len() as u64 != len {
        bail!(
            "a read of {hash} at {offset} gave {} bytes of {len}",
            data.len()
        );
    }
    Ok(data)
}

/// The `UnixFS` file of a complete blob, read a chunk at a time, each read
/// under one of the readers' permits.
async fn file_of(node: &Node, hash: Hash) -> Result<File> {
    let size = if hash == Hash::EMPTY {
        0
    } else {
        match node.local.store.blobs().status(hash).await {
            Ok(BlobStatus::Complete { size }) => size,
            Ok(_) => bail!("{hash} is not complete in the store"),
            Err(error) => bail!("the status of {hash}: {error}"),
        }
    };
    let mut builder = FileBuilder::new();
    let mut offset = 0;
    while offset < size {
        let len = (size - offset).min(ghostrack_unixfs::CHUNK);
        let permit = node
            .readers
            .acquire()
            .await
            .context("the readers' permits are closed")?;
        let data = read_range(node, hash, offset, len).await?;
        drop(permit);
        builder.push_leaf(leaf_cid(&data), len);
        offset += len;
    }
    Ok(builder.finish())
}

/// A directory level of a collection: its files and subdirectories.
#[derive(Default)]
struct Tree {
    files: Vec<DirEntry>,
    dirs: BTreeMap<String, Tree>,
}

impl Tree {
    fn insert(&mut self, path: &str, entry: (Cid, u64)) {
        match path.split_once('/') {
            Some((dir, rest)) => self
                .dirs
                .entry(dir.to_owned())
                .or_default()
                .insert(rest, entry),
            None => self.files.push((path.to_owned(), entry.0, entry.1)),
        }
    }

    /// Build bottom-up: each subdirectory is an entry of its parent.
    fn build(self, index: &mut Index) -> Result<Dir> {
        let mut entries = self.files;
        for (name, tree) in self.dirs {
            let dir = tree.build(index)?;
            entries.push((name, dir.root, dir.cumulative));
        }
        let dir = Directory::build(entries).map_err(Unindexable)?;
        index.add_blocks(&dir.blocks);
        Ok(dir)
    }
}

/// The index of a local entry, read from the store.
///
/// # Errors
/// A store failure or a short read; a collection whose members are not in
/// the store, or [`Unindexable`].
pub async fn index_of(node: &Node, entry: &Entry) -> Result<Index> {
    let (kind, digest) = parse_cid(&entry.cid).context("the CID does not parse")?;
    let hash = Hash::from_bytes(digest);
    match kind {
        Kind::Blob => {
            let file = file_of(node, hash).await?;
            let mut index = Index {
                root: file.root,
                rows: Vec::new(),
            };
            index.add_file(hash, &file);
            Ok(index)
        }
        Kind::Collection => {
            let members = super::fill::members(&node.local, hash)
                .await
                .context("the collection's members are not in the store")?;
            let mut index = Index {
                root: leaf_cid(&[]),
                rows: Vec::new(),
            };
            let mut tree = Tree::default();
            for (name, member) in members {
                let file = file_of(node, member).await?;
                index.add_file(member, &file);
                tree.insert(&name, (file.root, file.cumulative));
            }
            index.root = tree.build(&mut index)?.root;
            Ok(index)
        }
    }
}

/// What indexing an entry did.
#[derive(Debug, PartialEq, Eq)]
pub enum Indexed {
    /// The index is written, with its root.
    Written(Cid),
    /// The entry is no longer local, or is indexed already: nothing was
    /// written.
    Gone,
    /// The entry's content makes no `UnixFS` DAG: it is marked so.
    Unindexable(DirError),
}

/// Index one local entry and write it in one transaction, its room
/// reserved first from unheld entries only.
///
/// # Errors
/// A store or database failure, a short read, or no room ([`Full`]).
pub async fn index(node: &Node, entry: &Entry) -> Result<Indexed> {
    // The entry is not evicted or deleted while this reader lasts.
    let Some(guard) = node.local.read(&entry.cid).await? else {
        return Ok(Indexed::Gone);
    };
    let index = match index_of(node, entry).await {
        Ok(index) => index,
        Err(error) => {
            let Some(Unindexable(reason)) = error.downcast_ref::<Unindexable>() else {
                return Err(error);
            };
            return Ok(if node.local.catalog.mark_unindexable(&entry.cid)? {
                Indexed::Unindexable(reason.clone())
            } else {
                Indexed::Gone
            });
        }
    };
    let bytes = index.disk_bytes();
    // Never a held upload's room: it may be the only copy.
    let reservation = node.local.reserve_evicting(bytes, Evict::Unheld).await?;
    let root = index.root;
    let written = node.local.catalog.write_index(
        &entry.cid,
        &root.to_bytes(),
        &root.to_string(),
        &index.rows,
        bytes,
    )?;
    drop(reservation);
    drop(guard);
    Ok(if written {
        Indexed::Written(root)
    } else {
        Indexed::Gone
    })
}

/// A failed index's next try, and its last warning.
struct Retry {
    at: Instant,
    delay: Duration,
    warned: Option<Instant>,
}

/// The indexer: one task, started when the node has `[ipfs]`. It indexes
/// the local entries without an index one at a time, oldest first, starts
/// on what a stop left, and is woken by each install. A failure is tried
/// again after [`INDEX_RETRY`], doubling to an hour, with a warning at
/// most hourly per CID. No room ([`Full`]) is the tier's, not the entry's:
/// nothing more is read until that entry's retry, and it is logged as
/// information. An unindexable entry is warned of once and marked. On a
/// stop it writes nothing for the entry in progress.
pub async fn indexer(node: Arc<Node>, mut stopped: watch::Receiver<bool>) {
    let mut retries: HashMap<String, Retry> = HashMap::new();
    // After no room, until when nothing is read: each try reads an entry.
    let mut paused: Option<Instant> = None;
    loop {
        if *stopped.borrow() {
            return;
        }
        // Forget the retries of entries no longer waiting, then pick the
        // oldest that is due: at most every retried entry comes before it.
        retries.retain(|cid, _| node.local.catalog.needs_index(cid).unwrap_or(true));
        let now = Instant::now();
        let candidates = match node.local.catalog.unindexed(retries.len() + 1) {
            Ok(candidates) => candidates,
            Err(error) => {
                node.warn_hourly(
                    "unindexed_unreadable",
                    &format!("the entries to index could not be read: {error:#}"),
                );
                tokio::select! {
                    () = tokio::time::sleep(node.index_retry) => {}
                    () = super::queue::until(&mut stopped) => return,
                }
                continue;
            }
        };
        paused = paused.filter(|until| *until > now);
        let due = candidates.iter().find(|entry| {
            paused.is_none() && retries.get(&entry.cid).is_none_or(|retry| retry.at <= now)
        });
        let Some(entry) = due else {
            let next = paused.or_else(|| retries.values().map(|retry| retry.at).min());
            tokio::select! {
                () = node.local.index_wake.notified() => {}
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
            outcome = index(&node, entry) => outcome,
            () = super::queue::until(&mut stopped) => return,
        };
        match outcome {
            Ok(Indexed::Written(root)) => {
                retries.remove(&entry.cid);
                node.queue_wake.notify_one();
                node.provide_wake.notify_one();
                tracing::info!(cid = %entry.cid, ipfs_cid = %root, "artifact indexed for IPFS");
            }
            Ok(Indexed::Gone) => {
                retries.remove(&entry.cid);
            }
            Ok(Indexed::Unindexable(reason)) => {
                retries.remove(&entry.cid);
                tracing::warn!(cid = %entry.cid, %reason, "an artifact's names make no directory tree: it has no IPFS index");
            }
            Err(error) => {
                let full = error.downcast_ref::<Full>().is_some();
                let now = Instant::now();
                let retry = retries.entry(entry.cid.clone()).or_insert(Retry {
                    at: now,
                    delay: Duration::ZERO,
                    warned: None,
                });
                retry.delay = if retry.delay.is_zero() {
                    node.index_retry
                } else {
                    (retry.delay * 2).min(INDEX_RETRY_MAX)
                };
                retry.at = now + retry.delay;
                if full {
                    paused = Some(retry.at);
                }
                if retry
                    .warned
                    .is_none_or(|warned| now.duration_since(warned) >= INDEX_WARN_EVERY)
                {
                    retry.warned = Some(now);
                    if full {
                        tracing::info!(cid = %entry.cid, retry_in = ?retry.delay, "no room for an artifact's IPFS index without evicting a held upload; indexing waits");
                    } else {
                        tracing::warn!(cid = %entry.cid, error = %format!("{error:#}"), retry_in = ?retry.delay, "an artifact could not be indexed for IPFS; trying again");
                    }
                }
            }
        }
    }
}
