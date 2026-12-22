//! The local tier: an iroh-blobs `FsStore` under `root/store`, where each
//! retained CID is kept by the tag `ghostrack/<cid>` (on the `HashSeq` root
//! for a collection), and a `SQLite` catalog `root/catalog.sqlite` of the
//! entries, the uploads taken under each grant, the uploads staged under
//! `root/imports/<cid>` for the importer and the queue of
//! backend reports.
//!
//! The tier holds at most `[local] limit_bytes`: the entries' content and
//! outboards, what staged uploads hold until they are imported, plus what
//! uploads and fills reserve while they stage. Room is
//! made by evicting the oldest entries by `stored_at`, never one that is
//! still to be persisted to the backing store or that a reader holds open.
//! An upload is held for [`HOLD`] until another node or a backing store has
//! a copy: held entries are evicted only after every unheld
//! one, oldest first, and never for a fill ([`Evict::Unheld`]). Room that
//! evicting every entry it may take would not make is refused at once,
//! with nothing evicted.
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{Context as _, Result};
use chrono::{DateTime, TimeZone as _, Utc};
use futures_util::StreamExt as _;
use iroh_blobs::api::TempTag;
use iroh_blobs::store::fs::FsStore;
use iroh_blobs::store::fs::options::{Options, PathOptions};
use iroh_blobs::store::{GcConfig, ProtectOutcome};
use iroh_blobs::{BlobFormat, Hash, HashAndFormat};
use rusqlite::{Connection, OptionalExtension as _, params};
use uuid::Uuid;

use ghostrack_artifact_wire::{Kind, parse_cid};

/// How long an upload is held at most while no second copy exists.
pub const HOLD: chrono::TimeDelta = chrono::TimeDelta::days(7);
/// The catalog's schema version (`PRAGMA user_version`): 1 had
/// none; 2 adds `entries.held_until`; 3 adds `staged`; 4 adds
/// `entries.ipfs_cid` and `ipfs_blocks`.
pub const CATALOG_VERSION: i64 = 4;

/// The prefix of the tags that keep entries.
pub const TAG_PREFIX: &[u8] = b"ghostrack/";
/// iroh's chunk group: an outboard holds 64 bytes per 16 KiB.
const CHUNK_GROUP: u64 = 16 * 1024;

/// The bytes of a blob's BAO outboard as the node counts it.
pub fn outboard_bytes(bytes: u64) -> u64 {
    bytes.div_ceil(CHUNK_GROUP) * 64
}

/// The disk a blob of `bytes` takes: its content and outboard.
pub fn blob_disk_bytes(bytes: u64) -> u64 {
    bytes.saturating_add(outboard_bytes(bytes))
}

/// The tag name of a CID.
pub fn tag(cid: &str) -> Vec<u8> {
    [TAG_PREFIX, cid.as_bytes()].concat()
}

/// What a CID's tag points at.
pub fn hash_and_format(cid: &str) -> Option<HashAndFormat> {
    let (kind, digest) = parse_cid(cid)?;
    let hash = Hash::from_bytes(digest);
    Some(match kind {
        Kind::Blob => HashAndFormat::raw(hash),
        Kind::Collection => HashAndFormat::hash_seq(hash),
    })
}

/// The state of an entry's copy in the backing store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackingState {
    Writing,
    Live,
    Deleting,
}

impl BackingState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Writing => "writing",
            Self::Live => "live",
            Self::Deleting => "deleting",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "writing" => Some(Self::Writing),
            "live" => Some(Self::Live),
            "deleting" => Some(Self::Deleting),
            _ => None,
        }
    }
}

/// One catalog entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub cid: String,
    pub kind: Kind,
    pub bytes: u64,
    pub disk_bytes: u64,
    pub stored_at: DateTime<Utc>,
    pub local: bool,
    pub backing: Option<BackingState>,
    /// Not yet in the backing store: never evicted meanwhile.
    pub persist_pending: bool,
    /// When the backing copy was stored, which orders backing releases.
    pub backing_stored_at: Option<DateTime<Utc>>,
}

/// A step for the backend, in the order it was queued.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Job {
    /// `POST /uploads/complete`.
    Complete { grant_id: Uuid, cid: String },
    /// A local holding added, in `POST /holdings`.
    Added {
        cid: String,
        stored_at: DateTime<Utc>,
    },
    /// A local holding removed, in `POST /holdings`.
    Removed { cid: String },
    /// Retain, write and store the CID in the backing store.
    Persist { cid: String },
    /// Release the CID's backing copy, deleting it when it was the last.
    Release { cid: String },
    /// Finish the delete of a copy the store's orphans listed.
    Orphan { cid: String, bytes: u64 },
    /// A published CID synced, in `POST /sync/done`.
    Synced { cid: String },
    /// A published CID the sync passed over, in `POST /sync/done`.
    SyncSkipped { cid: String },
    /// Delete a CID released everywhere from both tiers.
    Delete { cid: String },
    /// A local entry's `UnixFS` root, in `POST /ipfs`.
    Indexed { cid: String, ipfs_cid: String },
}

/// A queued job and its row.
#[derive(Clone, Debug)]
pub struct Queued {
    pub id: i64,
    pub job: Job,
    pub attempts: u32,
}

/// The tier has no room: nothing more can be evicted.
#[derive(Debug, thiserror::Error)]
#[error("the local tier has no room for {0} bytes")]
pub struct Full(pub u64);

/// The entries a reservation may evict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Evict {
    /// Unheld ones first, then held ones (an upload or a read).
    Any,
    /// Never a held one (a sync).
    Unheld,
}

/// The grant already brought this CID.
#[derive(Debug, thiserror::Error)]
#[error("the grant already uploaded this CID")]
pub struct Replayed;

/// What a delete of a local entry did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deletion {
    /// The entry is gone.
    Deleted,
    /// A reader has it open: try again later.
    Read,
    /// A grant brought it again: it stays.
    Published,
}

/// An upload staged for the importer: its body checked and on
/// disk under `root/imports/<cid>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Staged {
    pub cid: String,
    pub kind: Kind,
    pub bytes: u64,
    /// What the upload reserved, counted until the import is installed.
    pub disk_bytes: u64,
    pub grant_id: Uuid,
    /// A collection's members as JSON; none for a blob.
    pub members: Option<String>,
    pub staged_at: DateTime<Utc>,
}

/// Remove a directory [`Local::unstage_dir`] moved aside, off the async
/// worker.
async fn remove_trash(trash: Option<PathBuf>) {
    let Some(trash) = trash else { return };
    let _ = tokio::task::spawn_blocking(move || {
        if let Err(error) = std::fs::remove_dir_all(&trash) {
            tracing::warn!(path = %trash.display(), %error, "a staged upload's directory could not be removed");
        }
    })
    .await;
}

/// What committing a staged upload did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Commit {
    /// The upload is staged: its row is in, its files under `imports`.
    Staged,
    /// Another upload of the CID is staged already, by this grant: nothing
    /// was recorded and the copy is dropped.
    StagedBy(Uuid),
    /// The grant's upload of the CID is recorded already.
    Recorded,
}

fn millis(at: DateTime<Utc>) -> i64 {
    at.timestamp_millis()
}

fn from_millis(at: i64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(at).single().unwrap_or_default()
}

fn clamp(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

fn unsigned(value: i64) -> u64 {
    u64::try_from(value).unwrap_or_default()
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS entries (
    cid TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    disk_bytes INTEGER NOT NULL,
    stored_at INTEGER NOT NULL,
    local INTEGER NOT NULL,
    backing_state TEXT,
    persist_pending INTEGER NOT NULL,
    backing_stored_at INTEGER
);
CREATE INDEX IF NOT EXISTS entries_local ON entries (stored_at) WHERE local = 1;
CREATE TABLE IF NOT EXISTS uploads (
    grant_id TEXT NOT NULL,
    cid TEXT NOT NULL,
    at INTEGER NOT NULL,
    PRIMARY KEY (grant_id, cid)
);
CREATE TABLE IF NOT EXISTS queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    cid TEXT NOT NULL,
    detail TEXT,
    not_before INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0
);
";

/// Version 3's table: an upload whose body is checked and on disk under
/// `root/imports/<cid>`, for the importer. `members` is a collection's
/// JSON list of its members; `disk_bytes` is what the upload reserved.
const STAGED: &str = "
CREATE TABLE IF NOT EXISTS staged (
    cid TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    disk_bytes INTEGER NOT NULL,
    grant_id TEXT NOT NULL,
    members TEXT,
    staged_at INTEGER NOT NULL
);
";

/// Version 4's: each local entry's `UnixFS` root once indexed,
/// or `ipfs_unindexable` when its content makes no `UnixFS` DAG, and the
/// blocks of its DAG. `block` is a block's binary CID and `cid` the
/// entry's: the same block may be several entries'. A raw leaf is `length`
/// bytes at `offset` of the iroh blob `hash` (the blob, or a collection's
/// member); any other block is its bytes, `node`. The queue's index by CID
/// keeps an index report's look for its CID's earlier jobs cheap.
const IPFS: &str = "
ALTER TABLE entries ADD COLUMN ipfs_cid BLOB;
ALTER TABLE entries ADD COLUMN ipfs_unindexable INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS entries_unindexed ON entries (stored_at)
    WHERE local = 1 AND ipfs_cid IS NULL AND ipfs_unindexable = 0;
CREATE TABLE IF NOT EXISTS ipfs_blocks (
    block BLOB NOT NULL,
    cid TEXT NOT NULL,
    hash BLOB,
    offset INTEGER,
    length INTEGER,
    node BLOB,
    PRIMARY KEY (block, cid)
);
CREATE INDEX IF NOT EXISTS ipfs_blocks_cid ON ipfs_blocks (cid);
CREATE INDEX IF NOT EXISTS queue_cid ON queue (cid);
";

/// Make the catalog's schema [`CATALOG_VERSION`]: a new file, or one of
/// version 1 (which has no version), 2 or 3, is brought up in one transaction,
/// its rows kept.
fn migrate(connection: &Connection) -> Result<()> {
    let version: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    anyhow::ensure!(
        version <= CATALOG_VERSION,
        "the catalog is of a newer node (schema version {version})"
    );
    if version == CATALOG_VERSION {
        return Ok(());
    }
    let held = if version < 2 {
        format!("{SCHEMA}\nALTER TABLE entries ADD COLUMN held_until INTEGER;")
    } else {
        String::new()
    };
    connection.execute_batch(&format!(
        "BEGIN IMMEDIATE;
         {held}
         {STAGED}
         {IPFS}
         PRAGMA user_version = {CATALOG_VERSION};
         COMMIT;"
    ))?;
    Ok(())
}

/// The catalog: entries, uploads and the queue, in one `SQLite` file.
pub struct Catalog {
    connection: Mutex<Connection>,
}

fn entry_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<Entry> {
    let kind: String = row.get(1)?;
    let backing: Option<String> = row.get(6)?;
    Ok(Entry {
        cid: row.get(0)?,
        kind: Kind::parse(&kind).unwrap_or(Kind::Blob),
        bytes: unsigned(row.get(2)?),
        disk_bytes: unsigned(row.get(3)?),
        stored_at: from_millis(row.get(4)?),
        local: row.get(5)?,
        backing: backing.as_deref().and_then(BackingState::parse),
        persist_pending: row.get(7)?,
        backing_stored_at: row.get::<_, Option<i64>>(8)?.map(from_millis),
    })
}

const ENTRY_COLUMNS: &str = "cid, kind, bytes, disk_bytes, stored_at, local, backing_state, persist_pending, backing_stored_at";

/// A job's row: its kind, CID and detail.
fn row_of(job: &Job) -> (&'static str, &str, Option<String>) {
    match job {
        Job::Complete { grant_id, cid } => ("complete", cid, Some(grant_id.to_string())),
        Job::Added { cid, stored_at } => ("added", cid, Some(millis(*stored_at).to_string())),
        Job::Removed { cid } => ("removed", cid, None),
        Job::Persist { cid } => ("persist", cid, None),
        Job::Release { cid } => ("release", cid, None),
        Job::Orphan { cid, bytes } => ("orphan", cid, Some(bytes.to_string())),
        Job::Synced { cid } => ("synced", cid, None),
        Job::SyncSkipped { cid } => ("sync_skipped", cid, None),
        Job::Delete { cid } => ("delete", cid, None),
        Job::Indexed { cid, ipfs_cid } => ("indexed", cid, Some(ipfs_cid.clone())),
    }
}

fn enqueue(connection: &Connection, job: &Job) -> rusqlite::Result<()> {
    let (kind, cid, detail) = row_of(job);
    connection.execute(
        "INSERT INTO queue (kind, cid, detail) VALUES (?1, ?2, ?3)",
        params![kind, cid, detail],
    )?;
    Ok(())
}

/// Record a grant's upload of the CID once, with its completion.
fn record_grant(connection: &Connection, grant_id: Uuid, cid: &str) -> Result<()> {
    if !record_grant_once(connection, grant_id, cid)? {
        return Err(Replayed.into());
    }
    Ok(())
}

/// Record a grant's upload of the CID with its completion, unless it is
/// recorded already (`false`).
fn record_grant_once(connection: &Connection, grant_id: Uuid, cid: &str) -> Result<bool> {
    let inserted = connection.execute(
        "INSERT INTO uploads (grant_id, cid, at) VALUES (?1, ?2, ?3)
         ON CONFLICT DO NOTHING",
        params![grant_id.to_string(), cid, millis(Utc::now())],
    )?;
    if inserted == 0 {
        return Ok(false);
    }
    enqueue(
        connection,
        &Job::Complete {
            grant_id,
            cid: cid.to_owned(),
        },
    )?;
    Ok(true)
}

/// An upload is held until a second copy exists, or for [`HOLD`].
fn hold(connection: &Connection, cid: &str) -> rusqlite::Result<()> {
    connection.execute(
        "UPDATE entries SET held_until = MAX(COALESCE(held_until, 0), ?2)
          WHERE cid = ?1 AND local = 1",
        params![cid, millis(Utc::now() + HOLD)],
    )?;
    Ok(())
}

fn job_of(kind: &str, cid: String, detail: Option<String>) -> Option<Job> {
    Some(match kind {
        "complete" => Job::Complete {
            grant_id: detail?.parse().ok()?,
            cid,
        },
        "added" => Job::Added {
            cid,
            stored_at: from_millis(detail?.parse().ok()?),
        },
        "removed" => Job::Removed { cid },
        "persist" => Job::Persist { cid },
        "release" => Job::Release { cid },
        "orphan" => Job::Orphan {
            cid,
            bytes: detail?.parse().ok()?,
        },
        "synced" => Job::Synced { cid },
        "sync_skipped" => Job::SyncSkipped { cid },
        "delete" => Job::Delete { cid },
        "indexed" => Job::Indexed {
            cid,
            ipfs_cid: detail?,
        },
        _ => return None,
    })
}

impl Catalog {
    /// # Errors
    /// The file cannot be opened or its schema made.
    pub fn open(path: &Path) -> Result<Self> {
        let connection = Connection::open(path)
            .with_context(|| format!("open the catalog {}", path.display()))?;
        // Temporary tables and sorts stay in memory, off the disk.
        connection.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA temp_store = MEMORY;",
        )?;
        migrate(&connection)?;
        Ok(Self {
            connection: Mutex::new(connection),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// # Errors
    /// A database failure.
    pub fn entry(&self, cid: &str) -> Result<Option<Entry>> {
        Ok(self
            .lock()
            .query_row(
                &format!("SELECT {ENTRY_COLUMNS} FROM entries WHERE cid = ?1"),
                [cid],
                entry_of,
            )
            .optional()?)
    }

    /// Every entry.
    ///
    /// # Errors
    /// A database failure.
    pub fn entries(&self) -> Result<Vec<Entry>> {
        let connection = self.lock();
        let mut statement =
            connection.prepare(&format!("SELECT {ENTRY_COLUMNS} FROM entries ORDER BY cid"))?;
        let rows = statement.query_map([], entry_of)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// The disk the local entries take, and the staged uploads until they
    /// are imported.
    ///
    /// # Errors
    /// A database failure.
    pub fn local_bytes(&self) -> Result<u64> {
        let total: i64 = self.lock().query_row(
            "SELECT (SELECT COALESCE(SUM(disk_bytes), 0) FROM entries WHERE local = 1)
                  + (SELECT COALESCE(SUM(disk_bytes), 0) FROM staged)",
            [],
            |row| row.get(0),
        )?;
        Ok(unsigned(total))
    }

    /// The content this node keeps in the backing store: its live and
    /// writing copies.
    ///
    /// # Errors
    /// A database failure.
    pub fn backing_bytes(&self) -> Result<u64> {
        let total: i64 = self.lock().query_row(
            "SELECT COALESCE(SUM(bytes), 0) FROM entries
              WHERE backing_state IN ('writing', 'live')",
            [],
            |row| row.get(0),
        )?;
        Ok(unsigned(total))
    }

    /// The local entries `evict` may take, in eviction order: the unheld
    /// oldest first by `stored_at`, then the held ones the same way. A hold
    /// that has expired counts as none.
    fn oldest_local(&self, evict: Evict) -> Result<Vec<Entry>> {
        let connection = self.lock();
        let mut statement = connection.prepare(&format!(
            "SELECT {ENTRY_COLUMNS} FROM entries
              WHERE local = 1 AND (?2 OR COALESCE(held_until, 0) <= ?1)
              ORDER BY COALESCE(held_until, 0) > ?1, stored_at, cid"
        ))?;
        let rows =
            statement.query_map(params![millis(Utc::now()), evict == Evict::Any], entry_of)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Up to `limit` local entries still held, longest held first.
    ///
    /// # Errors
    /// A database failure.
    pub fn held(&self, limit: usize) -> Result<Vec<String>> {
        let connection = self.lock();
        let mut statement = connection.prepare(
            "SELECT cid FROM entries WHERE local = 1 AND held_until > ?1
              ORDER BY stored_at, cid LIMIT ?2",
        )?;
        let rows = statement.query_map(
            params![millis(Utc::now()), i64::try_from(limit).unwrap_or(i64::MAX)],
            |row| row.get(0),
        )?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// When the entry's hold ends, if it has one.
    ///
    /// # Errors
    /// A database failure.
    pub fn held_until(&self, cid: &str) -> Result<Option<DateTime<Utc>>> {
        Ok(self
            .lock()
            .query_row(
                "SELECT held_until FROM entries WHERE cid = ?1",
                [cid],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()?
            .flatten()
            .map(from_millis))
    }

    /// Set or clear the entry's hold.
    ///
    /// # Errors
    /// A database failure.
    pub fn set_held_until(&self, cid: &str, until: Option<DateTime<Utc>>) -> Result<()> {
        self.lock().execute(
            "UPDATE entries SET held_until = ?2 WHERE cid = ?1",
            params![cid, until.map(millis)],
        )?;
        Ok(())
    }

    /// The content of the local entries still to be persisted.
    ///
    /// # Errors
    /// A database failure.
    pub fn unpersisted_bytes(&self) -> Result<u64> {
        let total: i64 = self.lock().query_row(
            "SELECT COALESCE(SUM(disk_bytes), 0) FROM entries
              WHERE local = 1 AND persist_pending = 1",
            [],
            |row| row.get(0),
        )?;
        Ok(unsigned(total))
    }

    /// The live backing copies oldest first by when they were stored,
    /// without `except`.
    ///
    /// # Errors
    /// A database failure.
    pub fn oldest_backing(&self, except: &str) -> Result<Vec<Entry>> {
        let connection = self.lock();
        let mut statement = connection.prepare(&format!(
            "SELECT {ENTRY_COLUMNS} FROM entries
              WHERE backing_state = 'live' AND cid <> ?1
              ORDER BY COALESCE(backing_stored_at, stored_at), cid"
        ))?;
        let rows = statement.query_map([except], entry_of)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Whether the grant's upload of the CID is recorded (imported). A
    /// staged one is [`Catalog::staged_by`]'s.
    ///
    /// # Errors
    /// A database failure.
    pub fn uploaded(&self, grant_id: Uuid, cid: &str) -> Result<bool> {
        self.recorded(grant_id, cid)
    }

    /// Whether the grant's upload of the CID is recorded (imported).
    fn recorded(&self, grant_id: Uuid, cid: &str) -> Result<bool> {
        Ok(self
            .lock()
            .query_row(
                "SELECT 1 FROM uploads WHERE grant_id = ?1 AND cid = ?2",
                params![grant_id.to_string(), cid],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// The grant whose upload of the CID is staged, if one is.
    ///
    /// # Errors
    /// A database failure.
    pub fn staged_by(&self, cid: &str) -> Result<Option<Uuid>> {
        let grant: Option<String> = self
            .lock()
            .query_row("SELECT grant_id FROM staged WHERE cid = ?1", [cid], |row| {
                row.get(0)
            })
            .optional()?;
        Ok(grant.and_then(|grant| grant.parse().ok()))
    }

    /// The staged uploads, oldest first.
    ///
    /// # Errors
    /// A database failure.
    pub fn staged(&self) -> Result<Vec<Staged>> {
        let connection = self.lock();
        let mut statement = connection.prepare(
            "SELECT cid, kind, bytes, disk_bytes, grant_id, members, staged_at FROM staged
              ORDER BY staged_at, cid",
        )?;
        let rows = statement.query_map([], |row| {
            let kind: String = row.get(1)?;
            let grant: String = row.get(4)?;
            Ok(Staged {
                cid: row.get(0)?,
                kind: Kind::parse(&kind).unwrap_or(Kind::Blob),
                bytes: unsigned(row.get(2)?),
                disk_bytes: unsigned(row.get(3)?),
                grant_id: grant.parse().unwrap_or_default(),
                members: row.get(5)?,
                staged_at: from_millis(row.get(6)?),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn insert_staged(&self, staged: &Staged) -> Result<()> {
        self.lock().execute(
            "INSERT INTO staged (cid, kind, bytes, disk_bytes, grant_id, members, staged_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                staged.cid,
                staged.kind.as_str(),
                clamp(staged.bytes),
                clamp(staged.disk_bytes),
                staged.grant_id.to_string(),
                staged.members,
                millis(staged.staged_at),
            ],
        )?;
        Ok(())
    }

    fn delete_staged(&self, cid: &str) -> Result<()> {
        self.lock()
            .execute("DELETE FROM staged WHERE cid = ?1", [cid])?;
        Ok(())
    }

    /// Record a local entry (new, or made local again) with its jobs, in
    /// one transaction: the grant's upload once, its completion, the
    /// holding and, with a backing store, the persist step, in that order.
    ///
    /// # Errors
    /// [`Replayed`] when the grant brought the CID before, or a database
    /// failure.
    pub fn install(&self, entry: &Entry, grant: Option<Uuid>, persist: bool) -> Result<()> {
        self.install_from(entry, grant, persist, false)
    }

    /// [`Catalog::install`] of an imported staged upload: its
    /// `staged` row goes in the same transaction, and a grant that
    /// recorded the CID already is no replay.
    fn install_from(
        &self,
        entry: &Entry,
        grant: Option<Uuid>,
        persist: bool,
        staged: bool,
    ) -> Result<()> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        if let Some(grant_id) = grant {
            if staged {
                record_grant_once(&tx, grant_id, &entry.cid)?;
            } else {
                record_grant(&tx, grant_id, &entry.cid)?;
            }
        }
        if staged {
            tx.execute("DELETE FROM staged WHERE cid = ?1", [&entry.cid])?;
        }
        let existing: Option<(Option<String>, bool)> = tx
            .query_row(
                "SELECT backing_state, local FROM entries WHERE cid = ?1",
                [&entry.cid],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let already_local = existing.as_ref().is_some_and(|(_, local)| *local);
        let backed = existing
            .as_ref()
            .and_then(|(state, _)| state.as_deref().and_then(BackingState::parse))
            == Some(BackingState::Live);
        let pending = persist && !backed;
        if !already_local {
            tx.execute(
                "INSERT INTO entries (cid, kind, bytes, disk_bytes, stored_at, local, persist_pending)
                 VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)
                 ON CONFLICT (cid) DO UPDATE SET local = 1, stored_at = excluded.stored_at,
                     disk_bytes = excluded.disk_bytes,
                     persist_pending = entries.persist_pending OR excluded.persist_pending",
                params![
                    entry.cid,
                    entry.kind.as_str(),
                    clamp(entry.bytes),
                    clamp(entry.disk_bytes),
                    millis(entry.stored_at),
                    pending
                ],
            )?;
            enqueue(
                &tx,
                &Job::Added {
                    cid: entry.cid.clone(),
                    stored_at: entry.stored_at,
                },
            )?;
            if pending {
                enqueue(
                    &tx,
                    &Job::Persist {
                        cid: entry.cid.clone(),
                    },
                )?;
            }
        }
        if grant.is_some() {
            hold(&tx, &entry.cid)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Record a grant's upload of a CID that is local, with its completion
    /// and its hold; nothing when the entry is no longer local (`false`).
    ///
    /// # Errors
    /// [`Replayed`] when the grant brought the CID before, or a database
    /// failure.
    pub fn record_upload(&self, cid: &str, grant_id: Uuid) -> Result<bool> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        let local: bool = tx
            .query_row("SELECT local FROM entries WHERE cid = ?1", [cid], |row| {
                row.get(0)
            })
            .optional()?
            .unwrap_or(false);
        if !local {
            return Ok(false);
        }
        record_grant(&tx, grant_id, cid)?;
        hold(&tx, cid)?;
        tx.commit()?;
        Ok(true)
    }

    /// Persist a local entry again whose backing copy went while a grant
    /// brought it anew.
    ///
    /// # Errors
    /// A database failure.
    pub fn persist_again(&self, cid: &str) -> Result<()> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        let changed = tx.execute(
            "UPDATE entries SET persist_pending = 1
              WHERE cid = ?1 AND local = 1 AND backing_state IS NULL AND persist_pending = 0",
            [cid],
        )?;
        if changed > 0 {
            enqueue(
                &tx,
                &Job::Persist {
                    cid: cid.to_owned(),
                },
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// The entry is no longer local: its row goes when it has no backing
    /// copy either, and the holding's removal is queued.
    fn unlocal(&self, cid: &str) -> Result<()> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        let changed = tx.execute(
            "UPDATE entries SET local = 0, held_until = NULL WHERE cid = ?1 AND local = 1",
            [cid],
        )?;
        // Its IPFS index goes with it.
        tx.execute("DELETE FROM ipfs_blocks WHERE cid = ?1", [cid])?;
        tx.execute(
            "UPDATE entries SET ipfs_cid = NULL, ipfs_unindexable = 0
              WHERE cid = ?1 AND (ipfs_cid IS NOT NULL OR ipfs_unindexable = 1)",
            [cid],
        )?;
        tx.execute(
            "DELETE FROM entries WHERE cid = ?1 AND local = 0 AND backing_state IS NULL
                AND persist_pending = 0",
            [cid],
        )?;
        if changed > 0 {
            enqueue(
                &tx,
                &Job::Removed {
                    cid: cid.to_owned(),
                },
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Up to `limit` local entries with no IPFS index yet, oldest first; never
    /// one marked unindexable.
    ///
    /// # Errors
    /// A database failure.
    pub fn unindexed(&self, limit: usize) -> Result<Vec<Entry>> {
        let connection = self.lock();
        let mut statement = connection.prepare(&format!(
            "SELECT {ENTRY_COLUMNS} FROM entries
              WHERE local = 1 AND ipfs_cid IS NULL AND ipfs_unindexable = 0
              ORDER BY stored_at, cid LIMIT ?1"
        ))?;
        let rows = statement.query_map([i64::try_from(limit).unwrap_or(i64::MAX)], entry_of)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Whether the entry is local and still to be indexed.
    ///
    /// # Errors
    /// A database failure.
    pub fn needs_index(&self, cid: &str) -> Result<bool> {
        Ok(self
            .lock()
            .query_row(
                "SELECT 1 FROM entries
                  WHERE cid = ?1 AND local = 1 AND ipfs_cid IS NULL AND ipfs_unindexable = 0",
                [cid],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// Mark a local entry whose content makes no `UnixFS` DAG, so it is not
    /// tried again while it is local; `false` when it is no longer local or
    /// to be indexed.
    ///
    /// # Errors
    /// A database failure.
    pub fn mark_unindexable(&self, cid: &str) -> Result<bool> {
        let changed = self.lock().execute(
            "UPDATE entries SET ipfs_unindexable = 1
              WHERE cid = ?1 AND local = 1 AND ipfs_cid IS NULL AND ipfs_unindexable = 0",
            [cid],
        )?;
        Ok(changed > 0)
    }

    /// The entry's `UnixFS` root, once indexed.
    ///
    /// # Errors
    /// A database failure.
    pub fn ipfs_cid(&self, cid: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .lock()
            .query_row(
                "SELECT ipfs_cid FROM entries WHERE cid = ?1",
                [cid],
                |row| row.get::<_, Option<Vec<u8>>>(0),
            )
            .optional()?
            .flatten())
    }

    /// The entry's indexed blocks, by block.
    ///
    /// # Errors
    /// A database failure.
    pub fn ipfs_blocks(&self, cid: &str) -> Result<Vec<IndexRow>> {
        let connection = self.lock();
        let mut statement = connection.prepare(
            "SELECT block, hash, offset, length, node FROM ipfs_blocks
              WHERE cid = ?1 ORDER BY block",
        )?;
        let rows = statement.query_map([cid], |row| {
            Ok(IndexRow {
                block: row.get(0)?,
                hash: row.get(1)?,
                offset: row.get::<_, Option<i64>>(2)?.map(unsigned),
                length: row.get::<_, Option<i64>>(3)?.map(unsigned),
                node: row.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// A block of a local entry's index, by its binary CID:
    /// the entry's CID and the block's row. The same block may be several
    /// entries'; any one of them answers.
    ///
    /// # Errors
    /// A database failure.
    pub fn ipfs_block(&self, block: &[u8]) -> Result<Option<(String, IndexRow)>> {
        Ok(self
            .lock()
            .query_row(
                "SELECT ipfs_blocks.cid, hash, offset, length, node
                   FROM ipfs_blocks JOIN entries ON entries.cid = ipfs_blocks.cid
                  WHERE ipfs_blocks.block = ?1 AND entries.local = 1
                    AND entries.ipfs_cid IS NOT NULL
                  LIMIT 1",
                [block],
                |row| {
                    Ok((
                        row.get(0)?,
                        IndexRow {
                            block: block.to_vec(),
                            hash: row.get(1)?,
                            offset: row.get::<_, Option<i64>>(2)?.map(unsigned),
                            length: row.get::<_, Option<i64>>(3)?.map(unsigned),
                            node: row.get(4)?,
                        },
                    ))
                },
            )
            .optional()?)
    }

    /// The `UnixFS` roots of the local, indexed entries: the
    /// keys the node provides on the DHT.
    ///
    /// # Errors
    /// A database failure.
    pub fn ipfs_roots(&self) -> Result<Vec<Vec<u8>>> {
        let connection = self.lock();
        let mut statement = connection.prepare(
            "SELECT DISTINCT ipfs_cid FROM entries WHERE local = 1 AND ipfs_cid IS NOT NULL",
        )?;
        let rows = statement.query_map([], |row| row.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Record the entry's IPFS index in one transaction: its blocks, its
    /// root, `disk_bytes` raised by `bytes`, and the report to the backend.
    /// Nothing is written when the entry is no longer local or is indexed
    /// already (`false`).
    ///
    /// # Errors
    /// A database failure.
    pub fn write_index(
        &self,
        cid: &str,
        root: &[u8],
        root_text: &str,
        rows: &[IndexRow],
        bytes: u64,
    ) -> Result<bool> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        let changed = tx.execute(
            "UPDATE entries SET ipfs_cid = ?2, disk_bytes = disk_bytes + ?3
              WHERE cid = ?1 AND local = 1 AND ipfs_cid IS NULL",
            params![cid, root, clamp(bytes)],
        )?;
        if changed == 0 {
            return Ok(false);
        }
        {
            let mut insert = tx.prepare(
                "INSERT INTO ipfs_blocks (block, cid, hash, offset, length, node)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT DO NOTHING",
            )?;
            for row in rows {
                insert.execute(params![
                    row.block,
                    cid,
                    row.hash,
                    row.offset.map(clamp),
                    row.length.map(clamp),
                    row.node,
                ])?;
            }
        }
        enqueue(
            &tx,
            &Job::Indexed {
                cid: cid.to_owned(),
                ipfs_cid: root_text.to_owned(),
            },
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Set the entry's backing state; `None` forgets the copy, and the row
    /// goes when it is not local either.
    ///
    /// # Errors
    /// A database failure.
    pub fn set_backing(&self, cid: &str, state: Option<BackingState>) -> Result<()> {
        let connection = self.lock();
        let stored_at = (state == Some(BackingState::Live)).then(|| millis(Utc::now()));
        connection.execute(
            "UPDATE entries SET backing_state = ?2,
                    persist_pending = CASE WHEN ?2 = 'live' THEN 0 ELSE persist_pending END,
                    backing_stored_at = CASE WHEN ?2 = 'live'
                        THEN COALESCE(backing_stored_at, ?3) ELSE backing_stored_at END
              WHERE cid = ?1",
            params![cid, state.map(BackingState::as_str), stored_at],
        )?;
        if state.is_none() {
            connection.execute(
                "UPDATE entries SET backing_stored_at = NULL WHERE cid = ?1",
                [cid],
            )?;
            connection.execute(
                "DELETE FROM entries WHERE cid = ?1 AND local = 0 AND persist_pending = 0",
                [cid],
            )?;
        }
        Ok(())
    }

    /// Stop persisting the entry: it is to be released instead.
    ///
    /// # Errors
    /// A database failure.
    pub fn drop_pending(&self, cid: &str) -> Result<()> {
        self.lock().execute(
            "UPDATE entries SET persist_pending = 0 WHERE cid = ?1",
            [cid],
        )?;
        Ok(())
    }

    /// Queue a job.
    ///
    /// # Errors
    /// A database failure.
    pub fn enqueue(&self, job: &Job) -> Result<()> {
        enqueue(&self.lock(), job)?;
        Ok(())
    }

    /// Queue a job unless one of its kind for its CID is queued already.
    /// Returns whether it was queued.
    ///
    /// # Errors
    /// A database failure.
    pub fn enqueue_once(&self, job: &Job) -> Result<bool> {
        let (kind, cid, detail) = row_of(job);
        let inserted = self.lock().execute(
            "INSERT INTO queue (kind, cid, detail)
             SELECT ?1, ?2, ?3
              WHERE NOT EXISTS (SELECT 1 FROM queue WHERE kind = ?1 AND cid = ?2)",
            params![kind, cid, detail],
        )?;
        Ok(inserted > 0)
    }

    /// Whether an upload's completion of the CID is still queued.
    ///
    /// # Errors
    /// A database failure.
    pub fn completion_queued(&self, cid: &str) -> Result<bool> {
        Ok(self
            .lock()
            .query_row(
                "SELECT 1 FROM queue WHERE kind = 'complete' AND cid = ?1 LIMIT 1",
                [cid],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// Whether the CID's completion or holding report is queued before the
    /// job `id`.
    ///
    /// # Errors
    /// A database failure.
    pub fn holding_queued_before(&self, cid: &str, id: i64) -> Result<bool> {
        Ok(self
            .lock()
            .query_row(
                "SELECT 1 FROM queue
                  WHERE id < ?2 AND cid = ?1 AND kind IN ('complete', 'added') LIMIT 1",
                params![cid, id],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// The jobs due now, oldest first.
    ///
    /// # Errors
    /// A database failure.
    pub fn due(&self, limit: usize) -> Result<Vec<Queued>> {
        let connection = self.lock();
        let mut statement = connection.prepare(
            "SELECT id, kind, cid, detail, attempts FROM queue
              WHERE not_before <= ?1 ORDER BY id LIMIT ?2",
        )?;
        let rows = statement.query_map(
            params![millis(Utc::now()), i64::try_from(limit).unwrap_or(i64::MAX)],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            },
        )?;
        let mut due = Vec::new();
        for row in rows {
            let (id, kind, cid, detail, attempts) = row?;
            match job_of(&kind, cid, detail) {
                Some(job) => due.push(Queued {
                    id,
                    job,
                    attempts: u32::try_from(attempts).unwrap_or(u32::MAX),
                }),
                None => {
                    connection.execute("DELETE FROM queue WHERE id = ?1", [id])?;
                }
            }
        }
        Ok(due)
    }

    /// Every queued job, due or not.
    ///
    /// # Errors
    /// A database failure.
    pub fn queued(&self) -> Result<Vec<Job>> {
        let connection = self.lock();
        let mut statement =
            connection.prepare("SELECT kind, cid, detail FROM queue ORDER BY id")?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?;
        let mut jobs = Vec::new();
        for row in rows {
            let (kind, cid, detail) = row?;
            jobs.extend(job_of(&kind, cid, detail));
        }
        Ok(jobs)
    }

    /// # Errors
    /// A database failure.
    pub fn done(&self, ids: &[i64]) -> Result<()> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        for id in ids {
            tx.execute("DELETE FROM queue WHERE id = ?1", [id])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Make every queued job due now.
    ///
    /// # Errors
    /// A database failure.
    /// Where `SQLite` keeps its scratch: 2 is memory.
    #[cfg(test)]
    pub(crate) fn temp_store(&self) -> i64 {
        self.lock()
            .query_row("PRAGMA temp_store", [], |row| row.get(0))
            .unwrap()
    }

    #[cfg(test)]
    pub(crate) fn hurry(&self) -> Result<()> {
        self.lock().execute("UPDATE queue SET not_before = 0", [])?;
        Ok(())
    }

    /// Try the job again after `delay`.
    ///
    /// # Errors
    /// A database failure.
    pub fn later(&self, id: i64, delay: Duration) -> Result<()> {
        let at = millis(Utc::now()) + i64::try_from(delay.as_millis()).unwrap_or(i64::MAX / 2);
        self.lock().execute(
            "UPDATE queue SET not_before = ?2, attempts = attempts + 1 WHERE id = ?1",
            params![id, at],
        )?;
        Ok(())
    }
}

/// A block of an entry's IPFS index: a raw leaf's place in an
/// iroh blob, or another block's bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexRow {
    /// The block's binary CID.
    pub block: Vec<u8>,
    pub hash: Option<Vec<u8>>,
    pub offset: Option<u64>,
    pub length: Option<u64>,
    pub node: Option<Vec<u8>>,
}

/// Room reserved for staging or an import; given back when dropped.
#[derive(Debug)]
pub struct Reservation {
    bytes: u64,
    reserved: Arc<AtomicU64>,
}

impl Reservation {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.reserved.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// An open reader of an entry: the entry is not evicted while it lasts,
/// and its temporary tag keeps the bytes from the garbage collector.
pub struct ReadGuard {
    cid: String,
    readers: Arc<Mutex<HashMap<String, usize>>>,
    _tag: TempTag,
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        let mut readers = self
            .readers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = readers.get_mut(&self.cid) {
            *count -= 1;
            if *count == 0 {
                readers.remove(&self.cid);
            }
        }
    }
}

/// Bytes an import may leave in the store without a tag. Unless the
/// import was installed, dropping this (a failure, or a request that went
/// away) has the garbage collector take them.
pub struct Leftovers<'a> {
    local: &'a Local,
    installed: bool,
}

impl Leftovers<'_> {
    /// The import was installed: nothing is left over.
    pub fn installed(mut self) {
        self.installed = true;
    }
}

impl Drop for Leftovers<'_> {
    fn drop(&mut self) {
        if !self.installed {
            self.local.want_gc();
        }
    }
}

/// What reconciling the catalog with the store's tags dropped.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Reconciled {
    /// Local entries whose data is gone.
    pub entries: Vec<String>,
    /// Tags with no local entry.
    pub tags: Vec<String>,
}

/// The local tier.
pub struct Local {
    pub store: FsStore,
    pub catalog: Arc<Catalog>,
    limit: u64,
    /// With a backing store, an entry waits to be persisted before it can
    /// be evicted.
    keep_pending: bool,
    room: tokio::sync::Mutex<()>,
    reserved: Arc<AtomicU64>,
    readers: Arc<Mutex<HashMap<String, usize>>>,
    gc_wanted: Arc<AtomicBool>,
    staging: PathBuf,
    /// Staged uploads, `imports/<cid>`, until the importer installs them.
    imports: PathBuf,
    /// Where the store keeps its data and outboard files.
    store_paths: PathOptions,
    /// Wakes the IPFS indexer when an entry is installed.
    pub index_wake: tokio::sync::Notify,
    /// What an import made durable, in order (tests).
    #[cfg(test)]
    pub(crate) durable: Mutex<Vec<String>>,
}

/// Make a directory's entries durable.
fn sync_dir(path: &Path) -> std::io::Result<()> {
    std::fs::File::open(path)?.sync_all()
}

impl Local {
    /// Open the tier under `root`, reconciled with the store's tags. The
    /// garbage collector runs at most every `gc_interval`, and only when
    /// something may be left untagged: once after the start (a stop may
    /// have come between an eviction and its collection), and after an
    /// eviction or an import that was not installed.
    ///
    /// # Errors
    /// The store or catalog cannot be opened.
    pub async fn open(
        root: &Path,
        limit: u64,
        keep_pending: bool,
        gc_interval: Duration,
    ) -> Result<(Self, Reconciled)> {
        let store_dir = root.join("store");
        let staging = root.join("staging");
        let imports = root.join("imports");
        std::fs::create_dir_all(&store_dir)?;
        // Staging left by a stop is never anyone's.
        if staging.exists() {
            std::fs::remove_dir_all(&staging)
                .with_context(|| format!("clear {}", staging.display()))?;
        }
        std::fs::create_dir_all(&staging)?;
        std::fs::create_dir_all(&imports)?;
        let gc_wanted = Arc::new(AtomicBool::new(true));
        let wanted = Arc::clone(&gc_wanted);
        let mut options = Options::new(&store_dir);
        options.gc = Some(GcConfig {
            interval: gc_interval,
            add_protected: Some(Arc::new(move |_live: &mut HashSet<Hash>| {
                let run = wanted.swap(false, Ordering::SeqCst);
                Box::pin(async move {
                    if run {
                        ProtectOutcome::Continue
                    } else {
                        ProtectOutcome::Abort
                    }
                })
            })),
        });
        let store_paths = options.path.clone();
        let store = FsStore::load_with_opts(store_dir.join("blobs.db"), options)
            .await
            .map_err(|error| anyhow::anyhow!("open the blob store: {error}"))?;
        let catalog = Arc::new(Catalog::open(&root.join("catalog.sqlite"))?);
        let local = Self {
            store,
            catalog,
            limit,
            keep_pending,
            room: tokio::sync::Mutex::new(()),
            reserved: Arc::new(AtomicU64::new(0)),
            readers: Arc::default(),
            gc_wanted,
            staging,
            imports,
            store_paths,
            index_wake: tokio::sync::Notify::new(),
            #[cfg(test)]
            durable: Mutex::default(),
        };
        local.reconcile_imports()?;
        let reconciled = local.reconcile().await?;
        Ok((local, reconciled))
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// A new staging directory of its own.
    ///
    /// # Errors
    /// It cannot be made.
    pub fn staging_dir(&self) -> Result<tempfile::TempDir> {
        Ok(tempfile::TempDir::new_in(&self.staging)?)
    }

    /// The staged uploads and their directories agree: a
    /// directory with no row is a stop between its rename and its commit,
    /// whose client got no answer, and goes; a row with no directory lost
    /// its files and goes too.
    fn reconcile_imports(&self) -> Result<()> {
        let staged: HashSet<String> = self
            .catalog
            .staged()?
            .into_iter()
            .map(|staged| staged.cid)
            .collect();
        for found in std::fs::read_dir(&self.imports)? {
            let found = found?;
            let name = found.file_name().to_string_lossy().into_owned();
            if staged.contains(&name) && found.file_type()?.is_dir() {
                continue;
            }
            let path = found.path();
            if found.file_type()?.is_dir() {
                std::fs::remove_dir_all(&path)
            } else {
                std::fs::remove_file(&path)
            }
            .with_context(|| format!("remove {}", path.display()))?;
            tracing::info!(cid = %name, "an upload staged before a stop was never committed; removed");
        }
        for cid in staged {
            if !self.imports.join(&cid).is_dir() {
                self.catalog.delete_staged(&cid)?;
                tracing::error!(%cid, "a staged upload's files are gone; dropped it");
            }
        }
        Ok(())
    }

    /// The directory a staged upload of `cid` is imported from.
    pub fn import_dir(&self, cid: &str) -> PathBuf {
        self.imports.join(cid)
    }

    /// Commit an upload staged in `dir`, under the room: its
    /// directory moves to `imports/<cid>` and its row is inserted, unless
    /// another upload of the CID is staged or the grant recorded it
    /// already, when `dir` is dropped and nothing is recorded.
    ///
    /// # Errors
    /// A database or file system failure; the files are removed.
    pub async fn commit_staged(&self, staged: &Staged, dir: tempfile::TempDir) -> Result<Commit> {
        let _room = self.room.lock().await;
        if let Some(owner) = self.catalog.staged_by(&staged.cid)? {
            let _ = tokio::task::spawn_blocking(move || drop(dir)).await;
            return Ok(Commit::StagedBy(owner));
        }
        if self.catalog.recorded(staged.grant_id, &staged.cid)? {
            let _ = tokio::task::spawn_blocking(move || drop(dir)).await;
            return Ok(Commit::Recorded);
        }
        let target = self.import_dir(&staged.cid);
        // Left by an import whose removal failed: no row has it.
        if target.exists() {
            std::fs::remove_dir_all(&target)
                .with_context(|| format!("remove {}", target.display()))?;
        }
        let path = dir.keep();
        let moved = std::fs::rename(&path, &target)
            .and_then(|()| sync_dir(&self.imports))
            .with_context(|| format!("move {} to {}", path.display(), target.display()));
        if let Err(error) = moved {
            let _ = std::fs::remove_dir_all(&path);
            let _ = std::fs::remove_dir_all(&target);
            return Err(error);
        }
        if let Err(error) = self.catalog.insert_staged(staged) {
            let _ = std::fs::remove_dir_all(&target);
            return Err(error);
        }
        Ok(Commit::Staged)
    }

    /// Move a staged upload's directory out of `imports` under the room, to
    /// a new name in `staging` that the caller removes (and the next start
    /// clears): an upload of the CID staged after never loses its files to
    /// that removal. A rename makes no directory, so it works on a full
    /// disk too.
    fn unstage_dir(&self, cid: &str) -> Option<PathBuf> {
        let source = self.import_dir(cid);
        let trash = self
            .staging
            .join(format!("unstaged-{cid}-{}", Uuid::now_v7()));
        match std::fs::rename(&source, &trash) {
            Ok(()) => Some(trash),
            Err(error) => {
                if source.exists() {
                    tracing::warn!(%cid, %error, "a staged upload's directory could not be moved");
                }
                None
            }
        }
    }

    /// Make the store's files of the blobs `hashes` durable:
    /// iroh-blobs 0.103.1 writes an import's data and outboard files and
    /// renames them into place without a sync. A blob or outboard small
    /// enough to be inlined has no file: it is in the store's database,
    /// which [`Local::install_staged`] syncs.
    ///
    /// # Errors
    /// A file or the data directory cannot be synced.
    pub async fn make_durable(&self, hashes: Vec<Hash>) -> Result<()> {
        let paths = self.store_paths.clone();
        let synced = tokio::task::spawn_blocking(move || {
            let mut synced = Vec::new();
            for hash in &hashes {
                for path in [paths.data_path(hash), paths.outboard_path(hash)] {
                    match std::fs::File::open(&path) {
                        Ok(file) => file
                            .sync_all()
                            .with_context(|| format!("sync {}", path.display()))?,
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(error) => {
                            return Err(anyhow::Error::new(error)
                                .context(format!("open {}", path.display())));
                        }
                    }
                    synced.push(path);
                }
            }
            // The renames into the data directory.
            if !synced.is_empty() {
                sync_dir(&paths.data_path)
                    .with_context(|| format!("sync {}", paths.data_path.display()))?;
            }
            Ok::<_, anyhow::Error>(synced)
        })
        .await
        .context("sync the store's files")??;
        #[cfg(test)]
        self.durable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(synced.iter().filter_map(|path| {
                path.file_name()
                    .map(|name| name.to_string_lossy().into_owned())
            }));
        drop(synced);
        Ok(())
    }

    /// Install an imported staged upload: as [`Local::install`],
    /// its `staged` row deleted in the same transaction, then its directory
    /// removed. The store's database is synced first: it commits in
    /// batches, and the catalog says the CID is here only once its tag and
    /// entries are durable.
    ///
    /// # Errors
    /// A store or database failure: the row stays.
    pub async fn install_staged(&self, entry: &Entry, grant: Uuid, persist: bool) -> Result<()> {
        let value = hash_and_format(&entry.cid).context("an entry's CID does not parse")?;
        let trash = {
            let _room = self.room.lock().await;
            self.store
                .tags()
                .set(tag(&entry.cid), value)
                .await
                .map_err(|error| anyhow::anyhow!("tag {}: {error}", entry.cid))?;
            let installed = match self.store.sync_db().await {
                Ok(()) => {
                    #[cfg(test)]
                    self.durable
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push("database".to_owned());
                    self.catalog.install_from(entry, Some(grant), persist, true)
                }
                Err(error) => Err(anyhow::anyhow!("sync the store's database: {error}")),
            };
            if let Err(error) = installed {
                if !self.catalog.entry(&entry.cid)?.is_some_and(|e| e.local) {
                    self.untag(&entry.cid).await?;
                }
                return Err(error);
            }
            self.unstage_dir(&entry.cid)
        };
        self.index_wake.notify_one();
        remove_trash(trash).await;
        Ok(())
    }

    /// Drop a staged upload whose files do not match its CID: its row and
    /// its directory.
    ///
    /// # Errors
    /// A database failure.
    pub async fn drop_staged(&self, cid: &str) -> Result<()> {
        let trash = {
            let _room = self.room.lock().await;
            self.catalog.delete_staged(cid)?;
            self.unstage_dir(cid)
        };
        remove_trash(trash).await;
        Ok(())
    }

    /// The disk in use: local entries, staged uploads and reservations.
    ///
    /// # Errors
    /// A database failure.
    pub fn used(&self) -> Result<u64> {
        Ok(self.catalog.local_bytes()? + self.reserved.load(Ordering::SeqCst))
    }

    /// Drop catalog rows whose data is gone and tags with no row (a stop
    /// between an import and its catalog write).
    async fn reconcile(&self) -> Result<Reconciled> {
        let mut tags = HashMap::new();
        let mut listed = self
            .store
            .tags()
            .list_prefix(TAG_PREFIX)
            .await
            .map_err(|error| anyhow::anyhow!("list the store's tags: {error}"))?;
        while let Some(info) = listed.next().await {
            let info = info.map_err(|error| anyhow::anyhow!("list the store's tags: {error}"))?;
            let name = info.name.as_ref().to_vec();
            tags.insert(name, HashAndFormat::from(info));
        }
        let mut reconciled = Reconciled::default();
        for entry in self
            .catalog
            .entries()?
            .into_iter()
            .filter(|entry| entry.local)
        {
            let name = tag(&entry.cid);
            let expected = hash_and_format(&entry.cid);
            let complete = match (tags.remove(&name), expected) {
                (Some(found), Some(expected)) if found == expected => self
                    .store
                    .remote()
                    .local(expected)
                    .await
                    .is_ok_and(|info| info.is_complete()),
                _ => false,
            };
            if !complete {
                self.untag(&entry.cid).await?;
                self.catalog.unlocal(&entry.cid)?;
                reconciled.entries.push(entry.cid);
            }
        }
        for name in tags.into_keys() {
            self.store
                .tags()
                .delete(&name)
                .await
                .map_err(|error| anyhow::anyhow!("delete a tag: {error}"))?;
            reconciled.tags.push(
                String::from_utf8_lossy(name.strip_prefix(TAG_PREFIX).unwrap_or(&name))
                    .into_owned(),
            );
        }
        if !reconciled.entries.is_empty() || !reconciled.tags.is_empty() {
            self.gc_wanted.store(true, Ordering::SeqCst);
            tracing::warn!(
                entries = reconciled.entries.len(),
                tags = reconciled.tags.len(),
                "the artifact node's catalog and store disagreed; dropped the difference"
            );
        }
        Ok(reconciled)
    }

    async fn untag(&self, cid: &str) -> Result<()> {
        self.store
            .tags()
            .delete(tag(cid))
            .await
            .map_err(|error| anyhow::anyhow!("delete the tag of {cid}: {error}"))?;
        Ok(())
    }

    /// Reserve `bytes`, evicting the oldest entries [`Evict::Any`] may
    /// take first.
    ///
    /// # Errors
    /// [`Full`] when nothing more can be evicted, or a store or database
    /// failure.
    pub async fn reserve(&self, bytes: u64) -> Result<Reservation> {
        self.reserve_evicting(bytes, Evict::Any).await
    }

    /// Reserve `bytes`, evicting the oldest entries `evict` may take
    /// first. When evicting all of them would not make the room, nothing
    /// is evicted.
    ///
    /// # Errors
    /// [`Full`] when nothing more can be evicted, or a store or database
    /// failure.
    pub async fn reserve_evicting(&self, bytes: u64, evict: Evict) -> Result<Reservation> {
        let _room = self.room.lock().await;
        let mut checked = false;
        loop {
            let used = self.used()?;
            if used.saturating_add(bytes) <= self.limit {
                self.reserved.fetch_add(bytes, Ordering::SeqCst);
                return Ok(Reservation {
                    bytes,
                    reserved: Arc::clone(&self.reserved),
                });
            }
            let victims: Vec<Entry> = {
                let readers = self
                    .readers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                self.catalog
                    .oldest_local(evict)?
                    .into_iter()
                    .filter(|entry| {
                        (!self.keep_pending || !entry.persist_pending)
                            && !readers.contains_key(&entry.cid)
                    })
                    .collect()
            };
            if !checked {
                checked = true;
                let freeable = victims
                    .iter()
                    .fold(0_u64, |total, entry| total.saturating_add(entry.disk_bytes));
                if used.saturating_sub(freeable).saturating_add(bytes) > self.limit {
                    return Err(Full(bytes).into());
                }
            }
            let Some(victim) = victims.into_iter().next() else {
                return Err(Full(bytes).into());
            };
            self.evict(&victim.cid).await?;
        }
    }

    /// Evict one local entry: its tag goes, the garbage collector takes the
    /// bytes, and the holding's removal is queued.
    ///
    /// # Errors
    /// A store or database failure.
    pub async fn evict(&self, cid: &str) -> Result<()> {
        self.untag(cid).await?;
        self.catalog.unlocal(cid)?;
        self.gc_wanted.store(true, Ordering::SeqCst);
        tracing::info!(%cid, "artifact evicted from the local tier");
        Ok(())
    }

    /// Delete a local entry released everywhere, held or not,
    /// as eviction does: none while a reader has it open, or once a grant
    /// brought it again (its completion is queued, or its upload is
    /// staged). A reader that starts
    /// after finds it gone. The room is held throughout, so no upload
    /// installs or records the CID between the check and the untag.
    ///
    /// # Errors
    /// A store or database failure.
    pub async fn delete(&self, cid: &str) -> Result<Deletion> {
        let _room = self.room.lock().await;
        {
            let readers = self
                .readers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if readers.contains_key(cid) {
                return Ok(Deletion::Read);
            }
            // A staged upload is a grant bringing it again too: its import
            // installs it.
            if self.catalog.completion_queued(cid)? || self.catalog.staged_by(cid)?.is_some() {
                return Ok(Deletion::Published);
            }
            self.catalog.unlocal(cid)?;
        }
        self.untag(cid).await?;
        self.gc_wanted.store(true, Ordering::SeqCst);
        tracing::info!(%cid, "artifact deleted from the local tier: released everywhere");
        Ok(Deletion::Deleted)
    }

    /// Hold the room, as a delete does (tests).
    #[cfg(test)]
    pub(crate) async fn hold_room(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.room.lock().await
    }

    /// Keep a CID: tag it in the store, then record the entry and its jobs.
    /// The caller holds a temporary tag until this returns, and has made
    /// the CID's files durable ([`Local::make_durable`]). The store's
    /// database is synced before the catalog write, as
    /// [`Local::install_staged`] does: the catalog says the CID is here
    /// only once its tag and entries are durable.
    ///
    /// # Errors
    /// [`Replayed`], or a store or database failure.
    pub async fn install(&self, entry: &Entry, grant: Option<Uuid>, persist: bool) -> Result<()> {
        let value = hash_and_format(&entry.cid).context("an entry's CID does not parse")?;
        // Never between a delete's check and its untag.
        let _room = self.room.lock().await;
        self.store
            .tags()
            .set(tag(&entry.cid), value)
            .await
            .map_err(|error| anyhow::anyhow!("tag {}: {error}", entry.cid))?;
        let installed = match self.store.sync_db().await {
            Ok(()) => {
                #[cfg(test)]
                self.durable
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push("database".to_owned());
                self.catalog.install(entry, grant, persist)
            }
            Err(error) => Err(anyhow::anyhow!("sync the store's database: {error}")),
        };
        if let Err(error) = installed {
            // The tag goes unless another call installed the entry.
            if !self.catalog.entry(&entry.cid)?.is_some_and(|e| e.local) {
                self.untag(&entry.cid).await?;
            }
            return Err(error);
        }
        self.index_wake.notify_one();
        Ok(())
    }

    /// Record a grant's upload of a CID that is local already; `false`
    /// when a delete or an eviction took it meanwhile, and nothing was
    /// recorded.
    ///
    /// # Errors
    /// [`Replayed`], or a database failure.
    pub async fn record_upload(&self, cid: &str, grant: Uuid) -> Result<bool> {
        let _room = self.room.lock().await;
        self.catalog.record_upload(cid, grant)
    }

    /// Whether the CID is local.
    ///
    /// # Errors
    /// A database failure.
    pub fn is_local(&self, cid: &str) -> Result<bool> {
        Ok(self.catalog.entry(cid)?.is_some_and(|entry| entry.local))
    }

    /// Open a reader of a local entry, or none when it is not local.
    ///
    /// # Errors
    /// A store or database failure.
    pub async fn read(&self, cid: &str) -> Result<Option<ReadGuard>> {
        let value = hash_and_format(cid).context("the CID does not parse")?;
        {
            let mut readers = self
                .readers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !self.is_local(cid)? {
                return Ok(None);
            }
            *readers.entry(cid.to_owned()).or_default() += 1;
        }
        let guard_readers = Arc::clone(&self.readers);
        let tag = match self.store.tags().temp_tag(value).await {
            Ok(tag) => tag,
            Err(error) => {
                drop(ReadGuardCount {
                    cid: cid.to_owned(),
                    readers: guard_readers,
                });
                return Err(anyhow::anyhow!("hold {cid} for reading: {error}"));
            }
        };
        Ok(Some(ReadGuard {
            cid: cid.to_owned(),
            readers: guard_readers,
            _tag: tag,
        }))
    }

    /// How many readers hold the CID open.
    pub fn readers(&self, cid: &str) -> usize {
        self.readers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(cid)
            .copied()
            .unwrap_or_default()
    }

    /// Whether the garbage collector is to run.
    pub fn gc_wanted(&self) -> bool {
        self.gc_wanted.load(Ordering::SeqCst)
    }

    /// Have the garbage collector run on its next turn.
    pub fn want_gc(&self) {
        self.gc_wanted.store(true, Ordering::SeqCst);
    }

    /// A guard for an import's bytes until they are installed.
    pub fn leftovers(&self) -> Leftovers<'_> {
        Leftovers {
            local: self,
            installed: false,
        }
    }

    /// Stop the store.
    pub async fn shutdown(&self) {
        let _ = self.store.shutdown().await;
    }

    pub fn blob_format(kind: Kind) -> BlobFormat {
        match kind {
            Kind::Blob => BlobFormat::Raw,
            Kind::Collection => BlobFormat::HashSeq,
        }
    }
}

/// A reader count taken back when its temporary tag could not be made.
struct ReadGuardCount {
    cid: String,
    readers: Arc<Mutex<HashMap<String, usize>>>,
}

impl Drop for ReadGuardCount {
    fn drop(&mut self) {
        let mut readers = self
            .readers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = readers.get_mut(&self.cid) {
            *count -= 1;
            if *count == 0 {
                readers.remove(&self.cid);
            }
        }
    }
}
