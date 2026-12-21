//! Bounded tag discovery on the machine that can read the source.

use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Read as _, Write as _},
    path::{Path, PathBuf},
};

use anyhow::{Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use ghostrack_client_api::flake_ref::{RefKind, exact_ref, is_commit};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAXIMUM_TAGS: usize = 4096;
pub const LISTING_BYTES: usize = 2 * 1024 * 1024;
const FILE_BYTES: u64 = 4 * 1024 * 1024;
const STORE_BYTES: u64 = 1 << 30;
const PAGE_SIZE: usize = 8;

#[derive(Debug, Deserialize, Serialize)]
pub struct TagScan {
    pub source: Uuid,
    pub expected_epoch: Option<Uuid>,
    #[serde(default)]
    pub expected_high: i64,
    /// The literal prefix, without the refs/tags/ namespace.
    pub prefix: String,
    pub repository: String,
    pub delegate: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct TagCursor {
    pub source: Uuid,
    pub epoch: Uuid,
    pub after: i64,
    pub through: i64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct RetiredTags {
    pub source: Uuid,
    pub epoch: Uuid,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TagRevision {
    pub ordinal: i64,
    pub name: String,
    pub commit: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TagScanResult {
    Complete {
        epoch: Uuid,
        high: i64,
        replaces: Option<Uuid>,
    },
    Private,
    Unavailable,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TagPage {
    Found(Vec<TagRevision>),
    Lost,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Entry {
    commit: String,
    ordinal: i64,
    removed: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Inventory {
    epoch: Uuid,
    #[serde(default)]
    replaces: Option<Uuid>,
    high: i64,
    tags: BTreeMap<String, Entry>,
}

/// The durable state owned by one resolver or CI node. Callers serialize
/// mutations and readers with their single inventory slot.
#[derive(Clone)]
pub struct TagStore(PathBuf);

impl TagStore {
    /// Open the service-owned directory.
    ///
    /// # Errors
    /// The directory is inaccessible.
    pub fn open(root: PathBuf) -> Result<Self> {
        fs::create_dir_all(&root)?;
        Ok(Self(root))
    }

    fn path(&self, key: Uuid) -> PathBuf {
        self.0.join(key.to_string())
    }

    fn read(&self, key: Uuid) -> Result<Option<Inventory>> {
        let file = match File::open(self.path(key)) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let mut json = Vec::new();
        file.take(FILE_BYTES + 1).read_to_end(&mut json)?;
        ensure!(json.len() as u64 <= FILE_BYTES, "oversized tag inventory");
        Ok(Some(serde_json::from_slice(&json)?))
    }

    fn write(&self, path: &Path, content: &[u8]) -> Result<()> {
        let temp = self.0.join(".replacement");
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)?;
        file.write_all(content)?;
        file.sync_all()?;
        fs::rename(temp, path)?;
        File::open(&self.0)?.sync_all()?;
        Ok(())
    }

    /// Commit a complete listing, with stable ordinals for unchanged names.
    ///
    /// # Errors
    /// A bound is exceeded, a name is invalid, or the atomic write fails.
    pub fn observe(
        &self,
        scan: &TagScan,
        tags: BTreeMap<String, String>,
        now: DateTime<Utc>,
    ) -> Result<TagScanResult> {
        ensure!(
            tags.len() <= MAXIMUM_TAGS
                && tags
                    .iter()
                    .all(|(name, commit)| name.starts_with(&scan.prefix)
                        && exact_ref(RefKind::Tag, name).is_ok()
                        && is_commit(commit)),
            "invalid or oversized tag listing"
        );
        let prior = self.read(scan.source)?;
        let (epoch, replaces, mut high) = match &prior {
            Some(previous) => {
                ensure!(
                    scan.expected_epoch
                        .is_none_or(|expected| previous.epoch == expected
                            || previous.replaces == Some(expected)),
                    "tag inventory belongs to a stale epoch"
                );
                ensure!(
                    scan.expected_epoch != Some(previous.epoch)
                        || previous.high >= scan.expected_high,
                    "tag inventory is behind the acknowledged scan"
                );
                (previous.epoch, previous.replaces, previous.high)
            }
            None => (Uuid::now_v7(), scan.expected_epoch, 0),
        };
        let mut next = BTreeMap::new();
        for (name, commit) in tags {
            let ordinal = prior
                .as_ref()
                .and_then(|previous| previous.tags.get(&name))
                .filter(|entry| {
                    entry.commit == commit
                        && entry
                            .removed
                            .is_none_or(|at| at >= now - TimeDelta::days(31))
                })
                .map_or_else(
                    || {
                        high += 1;
                        high
                    },
                    |entry| entry.ordinal,
                );
            next.insert(
                name,
                Entry {
                    commit,
                    ordinal,
                    removed: None,
                },
            );
        }
        if let Some(previous) = &prior {
            for (name, entry) in &previous.tags {
                if !next.contains_key(name)
                    && entry
                        .removed
                        .is_none_or(|at| at >= now - TimeDelta::days(31))
                {
                    next.insert(
                        name.clone(),
                        Entry {
                            commit: entry.commit.clone(),
                            ordinal: entry.ordinal,
                            removed: entry.removed.or(Some(now)),
                        },
                    );
                }
            }
        }
        ensure!(
            next.values()
                .filter(|entry| entry.removed.is_some())
                .count()
                <= MAXIMUM_TAGS,
            "tag inventory tombstone limit reached"
        );
        let next = Inventory {
            epoch,
            replaces,
            high,
            tags: next,
        };
        if prior.as_ref() != Some(&next) {
            let json = serde_json::to_vec(&next)?;
            let usage = fs::read_dir(&self.0)?.try_fold(0_u64, |total, entry| {
                let entry = entry?;
                let candidate = entry.file_name();
                if candidate
                    .to_str()
                    .is_some_and(|text| Uuid::parse_str(text).is_ok())
                {
                    Ok::<_, std::io::Error>(total.saturating_add(entry.metadata()?.len()))
                } else {
                    Ok(total)
                }
            })?;
            ensure!(
                json.len() as u64 <= FILE_BYTES
                    && usage.saturating_add(json.len() as u64) <= STORE_BYTES,
                "tag inventory disk budget exhausted"
            );
            self.write(&self.path(scan.source), &json)?;
        }
        Ok(TagScanResult::Complete {
            epoch,
            high,
            replaces: scan.expected_epoch.and(replaces),
        })
    }

    /// Retire a confirmed withdrawn inventory. An old command cannot
    /// remove an inventory now serving a newer epoch for the same source.
    ///
    /// # Errors
    /// The inventory cannot be read or the deletion is not durable.
    pub fn retire(&self, retired: RetiredTags) -> Result<()> {
        if self
            .read(retired.source)?
            .is_some_and(|inventory| inventory.epoch == retired.epoch)
        {
            fs::remove_file(self.path(retired.source))?;
            File::open(&self.0)?.sync_all()?;
        }
        Ok(())
    }

    /// Read live revisions in ordinal order. Missing inventories and mismatched
    /// epochs are distinguishable from empty, complete pages.
    ///
    /// # Errors
    /// Reading fails or the stored inventory is invalid.
    pub fn page(&self, cursor: TagCursor) -> Result<TagPage> {
        let Some(inventory) = self
            .read(cursor.source)?
            .filter(|inventory| inventory.epoch == cursor.epoch)
        else {
            return Ok(TagPage::Lost);
        };
        ensure!(
            cursor.through <= inventory.high,
            "tag inventory is behind the requested cursor"
        );
        let mut names: Vec<_> = inventory
            .tags
            .into_iter()
            .filter(|(_, entry)| {
                entry.removed.is_none()
                    && entry.ordinal > cursor.after
                    && entry.ordinal <= cursor.through
            })
            .collect();
        let mut ordinals = HashSet::with_capacity(names.len());
        ensure!(
            names
                .iter()
                .all(|(_, entry)| ordinals.insert(entry.ordinal)),
            "duplicate tag inventory ordinal"
        );
        names.sort_unstable_by_key(|(_, entry)| entry.ordinal);
        Ok(TagPage::Found(
            names
                .into_iter()
                .take(PAGE_SIZE)
                .map(|(name, entry)| TagRevision {
                    ordinal: entry.ordinal,
                    name,
                    commit: entry.commit,
                })
                .collect(),
        ))
    }
}
